package harness

import (
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
)

// msgSet is an immutable-once-shared set of message envelopes.
type msgSet struct {
	m   map[deep.Hash]*MessageEnvelope
	sum deep.Hash
}

func newMsgSet() *msgSet { return &msgSet{m: map[deep.Hash]*MessageEnvelope{}} }

func (s *msgSet) clone() *msgSet {
	c := &msgSet{m: make(map[deep.Hash]*MessageEnvelope, len(s.m)+4), sum: s.sum}
	for k, v := range s.m {
		c.m[k] = v
	}
	return c
}

func (s *msgSet) add(e *MessageEnvelope) bool {
	if _, ok := s.m[e.hash]; ok {
		return false
	}
	s.m[e.hash] = e
	s.sum = s.sum.Add(e.hash)
	return true
}

func (s *msgSet) contains(e *MessageEnvelope) bool {
	_, ok := s.m[e.hash]
	return ok
}

// ThrownPanic records a panic raised by a node's handler during search.
type ThrownPanic struct {
	Value any
	Stack []byte
}

func (t *ThrownPanic) String() string { return fmt.Sprintf("panic: %v\n%s", t.Value, t.Stack) }

// checkpointInterval is how often (in depth) states become anchors for their
// successors' histories. Rebuilding a state from its anchor replays fewer
// than checkpointInterval events, and only every checkpointInterval-th level
// of the explored tree stays in memory.
const checkpointInterval = 4

// traceNode is an immutable list of the events leading to a state, most
// recent first.
type traceNode struct {
	event  Event
	parent *traceNode
}

// events returns the events from the oldest to the most recent.
func (t *traceNode) events() []Event {
	var out []Event
	for n := t; n != nil; n = n.parent {
		out = append(out, n.event)
	}
	slices.Reverse(out)
	return out
}

// SearchState is a state of the system used by model checking. States are
// immutable once explored: stepping an event creates a successor state that
// copies only the node the event is delivered to.
type SearchState struct {
	abstractState

	network     *msgSet
	ownNetwork  bool
	dropped     *msgSet
	timers      map[Address]*timerQueue
	ownedTimers map[Address]bool
	// frozen is set once successors of this state have been created; its
	// network and timer queues are then shared and must be copied before
	// being modified.
	frozen atomic.Bool

	// History. To keep memory bounded during searches, states don't point
	// to their predecessors. Instead, each state records an anchor state
	// (base) and the events delivered since (path), and predecessors are
	// rebuilt by replaying those events when a trace is needed. Initial
	// states and states modified outside of stepping (adding nodes or
	// commands, dropping messages) are anchors for their successors.
	base   *SearchState
	path   *traceNode
	anchor bool
	depth  int
	thrown *ThrownPanic

	newMessages []*MessageEnvelope
	newTimers   []*TimerEnvelope

	hashMu    sync.Mutex
	hashValid bool
	hash      deep.Hash
}

// NewSearchState creates an empty search state.
func NewSearchState(gen *NodeGenerator) *SearchState {
	s := &SearchState{
		network:     newMsgSet(),
		ownNetwork:  true,
		dropped:     newMsgSet(),
		timers:      map[Address]*timerQueue{},
		ownedTimers: map[Address]bool{},
		anchor:      true,
	}
	s.abstractState = newAbstractState(gen, s, nil)
	return s
}

// successor creates a state for delivering an event to the node at addr,
// cloning that node and its timer queue only.
func (s *SearchState) successor(addr Address, ev Event) *SearchState {
	if !s.frozen.Load() {
		s.frozen.Store(true)
	}
	base, path := s.base, s.path
	if s.anchor || base == nil || s.depth%checkpointInterval == 0 {
		base, path = s, nil
	}
	ns := &SearchState{
		network:     s.network,
		dropped:     s.dropped,
		timers:      make(map[Address]*timerQueue, len(s.timers)),
		ownedTimers: map[Address]bool{},
		base:        base,
		path:        &traceNode{event: ev, parent: path},
		depth:       s.depth + 1,
	}
	ns.abstractState = s.abstractState.shallowCopy(ns)
	for k, v := range s.timers {
		ns.timers[k] = v
	}
	ns.entries[addr] = s.entries[addr].clone()
	if q, ok := ns.timers[addr]; ok {
		ns.timers[addr] = q.clone()
		ns.ownedTimers[addr] = true
	}
	ns.configNode(addr)
	return ns
}

// Clone returns a shallow, copy-on-write copy of the state, which shares its
// history with this state.
func (s *SearchState) Clone() *SearchState {
	if !s.frozen.Load() {
		// The clone shares this state's network and timer queues.
		s.frozen.Store(true)
	}
	ns := &SearchState{
		network:     s.network,
		dropped:     s.dropped,
		timers:      make(map[Address]*timerQueue, len(s.timers)),
		ownedTimers: map[Address]bool{},
		base:        s.base,
		path:        s.path,
		anchor:      s.anchor,
		depth:       s.depth,
		thrown:      s.thrown,
		newMessages: append([]*MessageEnvelope(nil), s.newMessages...),
		newTimers:   append([]*TimerEnvelope(nil), s.newTimers...),
	}
	ns.abstractState = s.abstractState.shallowCopy(ns)
	for k, v := range s.timers {
		ns.timers[k] = v
	}
	return ns
}

// invalidate is called when the state is modified other than by stepping
// an event, which makes it an anchor: its successors' histories start here.
func (s *SearchState) invalidate() {
	s.anchor = true
	s.hashMu.Lock()
	s.hashValid = false
	s.hashMu.Unlock()
}

func (s *SearchState) setupNode(a Address) {
	e := s.entry(a)
	if e.kind == kindClientWorker && !e.cw.RecordCommandsAndResults() {
		panic("cannot add a ClientWorker that does not record results to a SearchState")
	}
	s.timers[a] = newTimerQueue()
	s.ownedTimers[a] = true
	s.configNode(a)
	initEntry(e)
}

func (s *SearchState) replaceWorker(a Address, e *nodeEntry) *nodeEntry {
	ne := e.clone()
	s.entries[a] = ne
	s.configNode(a)
	return ne
}

func (s *SearchState) cleanupNode(Address) {
	panic("cannot remove nodes from a SearchState")
}

type searchEnv struct{ s *SearchState }

func (e searchEnv) Send(m Message, from, to Address) {
	e.s.addMessage(NewMessageEnvelope(from, to, deep.CopyValue(m)))
}

func (e searchEnv) Broadcast(m Message, from Address, to []Address) {
	// Copy once; messages are copied again before delivery.
	c := deep.CopyValue(m)
	for _, a := range to {
		e.s.addMessage(NewMessageEnvelope(from, a, c))
	}
}

func (e searchEnv) Set(t Timer, dest Address, min, max time.Duration) {
	te := NewTimerEnvelope(dest, deep.CopyValue(t), min, max)
	root := dest.RootAddress()
	q, ok := e.s.timers[root]
	if !ok {
		logSevere(fmt.Sprintf("timer set for unknown node %v", dest))
		return
	}
	if !e.s.ownedTimers[root] || e.s.frozen.Load() {
		q = q.clone()
		e.s.timers[root] = q
		e.s.ownedTimers[root] = true
	}
	q.add(te)
	e.s.newTimers = append(e.s.newTimers, te)
}

func (e searchEnv) HandlePanic(p any, stack []byte) bool {
	if e.s.thrown == nil {
		e.s.thrown = &ThrownPanic{Value: p, Stack: stack}
	}
	return true
}

func (s *SearchState) addMessage(me *MessageEnvelope) {
	if !s.ownNetwork || s.frozen.Load() {
		s.network = s.network.clone()
		s.ownNetwork = true
	}
	s.network.add(me)
	for _, m := range s.newMessages {
		if m.hash == me.hash {
			return
		}
	}
	s.newMessages = append(s.newMessages, me)
}

func (s *SearchState) configNode(a Address) {
	configureEntry(s.entry(a), searchEnv{s}, framework.Settings{LogExceptions: false})
}

// Previous returns the state this state was stepped from (nil for an
// initial state). Predecessors aren't kept in memory, so it is rebuilt by
// replaying events; the result is equal to, but not the same object as, the
// original predecessor.
func (s *SearchState) Previous() *SearchState {
	if s.path == nil {
		return nil
	}
	return applyEventsExact(s.base, s.path.parent.events())
}

// PreviousEvent returns the event that led to this state (nil for an
// initial state).
func (s *SearchState) PreviousEvent() Event {
	if s.path == nil {
		return nil
	}
	return s.path.event
}

// Depth returns the number of events since the initial state.
func (s *SearchState) Depth() int { return s.depth }

// ThrownPanic returns the panic raised while creating this state, if any.
func (s *SearchState) ThrownPanic() *ThrownPanic { return s.thrown }

// NewMessages returns the messages sent in the step that created this state.
func (s *SearchState) NewMessages() []*MessageEnvelope {
	return append([]*MessageEnvelope(nil), s.newMessages...)
}

// NewTimers returns the timers set in the step that created this state.
func (s *SearchState) NewTimers() []*TimerEnvelope {
	return append([]*TimerEnvelope(nil), s.newTimers...)
}

// Network returns the messages in the network (including dropped ones).
func (s *SearchState) Network() []*MessageEnvelope {
	out := make([]*MessageEnvelope, 0, len(s.network.m)+len(s.dropped.m))
	for _, m := range s.network.m {
		out = append(out, m)
	}
	for k, m := range s.dropped.m {
		if _, ok := s.network.m[k]; !ok {
			out = append(out, m)
		}
	}
	return out
}

// Timers returns the pending timers of a node.
func (s *SearchState) Timers(a Address) []*TimerEnvelope {
	if q, ok := s.timers[a]; ok {
		return append([]*TimerEnvelope(nil), q.timers...)
	}
	return nil
}

// Hash returns the state's fingerprint: nodes, network (including dropped
// messages) and timers. Equal fingerprints mean equal states.
func (s *SearchState) Hash() deep.Hash {
	s.hashMu.Lock()
	defer s.hashMu.Unlock()
	if s.hashValid {
		return s.hash
	}
	var nodes deep.Hash
	for a, e := range s.entries {
		nodes = nodes.Add(deep.Combine(addrHash(a), deep.Hash{uint64(e.kind)}, e.getHash()))
	}
	netSum := s.network.sum
	for k := range s.dropped.m {
		if _, ok := s.network.m[k]; !ok {
			netSum = netSum.Add(k)
		}
	}
	var timers deep.Hash
	for a, q := range s.timers {
		timers = timers.Add(deep.Combine(addrHash(a), q.hash))
	}
	s.hash = deep.Combine(nodes, netSum, timers)
	s.hashValid = true
	return s.hash
}

// Equal reports whether two states have equal nodes, network and timers.
func (s *SearchState) Equal(o *SearchState) bool { return o != nil && s.Hash() == o.Hash() }

// searchKey implements search equivalence: equal states with equal thrown
// panics and, if messages were dropped, equal non-dropped networks.
func (s *SearchState) searchKey() deep.Hash {
	h := s.Hash()
	var thrown deep.Hash
	if s.thrown != nil {
		thrown = deep.HashOf(fmt.Sprint(s.thrown.Value))
	}
	var net deep.Hash
	if len(s.dropped.m) > 0 {
		net = s.network.sum
	}
	return deep.Combine(h, thrown, net)
}

// Events returns the events that may be delivered next.
func (s *SearchState) Events(settings *SearchSettings) []Event {
	if settings == nil {
		settings = NewSearchSettings()
	}
	var events []Event
	for _, m := range s.network.m {
		if _, ok := s.entries[m.To().RootAddress()]; ok && settings.ShouldDeliver(m) {
			events = append(events, m)
		}
	}
	for _, a := range s.addressesLocked() {
		if settings.ShouldDeliverTimersTo(a) {
			for _, t := range s.timers[a].deliverable() {
				events = append(events, t)
			}
		}
	}
	return events
}

// StepEvent delivers an event, returning the successor state (or nil if the
// event cannot be delivered). With skipChecks, the network and settings are
// not consulted.
func (s *SearchState) StepEvent(e Event, settings *SearchSettings, skipChecks bool) *SearchState {
	switch e := e.(type) {
	case *MessageEnvelope:
		return s.StepMessage(e, settings, skipChecks)
	case *TimerEnvelope:
		return s.StepTimer(e, settings, skipChecks)
	}
	return nil
}

// StepMessage delivers a message. Messages stay in the network (they may be
// duplicated).
func (s *SearchState) StepMessage(m *MessageEnvelope, settings *SearchSettings, skipChecks bool) *SearchState {
	if settings == nil {
		settings = NewSearchSettings()
	}
	to := m.To().RootAddress()
	if _, ok := s.entries[to]; !ok {
		return nil
	}
	if !skipChecks && !(s.network.contains(m) && settings.ShouldDeliver(m)) {
		return nil
	}
	ns := s.successor(to, m)
	ns.deliverMessageTo(ns.entry(to), m, deep.CopyValue(m.Message()))
	return ns
}

// CanStepTimer reports whether a timer can fire: its node exists, the
// settings allow timer delivery and the timer is deliverable.
func (s *SearchState) CanStepTimer(t *TimerEnvelope, settings *SearchSettings) bool {
	if settings == nil {
		settings = NewSearchSettings()
	}
	to := t.To().RootAddress()
	q, ok := s.timers[to]
	return ok && s.entries[to] != nil && settings.ShouldDeliverTimersTo(to) && q.isDeliverable(t)
}

// StepTimer fires a timer.
func (s *SearchState) StepTimer(t *TimerEnvelope, settings *SearchSettings, skipChecks bool) *SearchState {
	if settings == nil {
		settings = NewSearchSettings()
	}
	to := t.To().RootAddress()
	if _, ok := s.entries[to]; !ok {
		return nil
	}
	if !skipChecks && !s.CanStepTimer(t, settings) {
		return nil
	}
	ns := s.successor(to, t)
	ns.deliverTimerTo(ns.entry(to), t, deep.CopyValue(t.Timer()))
	ns.timers[to].remove(t)
	return ns
}

// Trace returns the states from the initial state to this one. Intermediate
// states are rebuilt by replaying events.
func (s *SearchState) Trace() []*SearchState {
	if s.path == nil {
		return []*SearchState{s}
	}
	trace := s.base.Trace()
	cur := s.base
	events := s.path.events()
	for _, e := range events[:len(events)-1] {
		next := cur.StepEvent(e, nil, true)
		if next == nil {
			logSevere(fmt.Sprintf("Replaying %v while rebuilding a trace failed; trace is incomplete", e))
			break
		}
		trace = append(trace, next)
		cur = next
	}
	return append(trace, s)
}

// applyEventsExact replays events (all of which must be deliverable) from
// initial.
func applyEventsExact(initial *SearchState, events []Event) *SearchState {
	s := initial
	for _, e := range events {
		next := s.StepEvent(e, nil, true)
		if next == nil {
			logSevere(fmt.Sprintf("Replaying %v while rebuilding a state failed", e))
			return s
		}
		s = next
	}
	return s
}

// HumanReadableTrace reorders the events leading to s so that causally
// related events are grouped together, producing an easier to read trace
// that ends in an equivalent state.
func HumanReadableTrace(s *SearchState) []*SearchState {
	original := s.Trace()

	type graphNode struct {
		next, prev map[*graphNode]bool
		event      Event
		order      int
	}
	whenSent := map[deep.Hash]*graphNode{}
	lastStep := map[Address]*graphNode{}
	var initSteps []*graphNode

	for i := 1; i < len(original); i++ {
		st := original[i]
		ev := st.PreviousEvent()
		n := &graphNode{next: map[*graphNode]bool{}, prev: map[*graphNode]bool{}, event: ev, order: i}
		if me, ok := ev.(*MessageEnvelope); ok {
			if p, ok := whenSent[me.hash]; ok {
				p.next[n] = true
				n.prev[p] = true
			}
		}
		a := ev.LocationRootAddress()
		if p, ok := lastStep[a]; ok {
			p.next[n] = true
			n.prev[p] = true
		}
		lastStep[a] = n
		for _, me := range st.newMessages {
			if _, ok := whenSent[me.hash]; !ok {
				whenSent[me.hash] = n
			}
		}
		if len(n.prev) == 0 {
			initSteps = append(initSteps, n)
		}
	}

	var events []Event
	var stack []*graphNode
	for i := len(initSteps) - 1; i >= 0; i-- {
		stack = append(stack, initSteps[i])
	}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		events = append(events, n.event)
		nexts := make([]*graphNode, 0, len(n.next))
		for nx := range n.next {
			nexts = append(nexts, nx)
		}
		sort.Slice(nexts, func(i, j int) bool { return nexts[i].order > nexts[j].order })
		for _, nx := range nexts {
			delete(nx.prev, n)
			if len(nx.prev) == 0 {
				stack = append(stack, nx)
			}
		}
	}

	initial := original[0]
	trace := []*SearchState{initial}
	prev := initial
	for _, ev := range events {
		next := prev.StepEvent(ev, nil, true)
		if next == nil {
			logSevere("Taking event when generating human-readable trace resulted in nil state, returning original trace")
			return original
		}
		if next.Equal(prev) {
			continue
		}
		trace = append(trace, next)
		prev = next
	}
	return trace
}

// HumanReadableTraceEndState returns the last state of HumanReadableTrace.
func HumanReadableTraceEndState(s *SearchState) *SearchState {
	t := HumanReadableTrace(s)
	return t[len(t)-1]
}

// PrintTrace prints the events and states leading to s.
func (s *SearchState) PrintTrace(w io.Writer) {
	for _, st := range s.Trace() {
		if ev := st.PreviousEvent(); ev != nil {
			fmt.Fprintln(w, "\t"+ev.String())
		}
		fmt.Fprintln(w, st.String())
	}
}

// PrintTraceStderr prints the trace to standard error.
func (s *SearchState) PrintTraceStderr() { s.PrintTrace(os.Stderr) }

// DropPendingMessages temporarily ignores all messages currently in the
// network so they are no longer considered as possible steps. Use with
// caution.
func (s *SearchState) DropPendingMessages() {
	d := s.dropped.clone()
	for _, m := range s.network.m {
		d.add(m)
	}
	s.dropped = d
	s.network = newMsgSet()
	s.ownNetwork = true
	s.invalidate()
}

func (s *SearchState) undrop(pred func(*MessageEnvelope) bool) {
	n := s.network.clone()
	for _, m := range s.dropped.m {
		if pred(m) {
			n.add(m)
		}
	}
	s.network = n
	s.ownNetwork = true
	s.invalidate()
}

// UndropMessages makes all dropped messages deliverable again.
func (s *SearchState) UndropMessages() { s.undrop(func(*MessageEnvelope) bool { return true }) }

// UndropMessagesFrom makes dropped messages sent by a deliverable again.
func (s *SearchState) UndropMessagesFrom(a Address) {
	s.undrop(func(m *MessageEnvelope) bool { return m.From() == a })
}

// UndropMessagesTo makes dropped messages sent to a deliverable again.
func (s *SearchState) UndropMessagesTo(a Address) {
	s.undrop(func(m *MessageEnvelope) bool { return m.To() == a })
}

func (s *SearchState) String() string {
	var nodes []string
	for _, a := range s.addressesLocked() {
		nodes = append(nodes, fmt.Sprintf("%v=%s", a, deep.String(s.entry(a).value())))
	}
	var msgs []string
	for _, m := range s.Network() {
		msgs = append(msgs, m.String())
	}
	sort.Strings(msgs)
	var timers []string
	for _, a := range s.addressesLocked() {
		timers = append(timers, fmt.Sprintf("%v=%s", a, s.timers[a]))
	}
	return fmt.Sprintf("State(nodes={%s}, network=[%s], timers={%s})",
		strings.Join(nodes, ", "), strings.Join(msgs, ", "), strings.Join(timers, ", "))
}
