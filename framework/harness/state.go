package harness

import (
	"fmt"
	"slices"
	"sync"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
)

// NodeGenerator creates the nodes and workloads of a system under test.
type NodeGenerator struct {
	ServerSupplier   func(a Address) framework.Node
	ClientSupplier   func(a Address) framework.Client
	WorkloadSupplier func(a Address) Workload
}

// FixedWorkload returns a workload supplier that always returns w.
func FixedWorkload(w Workload) func(Address) Workload {
	return func(Address) Workload { return w }
}

func (g *NodeGenerator) workload(a Address) Workload {
	if g.WorkloadSupplier == nil {
		return EmptyWorkload()
	}
	return g.WorkloadSupplier(a)
}

// State is the view of a system state used by predicates. Both RunState and
// SearchState implement it.
type State interface {
	Addresses() []Address
	ServerAddresses() []Address
	Servers() []framework.Node
	Server(a Address) framework.Node
	ClientWorkerAddresses() []Address
	ClientWorkers() []*ClientWorker
	ClientWorker(a Address) *ClientWorker
	ClientAddresses() []Address
	Client(a Address) framework.Client
	HasNode(a Address) bool
	NumNodes() int
	NumServers() int
	ClientWorkersDone() bool
	ResultsOK() bool
	Results() map[Address][]Result
	// Network returns the messages in the network.
	Network() []*MessageEnvelope
	// Timers returns the pending timers of a node.
	Timers(a Address) []*TimerEnvelope
}

type nodeKind uint8

const (
	kindServer nodeKind = iota
	kindClientWorker
	kindClient
)

// nodeEntry holds a node of a state. Entries are immutable once shared
// between states: a state replaces the entry when it modifies a node.
type nodeEntry struct {
	kind nodeKind
	node framework.Node // servers and clients
	cw   *ClientWorker  // client workers

	once sync.Once
	hash deep.Hash
}

func (e *nodeEntry) value() any {
	if e.kind == kindClientWorker {
		return e.cw
	}
	return e.node
}

func (e *nodeEntry) getHash() deep.Hash {
	e.once.Do(func() { e.hash = deep.HashOf(e.value()) })
	return e.hash
}

func (e *nodeEntry) clone() *nodeEntry {
	ne := &nodeEntry{kind: e.kind}
	if e.kind == kindClientWorker {
		ne.cw = deep.Copy(e.cw)
	} else {
		ne.node = deep.Copy(e.node)
	}
	return ne
}

type stateHooks interface {
	// replaceWorker returns the entry to mutate when changing a client
	// worker's workload: the entry itself in run mode, a configured copy in
	// search mode (whose entries may be shared with other states).
	replaceWorker(a Address, e *nodeEntry) *nodeEntry
	setupNode(a Address)
	cleanupNode(a Address)
	invalidate()
}

// abstractState is the node bookkeeping shared by RunState and SearchState.
type abstractState struct {
	mu      *sync.Mutex // non-nil for RunState
	hooks   stateHooks
	gen     *NodeGenerator
	entries map[Address]*nodeEntry
	// insertion-ordered addresses; slices are never appended in place.
	servers, clientWorkers, clients []Address
}

func newAbstractState(gen *NodeGenerator, hooks stateHooks, mu *sync.Mutex) abstractState {
	if gen == nil {
		panic("node generator must not be nil")
	}
	return abstractState{mu: mu, hooks: hooks, gen: gen, entries: map[Address]*nodeEntry{}}
}

func (s *abstractState) shallowCopy(hooks stateHooks) abstractState {
	entries := make(map[Address]*nodeEntry, len(s.entries))
	for k, v := range s.entries {
		entries[k] = v
	}
	return abstractState{
		mu: s.mu, hooks: hooks, gen: s.gen, entries: entries,
		servers: s.servers, clientWorkers: s.clientWorkers, clients: s.clients,
	}
}

func (s *abstractState) lock() {
	if s.mu != nil {
		s.mu.Lock()
	}
}

func (s *abstractState) unlock() {
	if s.mu != nil {
		s.mu.Unlock()
	}
}

func (s *abstractState) addressesLocked() []Address {
	out := make([]Address, 0, len(s.entries))
	out = append(out, s.servers...)
	out = append(out, s.clientWorkers...)
	return append(out, s.clients...)
}

// Addresses returns the addresses of all nodes.
func (s *abstractState) Addresses() []Address {
	s.lock()
	defer s.unlock()
	return s.addressesLocked()
}

// ServerAddresses returns the servers' addresses.
func (s *abstractState) ServerAddresses() []Address {
	s.lock()
	defer s.unlock()
	return slices.Clone(s.servers)
}

// ClientWorkerAddresses returns the client workers' addresses.
func (s *abstractState) ClientWorkerAddresses() []Address {
	s.lock()
	defer s.unlock()
	return slices.Clone(s.clientWorkers)
}

// ClientAddresses returns the (bare) clients' addresses.
func (s *abstractState) ClientAddresses() []Address {
	s.lock()
	defer s.unlock()
	return slices.Clone(s.clients)
}

// Servers returns the server nodes.
func (s *abstractState) Servers() []framework.Node {
	s.lock()
	defer s.unlock()
	out := make([]framework.Node, 0, len(s.servers))
	for _, a := range s.servers {
		out = append(out, s.entries[a].node)
	}
	return out
}

// Server returns the server with the given address, or nil.
func (s *abstractState) Server(a Address) framework.Node {
	s.lock()
	defer s.unlock()
	if e, ok := s.entries[a]; ok && e.kind == kindServer {
		return e.node
	}
	return nil
}

// ClientWorkers returns the client workers.
func (s *abstractState) ClientWorkers() []*ClientWorker {
	s.lock()
	defer s.unlock()
	out := make([]*ClientWorker, 0, len(s.clientWorkers))
	for _, a := range s.clientWorkers {
		out = append(out, s.entries[a].cw)
	}
	return out
}

// ClientWorker returns the client worker with the given address, or nil.
func (s *abstractState) ClientWorker(a Address) *ClientWorker {
	s.lock()
	defer s.unlock()
	if e, ok := s.entries[a]; ok && e.kind == kindClientWorker {
		return e.cw
	}
	return nil
}

// Client returns the bare client with the given address, or nil.
func (s *abstractState) Client(a Address) framework.Client {
	s.lock()
	defer s.unlock()
	if e, ok := s.entries[a]; ok && e.kind == kindClient {
		return e.node.(framework.Client)
	}
	return nil
}

// HasNode reports whether a node with the given address exists.
func (s *abstractState) HasNode(a Address) bool {
	s.lock()
	defer s.unlock()
	_, ok := s.entries[a]
	return ok
}

// NumNodes returns the number of nodes.
func (s *abstractState) NumNodes() int {
	s.lock()
	defer s.unlock()
	return len(s.entries)
}

// NumServers returns the number of servers.
func (s *abstractState) NumServers() int {
	s.lock()
	defer s.unlock()
	return len(s.servers)
}

// ClientWorkersDone reports whether every client worker is done.
func (s *abstractState) ClientWorkersDone() bool {
	for _, c := range s.ClientWorkers() {
		if !c.Done() {
			return false
		}
	}
	return true
}

// ResultsOK reports whether every client worker got the expected results.
func (s *abstractState) ResultsOK() bool {
	for _, c := range s.ClientWorkers() {
		if !c.ResultsOK() {
			return false
		}
	}
	return true
}

// Results returns each client worker's results.
func (s *abstractState) Results() map[Address][]Result {
	out := map[Address][]Result{}
	for _, c := range s.ClientWorkers() {
		out[c.Address()] = c.Results()
	}
	return out
}

func (s *abstractState) entry(a Address) *nodeEntry {
	return s.entries[a]
}

func (s *abstractState) addEntry(a Address, e *nodeEntry) bool {
	if _, ok := s.entries[a]; ok {
		logSevere(fmt.Sprintf("Re-adding an existing address %v to state", a))
		return false
	}
	s.entries[a] = e
	switch e.kind {
	case kindServer:
		s.servers = append(slices.Clip(s.servers), a)
	case kindClientWorker:
		s.clientWorkers = append(slices.Clip(s.clientWorkers), a)
	case kindClient:
		s.clients = append(slices.Clip(s.clients), a)
	}
	s.hooks.setupNode(a)
	s.hooks.invalidate()
	return true
}

// AddServer adds a server created by the node generator.
func (s *abstractState) AddServer(a Address) {
	s.lock()
	defer s.unlock()
	s.addEntry(a, &nodeEntry{kind: kindServer, node: s.gen.ServerSupplier(a)})
}

// AddClientWorker adds a client worker. If workload is nil, the generator's
// workload is used. Results are recorded.
func (s *abstractState) AddClientWorker(a Address, workload Workload) {
	s.addClientWorker(a, workload, true)
}

// AddClientWorkerUnrecorded adds a client worker that does not record its
// commands and results (for long-running workloads). If workload is nil, the
// generator's workload is used.
func (s *abstractState) AddClientWorkerUnrecorded(a Address, workload Workload) {
	s.addClientWorker(a, workload, false)
}

func (s *abstractState) addClientWorker(a Address, workload Workload, record bool) {
	s.lock()
	defer s.unlock()
	if workload == nil {
		workload = s.gen.workload(a)
	}
	cw := NewClientWorker(s.gen.ClientSupplier(a), workload, record)
	s.addEntry(a, &nodeEntry{kind: kindClientWorker, cw: cw})
}

// AddClient adds a bare client (driven directly by the test) and returns it.
func (s *abstractState) AddClient(a Address) framework.Client {
	s.lock()
	defer s.unlock()
	c := s.gen.ClientSupplier(a)
	if !s.addEntry(a, &nodeEntry{kind: kindClient, node: c}) {
		return nil
	}
	return c
}

// RemoveNode removes a node from the state (and stops it, in a RunState).
func (s *abstractState) RemoveNode(a Address) {
	s.lock()
	defer s.unlock()
	e, ok := s.entries[a]
	if !ok {
		return
	}
	delete(s.entries, a)
	del := func(l []Address) []Address {
		return slices.DeleteFunc(slices.Clone(l), func(x Address) bool { return x == a })
	}
	switch e.kind {
	case kindServer:
		s.servers = del(s.servers)
	case kindClientWorker:
		s.clientWorkers = del(s.clientWorkers)
	case kindClient:
		s.clients = del(s.clients)
	}
	s.hooks.cleanupNode(a)
	s.hooks.invalidate()
}

func (s *abstractState) forWorkers(only Address, fn func(cw *ClientWorker)) {
	s.lock()
	defer s.unlock()
	for _, a := range s.clientWorkers {
		if only != nil && a != only {
			continue
		}
		ne := s.hooks.replaceWorker(a, s.entries[a])
		s.entries[a] = ne
		fn(ne.cw)
	}
	s.hooks.invalidate()
}

// AddCommand adds a command to every client worker's workload.
func (s *abstractState) AddCommand(c Command) {
	s.forWorkers(nil, func(cw *ClientWorker) { cw.AddCommand(c) })
}

// AddCommandWithResult adds a command and expected result to every client
// worker's workload.
func (s *abstractState) AddCommandWithResult(c Command, r Result) {
	s.forWorkers(nil, func(cw *ClientWorker) { cw.AddCommandWithResult(c, r) })
}

// AddCommandString adds a command string to every client worker's workload.
func (s *abstractState) AddCommandString(c string) {
	s.forWorkers(nil, func(cw *ClientWorker) { cw.AddCommandString(c) })
}

// AddCommandStringWithResult adds a command string and result string to every
// client worker's workload.
func (s *abstractState) AddCommandStringWithResult(c, r string) {
	s.forWorkers(nil, func(cw *ClientWorker) { cw.AddCommandStringWithResult(c, r) })
}

// AddCommandTo adds a command to one client worker's workload.
func (s *abstractState) AddCommandTo(a Address, c Command) {
	s.forWorkers(a, func(cw *ClientWorker) { cw.AddCommand(c) })
}

// AddCommandStringTo adds a command string to one client worker's workload.
func (s *abstractState) AddCommandStringTo(a Address, c string) {
	s.forWorkers(a, func(cw *ClientWorker) { cw.AddCommandString(c) })
}

// deliverMessage delivers a message to the node with root address a.
func (s *abstractState) deliverMessageTo(e *nodeEntry, m *MessageEnvelope, msg Message) {
	if e.kind == kindClientWorker {
		e.cw.deliverMessage(msg, m.From(), m.To())
	} else {
		framework.DeliverMessage(e.node, msg, m.From(), m.To())
	}
}

func (s *abstractState) deliverTimerTo(e *nodeEntry, t *TimerEnvelope, timer Timer) {
	if e.kind == kindClientWorker {
		e.cw.deliverTimer(timer, t.To())
	} else {
		framework.DeliverTimer(e.node, timer, t.To())
	}
}

func configureEntry(e *nodeEntry, env framework.Environment, settings framework.Settings) {
	if e.kind == kindClientWorker {
		e.cw.configure(env, settings)
	} else {
		framework.Configure(e.node, env, settings)
	}
}

func initEntry(e *nodeEntry) {
	if e.kind == kindClientWorker {
		e.cw.init()
	} else {
		framework.InitNode(e.node)
	}
}
