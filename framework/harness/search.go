package harness

import (
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
)

// EndCondition says why a search ended.
type EndCondition int

// End conditions.
const (
	SpaceExhausted EndCondition = iota
	TimeExhausted
	InvariantViolated
	GoalFound
	ExceptionThrown
)

func (e EndCondition) String() string {
	return [...]string{"SPACE_EXHAUSTED", "TIME_EXHAUSTED", "INVARIANT_VIOLATED", "GOAL_FOUND", "EXCEPTION_THROWN"}[e]
}

// SearchResults holds the outcome of a search.
type SearchResults struct {
	mu sync.Mutex

	InvariantsTested []*StatePredicate
	GoalsSought      []*StatePredicate
	EndCondition     EndCondition

	invariantState  *SearchState
	invariantResult *PredicateResult
	goalState       *SearchState
	goalResult      *PredicateResult
	exceptionState  *SearchState
	exceptionThrown bool
}

// InvariantViolatingState returns the state violating an invariant, if any.
func (r *SearchResults) InvariantViolatingState() *SearchState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.invariantState
}

// InvariantViolated returns the violated invariant's result, if any.
func (r *SearchResults) InvariantViolated() *PredicateResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.invariantResult
}

// GoalMatchingState returns the state matching a goal, if any.
func (r *SearchResults) GoalMatchingState() *SearchState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.goalState
}

// GoalMatched returns the matched goal's result, if any.
func (r *SearchResults) GoalMatched() *PredicateResult {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.goalResult
}

// ExceptionalState returns the state in which a handler panicked, if any.
func (r *SearchResults) ExceptionalState() *SearchState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.exceptionState
}

func (r *SearchResults) setInvariantViolated(s *SearchState, p *PredicateResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.invariantState == nil {
		r.invariantState, r.invariantResult = s, p
	}
}

func (r *SearchResults) setGoalFound(s *SearchState, p *PredicateResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.goalState == nil {
		r.goalState, r.goalResult = s, p
	}
}

func (r *SearchResults) setExceptionThrown(s *SearchState) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.exceptionThrown = true
	if r.exceptionState == nil {
		r.exceptionState = s
	}
}

func (r *SearchResults) terminal() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.invariantResult != nil || r.exceptionThrown || r.goalResult != nil
}

type stateStatus int

const (
	statusValid stateStatus = iota
	statusTerminal
	statusPruned
)

type strategy interface {
	searchType() string
	initSearch(initial *SearchState)
	status(elapsed float64) string
	// spaceExhausted may assume no workers are active.
	spaceExhausted() bool
	// getWorker returns the next unit of work, or nil if none is available.
	// Called with the search lock held.
	getWorker() func()
}

type search struct {
	settings *SearchSettings
	results  *SearchResults
	strat    strategy

	mu            sync.Mutex
	workerCond    *sync.Cond
	activeWorkers int
	stopped       bool
	start         time.Time
}

func newSearch(settings *SearchSettings, strat strategy) *search {
	s := &search{settings: settings, strat: strat, results: &SearchResults{
		InvariantsTested: settings.Invariants(),
		GoalsSought:      settings.Goals(),
	}}
	s.workerCond = sync.NewCond(&s.mu)
	return s
}

// finished must be called with s.mu held.
func (s *search) finished() bool {
	return (s.activeWorkers == 0 && s.strat.spaceExhausted()) ||
		s.settings.TimeUp(s.start) ||
		s.results.terminal()
}

func (s *search) printStatus() {
	elapsed := time.Since(s.start).Seconds()
	if elapsed == 0 {
		elapsed = 0.01
	}
	fmt.Println("\t" + s.strat.status(elapsed))
}

// checkState checks invariants, goals, determinism and prunes for a state.
// parent is the state st was stepped from (nil for the initial state).
func (s *search) checkState(st, parent *SearchState, minimize bool) stateStatus {
	if st.thrown != nil {
		if minimize {
			s.results.setExceptionThrown(nil)
			st = minimizeExceptionCausingTrace(st)
		}
		s.results.setExceptionThrown(st)
		return statusTerminal
	}

	if r := s.settings.InvariantViolated(st); r != nil {
		if minimize {
			s.results.setInvariantViolated(nil, r)
			st = minimizeTrace(st, r)
		}
		s.results.setInvariantViolated(st, r)
		return statusTerminal
	}

	if r := s.settings.GoalMatched(st); r != nil {
		if minimize {
			s.results.setGoalFound(nil, r)
			st = minimizeTrace(st, r)
		}
		s.results.setGoalFound(st, r)
		return statusTerminal
	}

	if doErrorChecks() && parent != nil {
		e := st.PreviousEvent()
		if again := parent.StepEvent(e, s.settings, true); again == nil || !again.Equal(st) {
			logNotDeterministic(e, parent)
		}
		if doAllChecks() && e.IsMessage() {
			if again := st.StepEvent(e, s.settings, true); again == nil || !again.Equal(st) {
				logNotIdempotent(e, parent)
			}
		}
	}

	if s.settings.ShouldPrune(st) {
		return statusPruned
	}
	if s.settings.DepthLimited() && st.depth >= s.settings.GetMaxDepth() {
		return statusPruned
	}
	return statusValid
}

var checkLogged sync.Map

func logNotDeterministic(e Event, prev *SearchState) {
	if _, dup := checkLogged.LoadOrStore("det:"+e.String(), true); dup {
		return
	}
	fmt.Fprintf(os.Stderr, "ERROR: Handling %v is not deterministic; delivering it twice to the same state gave different results.\nState:\n%v\n\n", e, prev)
}

func logNotIdempotent(e Event, prev *SearchState) {
	if _, dup := checkLogged.LoadOrStore("idem:"+e.String(), true); dup {
		return
	}
	fmt.Fprintf(os.Stderr, "WARNING: Handling %v is not idempotent (this is not necessarily an error).\nState:\n%v\n\n", e, prev)
}

func (s *search) run(initial *SearchState) *SearchResults {
	s.start = time.Now()
	s.strat.initSearch(initial)
	output := s.settings.ShouldOutputStatus()
	if output {
		fmt.Printf("Starting %s search...\n", s.strat.searchType())
	}

	if s.settings.MultiThreaded() {
		var wg sync.WaitGroup
		for i := 0; i < s.settings.GetNumThreads(); i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					s.mu.Lock()
					var w func()
					for {
						if s.stopped {
							s.mu.Unlock()
							return
						}
						if w = s.strat.getWorker(); w != nil {
							break
						}
						s.workerCond.Wait()
					}
					s.activeWorkers++
					s.mu.Unlock()

					w()

					s.mu.Lock()
					s.activeWorkers--
					if s.finished() {
						s.stopped = true
					}
					s.workerCond.Broadcast()
					s.mu.Unlock()
				}
			}()
		}

		statusDone := make(chan struct{})
		statusExited := make(chan struct{})
		go func() {
			defer close(statusExited)
			if !output {
				return
			}
			freq := time.Duration(s.settings.getOutputFreqSecs()) * time.Second
			t := time.NewTicker(freq)
			defer t.Stop()
			for {
				select {
				case <-statusDone:
					return
				case <-t.C:
					s.printStatus()
				}
			}
		}()

		for {
			s.mu.Lock()
			done := s.stopped || s.finished()
			if done {
				s.stopped = true
				s.workerCond.Broadcast()
			}
			s.mu.Unlock()
			if done {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		wg.Wait()
		close(statusDone)
		<-statusExited
	} else {
		var lastLogged time.Time
		freq := time.Duration(s.settings.getOutputFreqSecs()) * time.Second
		for {
			s.mu.Lock()
			done := s.finished()
			var w func()
			if !done {
				w = s.strat.getWorker()
			}
			s.mu.Unlock()
			if done || w == nil {
				break
			}
			if output && time.Since(lastLogged) > freq {
				lastLogged = time.Now()
				s.printStatus()
			}
			w()
		}
	}

	if output {
		s.printStatus()
		fmt.Println("Search finished.")
		fmt.Println()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.results
	switch {
	case r.ExceptionalState() != nil:
		r.EndCondition = ExceptionThrown
	case r.InvariantViolatingState() != nil:
		r.EndCondition = InvariantViolated
	case r.GoalMatchingState() != nil:
		r.EndCondition = GoalFound
	case s.activeWorkers == 0 && s.strat.spaceExhausted():
		r.EndCondition = SpaceExhausted
	default:
		r.EndCondition = TimeExhausted
	}
	return r
}

// BFS runs a breadth-first search from initial.
func BFS(initial *SearchState, settings *SearchSettings) *SearchResults {
	if settings == nil {
		settings = NewSearchSettings()
	}
	b := &bfs{}
	s := newSearch(settings, b)
	b.s = s
	return s.run(initial)
}

// DFS runs a random depth-first search (repeated random probes) from initial.
// It never exhausts the space; it ends on a time limit, a goal or a
// violation.
func DFS(initial *SearchState, settings *SearchSettings) *SearchResults {
	if settings == nil {
		settings = NewSearchSettings()
	}
	d := &randomDFS{}
	s := newSearch(settings, d)
	d.s = s
	return s.run(initial)
}

/* Breadth-first search */

const discoveredShards = 64

type discoveredSet struct {
	shards [discoveredShards]struct {
		mu sync.Mutex
		m  map[deep.Hash]struct{}
	}
}

func newDiscoveredSet() *discoveredSet {
	d := &discoveredSet{}
	for i := range d.shards {
		d.shards[i].m = map[deep.Hash]struct{}{}
	}
	return d
}

func (d *discoveredSet) add(h deep.Hash) bool {
	sh := &d.shards[h[0]%discoveredShards]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if _, ok := sh.m[h]; ok {
		return false
	}
	sh.m[h] = struct{}{}
	return true
}

// frontierItem is a state waiting to be explored: either the state itself
// or, to save memory, the anchor and events it can be rebuilt from.
type frontierItem struct {
	state *SearchState
	base  *SearchState
	path  *traceNode
	depth int
}

func (f frontierItem) materialize() *SearchState {
	if f.state != nil {
		return f.state
	}
	return applyEventsExact(f.base, f.path.events())
}

type bfs struct {
	s *search

	qmu   sync.Mutex
	queue []frontierItem
	head  int
	// compact is set once the heap grows past the search memory budget;
	// from then on new frontier states are stored as (anchor, events).
	compact bool
	pushes  int

	discovered *discoveredSet
	states     atomic.Int64
	maxDepth   atomic.Int64

	activeWorkers atomic.Int64
	initialDepth  int
	currentDepth  int
}

func (b *bfs) searchType() string { return "breadth-first" }

func (b *bfs) status(elapsed float64) string {
	n := b.states.Load()
	return fmt.Sprintf("Explored: %d, Depth: %d (%.2fs, %.2fK states/s)", n, b.maxDepth.Load(), elapsed, float64(n)/elapsed/1000)
}

func (b *bfs) initSearch(initial *SearchState) {
	b.discovered = newDiscoveredSet()
	b.queue = []frontierItem{{state: initial, depth: initial.depth}}
	b.discovered.add(initial.searchKey())
	b.maxDepth.Store(int64(initial.depth))
	b.initialDepth = initial.depth
	b.currentDepth = initial.depth
}

func (b *bfs) spaceExhausted() bool {
	b.qmu.Lock()
	defer b.qmu.Unlock()
	return b.head >= len(b.queue)
}

var heapSample = []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}

func (b *bfs) push(s *SearchState) {
	b.qmu.Lock()
	defer b.qmu.Unlock()
	b.pushes++
	if !b.compact && b.pushes%512 == 0 {
		metrics.Read(heapSample)
		if heapSample[0].Value.Kind() == metrics.KindUint64 && heapSample[0].Value.Uint64() > searchMemoryBytes {
			b.compact = true
			framework.Logf(framework.LevelInfo, "Search frontier exceeds memory budget; storing it compactly")
		}
	}
	if b.compact && s.path != nil {
		b.queue = append(b.queue, frontierItem{base: s.base, path: s.path, depth: s.depth})
	} else {
		b.queue = append(b.queue, frontierItem{state: s, depth: s.depth})
	}
}

func (b *bfs) getWorker() func() {
	b.qmu.Lock()
	defer b.qmu.Unlock()
	if b.head >= len(b.queue) {
		return nil
	}
	head := b.queue[b.head]
	// Don't explore states of multiple depths at the same time.
	if b.activeWorkers.Load() > 0 && head.depth > b.currentDepth {
		return nil
	}
	b.queue[b.head] = frontierItem{}
	b.head++
	if b.head > 4096 && b.head*2 > len(b.queue) {
		b.queue = append([]frontierItem(nil), b.queue[b.head:]...)
		b.head = 0
	}
	if head.depth > b.currentDepth {
		b.currentDepth = head.depth
	}
	b.activeWorkers.Add(1)
	return func() { b.explore(head.materialize()) }
}

func (b *bfs) explore(node *SearchState) {
	defer b.activeWorkers.Add(-1)
	if node.depth == b.initialDepth {
		b.states.Add(1)
		if b.s.checkState(node, nil, false) == statusTerminal {
			return
		}
	}
	for _, ev := range node.Events(b.s.settings) {
		succ := node.StepEvent(ev, b.s.settings, true)
		if succ == nil || !b.discovered.add(succ.searchKey()) {
			continue
		}
		for {
			cur := b.maxDepth.Load()
			if int64(succ.depth) <= cur || b.maxDepth.CompareAndSwap(cur, int64(succ.depth)) {
				break
			}
		}
		b.states.Add(1)
		switch b.s.checkState(succ, node, false) {
		case statusTerminal:
			return
		case statusPruned:
			continue
		}
		b.push(succ)
	}
}

/* Random depth-first search */

type randomDFS struct {
	s       *search
	initial *SearchState
	states  atomic.Int64
	probes  atomic.Int64
}

func (d *randomDFS) searchType() string { return "random depth-first" }

func (d *randomDFS) status(elapsed float64) string {
	n := d.states.Load()
	if d.s.settings.DepthLimited() {
		return fmt.Sprintf("Explored: %d, Num Probes: %d (%.2fs, %.2fK explored/s)", n, d.probes.Load(), elapsed, float64(n)/elapsed/1000)
	}
	return fmt.Sprintf("Explored: %d (%.2fs, %.2fK explored/s)", n, elapsed, float64(n)/elapsed/1000)
}

func (d *randomDFS) initSearch(initial *SearchState) { d.initial = initial }

func (d *randomDFS) spaceExhausted() bool { return false }

func (d *randomDFS) getWorker() func() { return d.probe }

func (d *randomDFS) probe() {
	d.probes.Add(1)
	d.states.Add(1)
	for current := d.initial; current != nil; {
		events := current.Events(d.s.settings)
		rand.Shuffle(len(events), func(i, j int) { events[i], events[j] = events[j], events[i] })
		var next *SearchState
		for _, ev := range events {
			st := current.StepEvent(ev, d.s.settings, true)
			if st == nil {
				continue
			}
			d.states.Add(1)
			status := d.s.checkState(st, current, true)
			if status == statusTerminal {
				return
			}
			if status == statusPruned {
				continue
			}
			next = st
			break
		}
		current = next
		if d.s.results.terminal() || d.s.settings.TimeUp(d.s.start) {
			return
		}
	}
}

/* Trace minimization */

func minimizeTrace(st *SearchState, expected *PredicateResult) *SearchState {
	for {
		shortened := false
		var events []Event
		trace := st.Trace()
		for i := len(trace) - 1; i > 0; i-- {
			test := applyEvents(trace[i-1], events)
			if stateMatches(test, expected) {
				shortened = true
				st = test
			} else {
				events = append([]Event{trace[i].PreviousEvent()}, events...)
			}
		}
		if !shortened {
			return st
		}
	}
}

func stateMatches(s *SearchState, r *PredicateResult) bool {
	if s == nil {
		return false
	}
	if r.Panicked {
		return r.Predicate.Test(s).Panicked
	}
	r2 := r.Predicate.TestUnless(s, !r.Value)
	return r2 != nil && !r2.Panicked
}

func minimizeExceptionCausingTrace(st *SearchState) *SearchState {
	want := reflect.TypeOf(st.thrown.Value)
	pred := Predicate("", func(s State) bool {
		ss, ok := s.(*SearchState)
		return ok && ss.thrown != nil && reflect.TypeOf(ss.thrown.Value) == want
	})
	return minimizeTrace(st, pred.Test(st))
}

func applyEvents(initial *SearchState, events []Event) *SearchState {
	s := initial
	for _, e := range events {
		next := s.StepEvent(e, nil, false)
		if next == nil {
			break
		}
		s = next
	}
	return s
}
