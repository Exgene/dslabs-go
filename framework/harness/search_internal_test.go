package harness

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
)

// A deliberately buggy system for testing the model checker. The server
// counts every incReq it receives and replies with the count, so a
// duplicated request (the network may deliver a message more than once)
// makes the client's result wrong: req, req, reply is a minimal violation.

type incReq struct{ N int }
type incReply struct{ N, Total int }
type incRetry struct{ N int }

type incServer struct {
	framework.BaseNode
	Total int
}

func (s *incServer) Init() {}

func (s *incServer) HandleIncReq(m incReq, sender Address) {
	s.Total++
	s.Send(incReply{N: m.N, Total: s.Total}, sender)
}

type incClient struct {
	framework.BaseNode
	framework.Monitor
	server Address
	n      int
	result *incReply
}

func (c *incClient) Init() {}

func (c *incClient) SendCommand(cmd Command) {
	c.Lock()
	defer c.Unlock()
	c.n, c.result = cmd.(incReq).N, nil
	c.Send(incReq{N: c.n}, c.server)
	c.Set(incRetry{N: c.n}, 10*time.Millisecond)
}

func (c *incClient) HasResult() bool {
	c.Lock()
	defer c.Unlock()
	return c.result != nil
}

func (c *incClient) GetResult(ctx context.Context) (Result, error) {
	c.Lock()
	defer c.Unlock()
	for c.result == nil {
		if err := c.Wait(ctx); err != nil {
			return nil, err
		}
	}
	return c.result.Total, nil
}

func (c *incClient) HandleIncReply(m incReply, _ Address) {
	if m.N == c.n && c.result == nil {
		c.result = &m
		c.NotifyAll()
	}
}

func (c *incClient) OnIncRetry(t incRetry) {
	if t.N == c.n && c.result == nil {
		c.Send(incReq{N: c.n}, c.server)
		c.Set(t, 10*time.Millisecond)
	}
}

var incServerAddr = framework.LocalAddress("server")

func incState(t *testing.T) *SearchState { return incStateN(t, 1) }

// incStateN creates a state with n clients, each sending one incReq.
func incStateN(t *testing.T, n int) *SearchState {
	t.Helper()
	s := NewSearchState(&NodeGenerator{
		ServerSupplier: func(a Address) framework.Node { return &incServer{BaseNode: framework.NewBaseNode(a)} },
		ClientSupplier: func(a Address) framework.Client {
			return &incClient{BaseNode: framework.NewBaseNode(a), server: incServerAddr}
		},
		WorkloadSupplier: FixedWorkload(EmptyWorkload()),
	})
	s.AddServer(incServerAddr)
	for i := 1; i <= n; i++ {
		s.AddClientWorker(Client(i), WorkloadWithResults([]Command{incReq{1}}, []Result{1}))
	}
	return s
}

func quietSettings() *SearchSettings {
	return NewSearchSettings().OutputFreqSecs(0).MaxTimeSecs(20)
}

func TestBFSFindsMinimalInvariantViolation(t *testing.T) {
	r := BFS(incState(t), quietSettings().AddInvariant(ResultsOK))
	if r.EndCondition != InvariantViolated {
		t.Fatalf("end condition %v, want %v", r.EndCondition, InvariantViolated)
	}
	if d := r.InvariantViolatingState().Depth(); d != 3 {
		t.Errorf("violation found at depth %d, want 3 (req, req, reply)", d)
	}
}

func TestDFSMinimizesTraceAndTraceReplays(t *testing.T) {
	r := DFS(incState(t), quietSettings().MaxDepth(40).AddInvariant(ResultsOK))
	if r.EndCondition != InvariantViolated {
		t.Fatalf("end condition %v, want %v", r.EndCondition, InvariantViolated)
	}
	st := r.InvariantViolatingState()

	// Minimization (as in DSLabs) is local: no single event can be removed
	// while still violating the invariant. Random DFS may find, e.g., three
	// requests and the reply carrying total=3, which is locally minimal.
	trace := st.Trace()
	var all []Event
	for _, s := range trace[1:] {
		all = append(all, s.PreviousEvent())
	}
	for i := range all {
		without := append(append([]Event(nil), all[:i]...), all[i+1:]...)
		got := applyEvents(trace[0], without)
		// applyEvents stops at the first event that can't be taken.
		if got.Depth()-trace[0].Depth() == len(without) && stateMatches(got, r.InvariantViolated()) {
			t.Errorf("trace is not minimal: removing step %d (%v) still violates the invariant", i+1, all[i])
		}
	}

	// The trace is rebuilt by replaying events from anchors: it must start
	// at the initial state, end at st, and each step must replay exactly.
	if len(trace) != st.Depth()+1 || trace[len(trace)-1] != st || trace[0].PreviousEvent() != nil {
		t.Fatalf("bad trace shape: len %d for depth %d", len(trace), st.Depth())
	}
	for i := 1; i < len(trace); i++ {
		e := trace[i].PreviousEvent()
		if next := trace[i-1].StepEvent(e, nil, true); next == nil || !next.Equal(trace[i]) {
			t.Fatalf("step %d (%v) does not replay to the recorded state", i, e)
		}
	}
	if !st.Previous().Equal(trace[len(trace)-2]) {
		t.Error("Previous() differs from the trace's second-to-last state")
	}
	var sb strings.Builder
	st.PrintTrace(&sb)
	if !strings.Contains(sb.String(), "IncReq") && !strings.Contains(sb.String(), "incReq") {
		t.Errorf("printed trace does not mention the request:\n%s", sb.String())
	}
}

// Deep states replay from checkpoints rather than from the initial state.
func TestTraceAcrossCheckpoints(t *testing.T) {
	s := incState(t)
	settings := quietSettings().DeliverTimers(false)
	for range 3 * checkpointInterval {
		events := s.Events(settings)
		if len(events) == 0 {
			t.Fatal("ran out of events")
		}
		s = s.StepEvent(events[0], settings, false)
	}
	if s.base == nil || s.base.Depth() == 0 {
		t.Fatalf("state at depth %d is anchored at the initial state", s.Depth())
	}
	trace := s.Trace()
	if len(trace) != s.Depth()+1 {
		t.Fatalf("trace length %d, want %d", len(trace), s.Depth()+1)
	}
	for i := 1; i < len(trace); i++ {
		if next := trace[i-1].StepEvent(trace[i].PreviousEvent(), nil, true); !next.Equal(trace[i]) {
			t.Fatalf("step %d does not replay", i)
		}
	}
}

func bfsCount(t *testing.T, budget uint64) (int64, EndCondition, bool) {
	t.Helper()
	old := searchMemoryBytes
	searchMemoryBytes = budget
	defer func() { searchMemoryBytes = old }()

	settings := quietSettings().MaxDepth(8)
	b := &bfs{}
	s := newSearch(settings, b)
	b.s = s
	r := s.run(incStateN(t, 3))
	return b.states.Load(), r.EndCondition, b.compact
}

// Storing the frontier compactly must not change what BFS explores.
func TestCompactFrontierExploresSameStates(t *testing.T) {
	full, endFull, compactFull := bfsCount(t, 1<<62)
	compact, endCompact, compacted := bfsCount(t, 1)
	if compactFull || !compacted {
		t.Fatalf("compaction flags wrong: full run %v, compact run %v", compactFull, compacted)
	}
	if endFull != SpaceExhausted || endCompact != SpaceExhausted {
		t.Fatalf("end conditions %v and %v, want both %v", endFull, endCompact, SpaceExhausted)
	}
	if full != compact {
		t.Errorf("full frontier explored %d states, compact frontier %d", full, compact)
	}
	if full < 1024 {
		t.Errorf("only %d states explored; the test needs enough to trigger compaction", full)
	}
}

func TestPredicateCombinators(t *testing.T) {
	s := incState(t)
	yes := Predicate("yes", func(State) bool { return true })
	no := Predicate("no", func(State) bool { return false })
	boom := Predicate("boom", func(State) bool { panic("boom") })

	cases := []struct {
		p    *StatePredicate
		want bool
	}{
		{yes, true}, {no, false}, {yes.Negate(), false},
		{yes.And(no), false}, {yes.Or(no), true}, {no.Implies(no), true}, {yes.Implies(no), false},
	}
	for _, c := range cases {
		if got := c.p.Test(s).Value; got != c.want {
			t.Errorf("%s = %v, want %v", c.p.Name(), got, c.want)
		}
	}
	r := boom.Test(s)
	if !r.Panicked || r.ErrorMessage() == "" {
		t.Errorf("panicking predicate not reported: %+v", r)
	}
}

func TestDoReplacements(t *testing.T) {
	a := framework.LocalAddress("client7")
	c, r := DoReplacements("PUT:%a-%i:%r5", "%r5 %i-1 %i+1", true, a, 3)
	parts := strings.SplitN(c, ":", 3)
	if parts[1] != "client7-3" || len(parts[2]) != 5 {
		t.Fatalf("command %q", c)
	}
	if r != parts[2]+" 2 4" {
		t.Errorf("result %q does not reuse the command's random value %q", r, parts[2])
	}
}

func TestWorkloadBuilderRepeats(t *testing.T) {
	parser := func(c, r string, hasResult bool) (Command, Result, error) { return c, r, nil }
	w := NewWorkloadBuilder().
		Parser(parser).
		CommandStrings("cmd-%i").
		ResultStrings("res-%i").
		NumTimes(3).
		Build()
	a := framework.LocalAddress("client1")
	for i := 1; i <= 3; i++ {
		if !w.HasNext() {
			t.Fatalf("workload ended after %d commands", i-1)
		}
		c, r := w.NextCommandAndResult(a)
		if c != "cmd-"+string(rune('0'+i)) || r != "res-"+string(rune('0'+i)) {
			t.Errorf("command %d = %v -> %v", i, c, r)
		}
	}
	if w.HasNext() {
		t.Error("workload has more than 3 commands")
	}
}
