package harness_test

import (
	"context"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/harness"
)

// A tiny system exercising sub-nodes. The client sends a request to the
// server's root node, which forwards it to its "counter" sub-node with
// HandleMessageLocally. The sub-node counts requests, sets a timer on itself
// and, when the timer fires, replies to the client directly from its
// sub-address. This checks that sub-nodes send and receive timers through
// the right state's environment after the harness copies nodes.

type subReq struct{ N int }
type subReply struct{ N, Count int }
type subTimer struct {
	N      int
	Client framework.Address
}
type subRetry struct{ N int }
type subFwd struct {
	Req    subReq
	Client framework.Address
}

type counter struct {
	framework.BaseNode
	Count int
}

func (c *counter) Init() {}

func (c *counter) HandleSubFwd(m subFwd, _ framework.Address) {
	c.Count++
	c.Set(subTimer{N: m.Req.N, Client: m.Client}, 5*time.Millisecond)
}

func (c *counter) OnSubTimer(t subTimer) {
	c.Send(subReply{N: t.N, Count: c.Count}, t.Client)
}

type parent struct {
	framework.BaseNode
	sub framework.Address
}

func (p *parent) Init() {
	p.sub = framework.NewSubAddress(p.Address(), "counter")
	c := &counter{BaseNode: framework.NewBaseNode(p.sub)}
	p.AddSubNode(c)
	c.Init()
}

func (p *parent) HandleSubReq(m subReq, sender framework.Address) {
	p.HandleMessageLocally(subFwd{Req: m, Client: sender}, p.sub)
}

type subClient struct {
	framework.BaseNode
	framework.Monitor
	server framework.Address
	n      int
	result *subReply
}

func (c *subClient) Init() {}

func (c *subClient) SendCommand(cmd framework.Command) {
	c.Lock()
	defer c.Unlock()
	c.n = cmd.(subReq).N
	c.result = nil
	c.Send(subReq{N: c.n}, c.server)
	c.Set(subRetry{N: c.n}, 50*time.Millisecond)
}

func (c *subClient) HasResult() bool {
	c.Lock()
	defer c.Unlock()
	return c.result != nil
}

func (c *subClient) GetResult(ctx context.Context) (framework.Result, error) {
	c.Lock()
	defer c.Unlock()
	for c.result == nil {
		if err := c.Wait(ctx); err != nil {
			return nil, err
		}
	}
	return c.result.N, nil
}

func (c *subClient) HandleSubReply(m subReply, sender framework.Address) {
	if m.N == c.n && c.result == nil {
		c.result = &m
		c.NotifyAll()
	}
}

func (c *subClient) OnSubRetry(t subRetry) {
	if t.N == c.n && c.result == nil {
		c.Send(subReq{N: c.n}, c.server)
		c.Set(t, 50*time.Millisecond)
	}
}

var subServer framework.Address = framework.LocalAddress("server")

func subGenerator() *harness.NodeGenerator {
	return &harness.NodeGenerator{
		ServerSupplier: func(a framework.Address) framework.Node {
			return &parent{BaseNode: framework.NewBaseNode(a)}
		},
		ClientSupplier: func(a framework.Address) framework.Client {
			return &subClient{BaseNode: framework.NewBaseNode(a), server: subServer}
		},
		WorkloadSupplier: harness.FixedWorkload(harness.EmptyWorkload()),
	}
}

func subWorkload() harness.Workload {
	return harness.NewWorkloadBuilder().
		Commands(subReq{1}, subReq{2}, subReq{3}).
		Results(1, 2, 3).
		Build()
}

func TestSubNodesRun(t *testing.T) {
	tt := harness.NewTest(t, harness.TestOpts{
		Description: "Sub-nodes in run mode",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
	})
	tt.RunState = harness.NewRunState(subGenerator())
	tt.RunState.AddServer(subServer)
	tt.RunState.AddClientWorker(harness.Client(1), subWorkload())
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
	tt.AssertTrue(tt.RunState.ClientWorker(harness.Client(1)).Done(), "client not done")
}

func TestSubNodesSearch(t *testing.T) {
	tt := harness.NewTest(t, harness.TestOpts{
		Description: "Sub-nodes in search mode",
		Categories:  harness.SearchTest,
	})
	tt.InitSearchState = harness.NewSearchState(subGenerator())
	tt.InitSearchState.AddServer(subServer)
	tt.InitSearchState.AddClientWorker(harness.Client(1), subWorkload())

	// The goal is only reachable if replies sent by the sub-node (from a
	// timer it set) land in the state being explored.
	tt.SearchSettings.MaxTimeSecs(10).AddInvariant(harness.ResultsOK).AddGoal(harness.ClientsDone)
	tt.BFS(tt.InitSearchState)
	done := tt.GoalMatchingState()
	tt.AssertEqual(3, len(done.ClientWorker(harness.Client(1)).Results()))

	// Exploring further from a copied state must not disturb the original
	// (the search checks determinism and idempotence of every step).
	tt.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone).MaxDepth(12).MaxTimeSecs(5)
	tt.BFS(tt.InitSearchState)
}
