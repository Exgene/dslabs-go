package pingpong

import (
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/harness"
)

var sa framework.Address = framework.LocalAddress("pingserver")

func pingParser(command, result string, _ bool) (harness.Command, harness.Result, error) {
	return Ping{Value: command}, Pong{Value: result}, nil
}

func repeatedPings(numPings int) harness.Workload {
	return harness.NewWorkloadBuilder().
		Parser(pingParser).
		CommandStrings("ping-%i").
		ResultStrings("ping-%i").
		NumTimes(numPings).
		Build()
}

func generator() *harness.NodeGenerator {
	return &harness.NodeGenerator{
		ServerSupplier: func(a framework.Address) framework.Node {
			if a != sa {
				panic("unexpected server address")
			}
			return NewPingServer(sa)
		},
		ClientSupplier:   func(a framework.Address) framework.Client { return NewPingClient(a, sa) },
		WorkloadSupplier: harness.FixedWorkload(harness.EmptyWorkload()),
	}
}

func newTest(t *testing.T, opts harness.TestOpts) *harness.Test {
	tt := harness.NewTest(t, opts)
	if opts.Categories&harness.RunTest != 0 {
		tt.RunState = harness.NewRunState(generator())
		tt.RunState.AddServer(sa)
	}
	if opts.Categories&harness.SearchTest != 0 {
		tt.InitSearchState = harness.NewSearchState(generator())
		tt.InitSearchState.AddServer(sa)
	}
	return tt
}

func TestPing01BasicPing(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Single client ping test",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
	})
	workload := harness.WorkloadWithResults(
		[]harness.Command{Ping{"Hello, World!"}},
		[]harness.Result{Pong{"Hello, World!"}})
	tt.RunState.AddClientWorker(harness.Client(1), workload)
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestPing02MultipleClientsPing(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Multiple clients can ping simultaneously",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
	})
	workload := harness.NewWorkloadBuilder().
		Parser(pingParser).
		CommandStrings("hello from %a").
		ResultStrings("hello from %a").
		Build()
	for i := 1; i <= 10; i++ {
		tt.RunState.AddClientWorker(harness.Client(i), workload)
	}
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestPing03MessagesDropped(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Client can still ping if some messages are dropped",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     5 * time.Second,
	})
	tt.RunState.AddClientWorker(harness.Client(1), repeatedPings(100))
	tt.RunSettings.NetworkUnreliable(true)
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestPing04PingSearch(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Single client repeatedly pings",
		Categories:  harness.SearchTest,
	})
	tt.InitSearchState.AddClientWorker(harness.Client(1), repeatedPings(10))

	t.Log("Checking that the client can finish all pings")
	tt.SearchSettings.AddInvariant(harness.ResultsOK).AddGoal(harness.ClientsDone).MaxTimeSecs(10)
	tt.BFS(tt.InitSearchState)
	tt.AssertGoalFound()

	t.Log("Checking that all of the returned pongs match pings")
	tt.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone)
	tt.BFS(tt.InitSearchState)
	tt.AssertSpaceExhausted()
}
