package clientserver

import (
	"fmt"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework/harness"
	. "github.com/Exgene/dslabs-go/labs/kvstore/kvstoretest"
)

// Lab 1, part 3: ClientServerPart2Test.

func TestClientServerPart2_01UnreliableClient(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Single client basic operations",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     15 * time.Second,
		Points:      20,
	})
	tt.RunSettings.NetworkUnreliable(true)
	tt.RunState.AddClientWorker(harness.Client(1), SimpleWorkload())
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestClientServerPart2_02SingleClientAppendsUnreliable(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Single client sequential appends",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     15 * time.Second,
		Points:      20,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.RunState.AddClientWorker(harness.Client(1), AppendDifferentKeyWorkload(50))
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestClientServerPart2_03MultiClientDifferentKeyUnreliable(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Multi-client different key appends",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     30 * time.Second,
		Points:      20,
	})
	numRounds, numClients := 100, 10
	tt.RunSettings.NetworkDeliverRate(0.8)
	for i := 1; i <= numClients; i++ {
		tt.RunState.AddClientWorker(harness.Client(i), AppendDifferentKeyWorkload(numRounds))
	}
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestClientServerPart2_04MultiClientSameKeyUnreliable(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Multi-client same key appends",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     15 * time.Second,
		Points:      20,
	})
	numRounds, numClients := 5, 10
	tt.RunSettings.NetworkDeliverRate(0.8)
	for i := 1; i <= numClients; i++ {
		tt.RunState.AddClientWorker(harness.Client(i), AppendSameKeyWorkload(numRounds))
	}
	tt.RunSettings.AddInvariant(AppendsLinearizableAll)
	tt.RunSystem()
}

func TestClientServerPart2_05GarbageCollection(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Old commands garbage collected",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      20,
	})
	const valueSize, items, iters, numClients = 1000000, 5, 3, 5
	for c := 1; c <= numClients; c++ {
		tt.RunState.AddClient(harness.Client(c))
	}

	// Test initial allocated space
	initialBytes := tt.NodesSize()
	fmt.Printf("Using %s at start.\n", harness.ReadableSize(initialBytes))
	// Must use less than 2MB at first
	tt.AssertTrue(initialBytes < 2<<20, "nodes use %s at start, must be under 2 MB", harness.ReadableSize(initialBytes))

	// Now, add a bunch of large items
	tt.StartSystem()
	kv := map[string]string{}
	for i := 0; i < iters; i++ {
		for key := 0; key < items; key++ {
			for c := 1; c <= numClients; c++ {
				k := fmt.Sprintf("client%d-key%d", c, key)
				v := harness.RandomASCII(valueSize)
				nv := kv[k] + v
				tt.SendCommandAndCheck(tt.RunState.Client(harness.Client(c)), Append(k, v), AppendResult(nv))
				kv[k] = nv
			}
		}
	}
	tt.StopSystem()

	afterAppendBytes := tt.NodesSize()
	fmt.Printf("Using %s after appends.\n", harness.ReadableSize(afterAppendBytes))
	// Must at least have random values in memory at nodes (~34 MB)
	tt.AssertTrue(afterAppendBytes > valueSize*items*numClients,
		"nodes use only %s after appends", harness.ReadableSize(afterAppendBytes))

	// Clear memory
	tt.RunSettings.ResetNetwork()
	tt.StartSystem()
	for key := 0; key < items; key++ {
		for c := 1; c <= numClients; c++ {
			k := fmt.Sprintf("client%d-key%d", c, key)
			tt.SendCommandAndCheck(tt.RunState.Client(harness.Client(c)), Put(k, ""), PutOk())
		}
	}
	tt.StopSystem()

	finishBytes := tt.NodesSize()
	fmt.Printf("Using %s at end.\n", harness.ReadableSize(finishBytes))
	// Must be back under 2MB at end
	tt.AssertTrue(finishBytes < 2<<20, "nodes use %s at end, must be under 2 MB", harness.ReadableSize(finishBytes))
}

func TestClientServerPart2_06LongRunningWorkload(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Long-running workload",
		Categories:  harness.RunTest,
		Timeout:     40 * time.Second,
		Points:      20,
	})
	const numClients, testLengthSecs = 4, 30
	for i := 1; i <= numClients; i++ {
		tt.RunState.AddClientWorkerUnrecorded(harness.Client(i), DifferentKeysInfiniteWorkload(0))
	}

	// Let the clients run
	tt.RunSettings.MaxTimeSecs(testLengthSecs)
	tt.RunSystem()

	// Check if all the results were right
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.AssertRunInvariantsHold()

	// No client should wait more than 1 second (it should be much less)
	tt.AssertMaxWaitTimeLessThan(time.Second)
}

func TestClientServerPart2_07SingleClientSearch(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Single client; Put, Append, Get",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.InitSearchState.AddClientWorker(harness.Client(1), PutAppendGetWorkload())

	fmt.Println("Checking that an end state is reachable")
	tt.SearchSettings.AddInvariant(harness.ResultsOK).AddGoal(harness.ClientsDone).MaxTimeSecs(10)
	tt.BFS(tt.InitSearchState)
	tt.AssertGoalFound()

	fmt.Println("Checking that all reachable states are good")
	tt.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone)
	tt.BFS(tt.InitSearchState)
	tt.AssertSpaceExhausted()

	fmt.Println("Checking that there is no progress if client and server cannot communicate")
	tt.SearchSettings.AddInvariant(harness.NoneDecided).NetworkActive(false).MaxTimeSecs(5)
	tt.BFS(tt.InitSearchState)
	tt.AssertSpaceExhausted()
}

func TestClientServerPart2_08SingleClientAppendSearch(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Single client; Append, Append, Get",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.InitSearchState.AddClientWorker(harness.Client(1), AppendAppendGet())

	fmt.Println("Checking that an end state is reachable")
	tt.SearchSettings.AddInvariant(harness.ResultsOK).AddGoal(harness.ClientsDone).MaxTimeSecs(10)
	tt.BFS(tt.InitSearchState)
	tt.AssertGoalFound()

	fmt.Println("Checking that all reachable states are good")
	tt.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone)
	tt.BFS(tt.InitSearchState)
	tt.AssertSpaceExhausted()
}

func TestClientServerPart2_09MultiClientDifferentKeySearch(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Multi-client different keys",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	numClients, numRounds := 2, 3
	for i := 1; i <= numClients; i++ {
		tt.InitSearchState.AddClientWorker(harness.Client(i), AppendDifferentKeyWorkload(numRounds))
	}

	fmt.Println("Checking that an end state is reachable")
	tt.SearchSettings.AddInvariant(harness.ResultsOK).AddGoal(harness.ClientsDone).MaxTimeSecs(30)
	tt.BFS(tt.InitSearchState)
	tt.AssertGoalFound()

	fmt.Println("Checking that all reachable states are good")
	tt.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone)
	tt.BFS(tt.InitSearchState)
	tt.AssertSpaceExhausted()
}

func TestClientServerPart2_10MultiClientSameKeySearch(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Multi-client same key",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	numClients, numRounds := 2, 3
	// Now, let's have clients modify the same keys
	for i := 1; i <= numClients; i++ {
		tt.InitSearchState.AddClientWorker(harness.Client(i),
			Builder().CommandStrings("APPEND:foo:%i").NumTimes(numRounds).Build())
	}

	fmt.Println("Checking that an end state is reachable")
	tt.SearchSettings.AddInvariant(AppendsLinearizableAll).AddGoal(harness.ClientsDone).MaxTimeSecs(30)
	tt.BFS(tt.InitSearchState)
	tt.AssertGoalFound()

	fmt.Println("Checking that all reachable states are good")
	tt.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone)
	tt.BFS(tt.InitSearchState)
	tt.AssertSpaceExhausted()
}

func TestClientServerPart2_11RandomSearchInfiniteWorkloads(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Infinite workload searches",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.InitSearchState.AddClientWorker(harness.Client(1), DifferentKeysInfiniteWorkload(0))

	fmt.Println("Checking that all reachable states are good")
	tt.SearchSettings.MaxTimeSecs(15).AddInvariant(harness.ResultsOK)
	tt.BFS(tt.InitSearchState)

	tt.SearchSettings.MaxDepth(1000)
	tt.DFS(tt.InitSearchState)

	tt.InitSearchState.AddClientWorker(harness.Client(2), DifferentKeysInfiniteWorkload(0))
	tt.DFS(tt.InitSearchState)
}
