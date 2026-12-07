package shardkv

import (
	"fmt"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
	"github.com/Exgene/dslabs-go/framework/harness"
	"github.com/Exgene/dslabs-go/labs/kvstore"
	"github.com/Exgene/dslabs-go/labs/kvstore/kvstoretest"
)

// Lab 4, part 3: ShardStorePart2Test (transactions).

func (t *shardTest) simpleTransactional(numGroups int) {
	t.Helper()
	const numServersPerGroup, numShardMasters, numShards = 3, 3, 2
	t.setupStates(numGroups, numServersPerGroup, numShardMasters, numShards)

	t.StartSystem()
	for g := 1; g <= numGroups; g++ {
		t.joinGroup(g, numServersPerGroup)
	}
	if numGroups > 1 {
		t.assertConfigBalanced()
	}
	t.RunState.AddClientWorker(client(1), kvstoretest.TransactionalSimpleWorkload())
	t.WaitFor()
	t.StopSystem()

	t.RunSettings.AddInvariant(harness.ResultsOK)
}

func TestShardStorePart2_01SingleBasic(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Single group, simple transactional workload",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	tt.simpleTransactional(1)
}

func TestShardStorePart2_02MultiBasic(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Multi-group, simple transactional workload",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	tt.simpleTransactional(2)
}

func TestShardStorePart2_03NoProgress(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "No progress when groups can't communicate",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	const numServersPerGroup, numShardMasters, numShards = 3, 3, 2
	tt.setupStates(2, numServersPerGroup, numShardMasters, numShards)

	tt.StartSystem()
	tt.joinGroup(1, numServersPerGroup)
	tt.joinGroup(2, numServersPerGroup)
	tt.assertConfigBalanced()

	c := tt.RunState.AddClient(client(1))
	tt.SendCommandAndCheck(c, kvstoretest.MultiPut("key1-1", "foo1", "key1-2", "foo2"), kvstoretest.MultiPutOk())

	// Let the previous transaction result propagate
	tt.Sleep(time.Second)

	// Client can talk to both groups, but they can't talk to each other
	tt.RunSettings.PartitionGroups(serverList(1, numServersPerGroup), serverList(2, numServersPerGroup))
	for g := 1; g <= 2; g++ {
		for _, s := range serverList(g, numServersPerGroup) {
			tt.RunSettings.LinkActive(client(1), s, true)
			tt.RunSettings.LinkActive(s, client(1), true)
		}
	}

	// Send command to each group
	tt.SendCommandAndCheck(c, kvstoretest.MultiPut("key2-1", "foo1", "key3-1", "foo2"), kvstoretest.MultiPutOk())
	tt.SendCommandAndCheck(c, kvstoretest.MultiPut("key2-2", "foo1", "key3-2", "foo2"), kvstoretest.MultiPutOk())

	// Send command to both
	c.SendCommand(kvstoretest.MultiPut("key4-1", "foo1", "key4-2", "foo2"))
	tt.Sleep(5 * time.Second)

	// Make sure the last command didn't get executed
	tt.AssertTrue(!c.HasResult(), "transaction across partitioned groups completed")
}

func TestShardStorePart2_04PutGetIsolation(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Isolation between MultiPuts and MultiGets",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	const numGroups, numServersPerGroup, numShardMasters, numShards, numRounds = 2, 3, 3, 2, 100
	tt.setupStates(numGroups, numServersPerGroup, numShardMasters, numShards)

	tt.StartSystem()
	tt.joinGroup(1, numServersPerGroup)
	tt.joinGroup(2, numServersPerGroup)
	tt.assertConfigBalanced()

	tt.RunState.AddClientWorker(client(1), kvstoretest.Builder().
		CommandStrings("MULTIPUT:key%i#1:foo%i:key%i#2:foo%i").
		ResultStrings(kvstoretest.OK).
		NumTimes(numRounds).
		Build())
	tt.RunState.AddClientWorker(client(2), kvstoretest.Builder().
		CommandStrings("MULTIGET:key%i#1:key%i#2").
		NumTimes(numRounds).
		Build())

	tt.WaitFor()
	tt.StopSystem()

	tt.RunSettings.
		AddInvariant(harness.ResultsOK).
		AddInvariant(harness.ResultsHaveType(client(2), kvstore.MultiGetResult{})).
		AddInvariant(kvstoretest.MultiGetsMatch)
}

func (t *shardTest) repeatedPutsGets(moveShards bool) {
	t.Helper()
	const numGroups, numServersPerGroup, numShardMasters, numShards = 3, 3, 3, 10
	const testLength, nClients = 50 * time.Second, 5
	t.setupStates(numGroups, numServersPerGroup, numShardMasters, numShards)

	t.StartSystem()
	for g := 1; g <= numGroups; g++ {
		t.joinGroup(g, numServersPerGroup)
	}
	t.assertConfigBalanced()

	// Startup the clients
	for i := 1; i <= nClients; i++ {
		t.RunState.AddClientWorkerUnrecorded(client(i),
			kvstoretest.TransactionalDifferentKeysInfiniteWorkload(numShards))
	}

	stop := func() {}
	if moveShards {
		stop = t.Go(t.moveShards(numGroups, numShards))
	}

	t.Sleep(testLength)

	// Shut everything down
	stop()
	t.StopSystem()

	t.RunSettings.AddInvariant(harness.ResultsOK)
	t.AssertRunInvariantsHold()
	t.AssertMaxWaitTimeLessThan(4 * time.Second)
}

func TestShardStorePart2_05RepeatedPutsGets(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Repeated MultiPuts and MultiGets, different keys",
		Categories:  harness.RunTest,
		Timeout:     60 * time.Second,
		Points:      20,
	})
	tt.repeatedPutsGets(false)
}

func TestShardStorePart2_06RepeatedPutsGetsUnreliable(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Repeated MultiPuts and MultiGets, different keys",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     60 * time.Second,
		Points:      20,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.repeatedPutsGets(false)
}

func TestShardStorePart2_07ConstantMovement(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Repeated MultiPuts and MultiGets, different keys; constant movement",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     60 * time.Second,
		Points:      20,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.repeatedPutsGets(true)
}

func TestShardStorePart2_08SingleClientSingleGroupSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Single client, single group; MultiPut, MultiGet",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(1, 1, 1, 10)
	tt.InitSearchState.AddClientWorker(client(1), kvstoretest.TransactionalPutGetWorkload())
	tt.singleClientSingleGroupSearch()
}

func TestShardStorePart2_09SingleClientMultiGroupSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Single client, multi-group; MultiPut, MultiGet",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(2, 1, 1, 10)
	tt.InitSearchState.AddClientWorker(client(1), kvstoretest.TransactionalPutGetWorkload())
	tt.singleClientMultiGroupSearch()
}

func TestShardStorePart2_10MultiClientMultiGroupSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Multi-client, multi-group; MultiPut, Swap, MultiGet",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(2, 1, 1, 2)
	tt.InitSearchState.AddClientWorker(client(1), kvstoretest.Builder().
		Commands(kvstoretest.MultiPut("foo-1", "X", "foo-2", "Y"), kvstoretest.Swap("foo-1", "foo-2")).
		Results(kvstoretest.MultiPutOk(), kvstoretest.SwapOk()).
		Build())
	tt.InitSearchState.AddClientWorker(client(2), kvstoretest.Builder().
		Commands(kvstoretest.MultiGet("foo-1", "foo-2")).
		Results(kvstoretest.MultiGetResult("foo-1", "Y", "foo-2", "X")).
		Build())
	tt.multiClientMultiGroupSearch()
}

func (t *shardTest) part2RandomSearch(numServersPerGroup int) {
	t.Helper()
	t.setupStates(2, numServersPerGroup, 1, 2)

	t.InitSearchState.AddClientWorker(cca, harness.NewWorkloadBuilder().
		Commands(join(1, numServersPerGroup), join(2, numServersPerGroup), leave(1)).
		Results(ok(), ok(), ok()).
		Build())
	t.InitSearchState.AddClientWorker(client(1), kvstoretest.Builder().
		Commands(kvstoretest.MultiPut("foo-1", "X", "foo-2", "Y")).
		Results(kvstoretest.MultiPutOk()).
		Build())
	t.InitSearchState.AddClientWorker(client(2), kvstoretest.Builder().
		Commands(kvstoretest.MultiGet("foo-1", "foo-2")).
		Build())

	written := kvstoretest.MultiGetResult("foo-1", "X", "foo-2", "Y")
	notFound := kvstoretest.MultiGetResult("foo-1", kvstore.MultiGetKeyNotFound, "foo-2", kvstore.MultiGetKeyNotFound)

	t.SearchSettings.
		MaxDepth(1000).
		MaxTimeSecs(20).
		AddInvariant(harness.PredicateWithMessage("MultiGet returns correct results",
			func(s harness.State) (bool, string) {
				results := s.ClientWorker(client(2)).Results()
				if len(results) == 0 {
					return true, ""
				}
				if len(results) > 1 {
					return false, fmt.Sprintf("%v received multiple MultiGetResults", client(2))
				}
				r := results[0]
				if !deep.Equal(r, framework.Result(written)) && !deep.Equal(r, framework.Result(notFound)) {
					return false, fmt.Sprintf("%s matches neither of %s or %s",
						deep.String(r), deep.String(notFound), deep.String(written))
				}
				return true, ""
			})).
		AddInvariant(harness.ResultsOK).
		AddPrune(harness.ClientsDone)
	t.DFS(t.InitSearchState)
}

func TestShardStorePart2_11SingleServerRandomSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "One server per group random search",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.part2RandomSearch(1)
}

func TestShardStorePart2_12MultiServerRandomSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Multiple servers per group random search",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.part2RandomSearch(3)
}
