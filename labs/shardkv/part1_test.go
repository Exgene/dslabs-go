package shardkv

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/harness"
	"github.com/Exgene/dslabs-go/labs/kvstore/kvstoretest"
	"github.com/Exgene/dslabs-go/labs/shardmaster"
)

// Lab 4, part 2: ShardStorePart1Test.

func keysRange(numKeys int) []string {
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = keyForShard(i + 1)
	}
	return keys
}

func TestShardStorePart1_01Basic(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Single group, basic workload",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      10,
	})
	const numGroups, numServersPerGroup, numShardMasters, numShards = 1, 3, 3, 10
	tt.setupStates(numGroups, numServersPerGroup, numShardMasters, numShards)
	tt.RunState.AddClientWorker(client(1), kvstoretest.SimpleWorkload())

	tt.StartSystem()
	tt.joinGroup(1, numServersPerGroup)
	tt.WaitFor()
	tt.StopSystem()

	tt.RunSettings.AddInvariant(harness.ResultsOK)
}

func (t *shardTest) joinLeave() {
	t.Helper()
	const numServersPerGroup, numShardMasters, numShards = 3, 3, 10
	t.setupStates(3, numServersPerGroup, numShardMasters, numShards)

	t.StartSystem()
	t.joinGroup(1, numServersPerGroup)

	c := t.RunState.AddClient(client(1))
	keys := keysRange(100)
	kv := t.randomPuts(c, keys, 8)

	// Add groups and check that keys are still there
	t.joinGroup(2, numServersPerGroup)
	t.joinGroup(3, numServersPerGroup)
	t.Sleep(5 * time.Second)
	t.checkGets(c, keys, kv)

	// Replace keys
	kv = t.randomPuts(c, keys, 8)

	// Remove groups
	t.removeGroup(1)
	t.removeGroup(2)
	t.Sleep(5 * time.Second)

	// Check the keys
	t.checkGets(c, keys, kv)
}

func TestShardStorePart1_02JoinLeave(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Multi-group join/leave",
		Categories:  harness.RunTest,
		Timeout:     20 * time.Second,
		Points:      15,
	})
	tt.joinLeave()
}

// putAllShards starts the system with groups 1 and 2, joins group 1, and
// puts a random value to a key in each shard.
func (t *shardTest) putAllShards(numServersPerGroup, numShards, valueLen int) map[string]string {
	t.Helper()
	t.setupStates(2, numServersPerGroup, 3, numShards)
	t.StartSystem()
	t.joinGroup(1, numServersPerGroup)
	c := t.RunState.AddClient(client(1))
	return t.randomPuts(c, keysRange(numShards), valueLen)
}

func TestShardStorePart1_03ShardsMoveOnJoin(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Shards move when group joins",
		Categories:  harness.RunTest,
		Timeout:     25 * time.Second,
		Points:      15,
	})
	const numServersPerGroup, numShards = 3, 100
	kv := tt.putAllShards(numServersPerGroup, numShards, 8)

	// Add group and then kill group 1 servers
	tt.joinGroup(2, numServersPerGroup)
	tt.Sleep(5 * time.Second)
	for i := 1; i <= numServersPerGroup; i++ {
		tt.RunState.RemoveNode(server(1, i))
	}

	// Add a client for each shard
	i := 2
	for key := range kv {
		tt.RunState.AddClientWorker(client(i), kvstoretest.Builder().Commands(kvstoretest.Get(key)).Build())
		i++
	}

	tt.Sleep(10 * time.Second)
	tt.StopSystem()

	// Count number of keys gotten
	numFound := 0
	for _, rs := range tt.RunState.Results() {
		if len(rs) > 0 {
			numFound++
		}
	}
	tt.AssertTrue(numFound > numShards/3 && numFound < 2*numShards/3,
		"expected about half of the %d gets to complete, but %d did", numShards, numFound)
}

func TestShardStorePart1_04ShardsMoveOnMove(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Shards move when moved by ShardMaster",
		Categories:  harness.RunTest,
		Timeout:     25 * time.Second,
		Points:      15,
	})
	const numServersPerGroup, numShards = 3, 100
	kv := tt.putAllShards(numServersPerGroup, numShards, 32)

	// Add group, move 10 shards to it, kill group 1
	tt.joinGroup(2, numServersPerGroup)
	config1 := tt.getConfig()
	group1Shards := framework.SortedItems(config1.GroupInfo[1].Shards)
	tt.AssertTrue(len(group1Shards) >= 10, "group 1 has only %d shards", len(group1Shards))
	toMove := group1Shards[:10]
	for _, shard := range toMove {
		tt.SendCommandAndCheck(tt.configController, shardmaster.Move{GroupID: 2, ShardNum: shard}, ok())
	}

	config2 := tt.getConfig()
	group2Shards := config2.GroupInfo[2].Shards
	expected := config1.GroupInfo[2].Shards.Union(framework.NewSet(toMove...))
	tt.AssertEqual(expected, group2Shards)

	tt.Sleep(5 * time.Second)
	for i := 1; i <= numServersPerGroup; i++ {
		tt.RunState.RemoveNode(server(1, i))
	}

	// Add a client for each shard
	i := 2
	group1Clients := framework.NewSet[framework.Address]()
	group2Clients := framework.NewSet[framework.Address]()
	for key, value := range kv {
		tt.RunState.AddClientWorker(client(i), kvstoretest.Builder().
			Commands(kvstoretest.Get(key)).
			Results(kvstoretest.GetResult(value)).
			Build())
		if group2Shards.Contains(KeyToShard(key, numShards)) {
			group2Clients.Add(client(i))
		} else {
			group1Clients.Add(client(i))
		}
		i++
	}

	tt.Sleep(10 * time.Second)
	tt.StopSystem()

	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSettings.AddInvariant(harness.PredicateWithMessage("Only group 2 operations completed",
		func(s harness.State) (bool, string) {
			for a, rs := range s.Results() {
				if len(rs) == 0 && group2Clients.Contains(a) {
					return false, fmt.Sprintf("%v is a client of group 2 but could not complete operation", a)
				}
				if len(rs) > 0 && group1Clients.Contains(a) {
					return false, fmt.Sprintf("%v is a client of group 1 but could complete operation", a)
				}
			}
			return true, ""
		}))
}

func TestShardStorePart1_05ProgressWithMajorities(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Progress with majorities in each group",
		Categories:  harness.RunTest,
		Timeout:     20 * time.Second,
		Points:      15,
	})
	// Remove one server per group
	for g := 1; g <= 3; g++ {
		tt.RunSettings.ReceiverActive(server(g, 3), false)
		tt.RunSettings.SenderActive(server(g, 3), false)
	}
	tt.RunSettings.ReceiverActive(shardMaster(3), false)
	tt.RunSettings.SenderActive(shardMaster(3), false)

	// Re-run join/leave test
	tt.joinLeave()
}

func TestShardStorePart1_06RepeatedPartitioning(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Repeated partitioning of each group",
		Categories:  harness.RunTest,
		Timeout:     60 * time.Second,
		Points:      20,
	})
	const numGroups, numServersPerGroup, numShardMasters, numShards = 3, 3, 3, 10
	const testLength, nClients = 50 * time.Second, 5
	tt.setupStates(numGroups, numServersPerGroup, numShardMasters, numShards)

	tt.StartSystem()
	for g := 1; g <= numGroups; g++ {
		tt.joinGroup(g, numServersPerGroup)
	}

	// Startup the clients with 10ms inter-request delay
	for i := 1; i <= nClients; i++ {
		tt.RunState.AddClientWorkerUnrecorded(client(i),
			kvstoretest.DifferentKeysInfiniteWorkload(10*time.Millisecond))
	}

	// Re-partition -> 2s -> unpartition -> 2s
	stop := tt.Go(func(ctx context.Context) {
		for ctx.Err() == nil {
			tt.RunSettings.Reconnect()
			// For each group, turn a minority of servers off
			for g := 1; g <= numGroups; g++ {
				ss := serverList(g, numServersPerGroup)
				rand.Shuffle(len(ss), func(i, j int) { ss[i], ss[j] = ss[j], ss[i] })
				for j := 0; (j+1)*2 < numServersPerGroup; j++ {
					tt.RunSettings.NodeActive(ss[j], false)
				}
			}
			if sleepCtx(ctx, 2*time.Second) != nil {
				return
			}
			tt.RunSettings.Reconnect()
			if sleepCtx(ctx, 2*time.Second) != nil {
				return
			}
		}
	})

	// Let the clients run
	tt.Sleep(testLength)

	// Shut the clients down
	stop()
	tt.StopSystem()

	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.AssertRunInvariantsHold()

	// Make sure maximum wait is below 2s (should be much less)
	tt.AssertMaxWaitTimeLessThan(2 * time.Second)
}

func (t *shardTest) constantMovement() {
	t.Helper()
	const numGroups, numServersPerGroup, numShardMasters, numShards = 3, 3, 3, 10
	const testLength, nClients = 50 * time.Second, 5
	t.setupStates(numGroups, numServersPerGroup, numShardMasters, numShards)

	t.StartSystem()
	for g := 1; g <= numGroups; g++ {
		t.joinGroup(g, numServersPerGroup)
	}

	// Startup the clients
	for i := 1; i <= nClients; i++ {
		t.RunState.AddClientWorkerUnrecorded(client(i), kvstoretest.DifferentKeysInfiniteWorkload(0))
	}

	// Constantly move shards around
	stop := t.Go(t.moveShards(numGroups, numShards))

	// Let the clients run
	t.Sleep(testLength)

	// Shut the clients down
	stop()
	t.StopSystem()

	t.RunSettings.AddInvariant(harness.ResultsOK)
	t.AssertRunInvariantsHold()
	t.AssertMaxWaitTimeLessThan(4 * time.Second)
}

func TestShardStorePart1_07ConstantMovement(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Repeated shard movement",
		Categories:  harness.RunTest,
		Timeout:     60 * time.Second,
		Points:      20,
	})
	tt.constantMovement()
}

func TestShardStorePart1_08JoinLeaveUnreliable(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Multi-group join/leave",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     40 * time.Second,
		Points:      20,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.joinLeave()
}

func TestShardStorePart1_09ConstantMovementUnreliable(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Repeated shard movement",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     60 * time.Second,
		Points:      30,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.constantMovement()
}

func TestShardStorePart1_10SingleClientSingleGroupSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Single client, single group",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(1, 1, 1, 10)
	tt.InitSearchState.AddClientWorker(client(1), kvstoretest.PutGetWorkload())
	tt.singleClientSingleGroupSearch()
}

func TestShardStorePart1_11SingleClientMultiGroupSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Single client, multi-group",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(2, 1, 1, 10)
	tt.InitSearchState.AddClientWorker(client(1), kvstoretest.PutGetWorkload())
	tt.singleClientMultiGroupSearch()
}

func TestShardStorePart1_12MultiClientMultiGroupSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Multi-client, multi-group",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(2, 1, 1, 2)
	tt.InitSearchState.AddClientWorker(client(1), kvstoretest.Builder().
		Commands(kvstoretest.Append("foo-1", "X1"), kvstoretest.Append("foo-2", "X2")).
		Results(kvstoretest.AppendResult("X1"), kvstoretest.AppendResult("X2")).
		Build())
	tt.InitSearchState.AddClientWorker(client(2), kvstoretest.Builder().
		Commands(kvstoretest.Append("foo-1", "Y1"), kvstoretest.Append("foo-2", "Y2")).
		Results(kvstoretest.AppendResult("X1Y1"), kvstoretest.AppendResult("X2Y2")).
		Build())
	tt.multiClientMultiGroupSearch()
}

func (t *shardTest) part1RandomSearch(numServersPerGroup int) {
	t.Helper()
	t.setupStates(2, numServersPerGroup, 1, 2)

	t.InitSearchState.AddClientWorker(cca, harness.NewWorkloadBuilder().
		Commands(join(1, numServersPerGroup), join(2, numServersPerGroup), leave(1)).
		Results(ok(), ok(), ok()).
		Build())
	t.InitSearchState.AddClientWorker(client(1), kvstoretest.Builder().
		Commands(kvstoretest.Append("foo-1", "X"), kvstoretest.Append("foo-1", "Y")).Build())
	t.InitSearchState.AddClientWorker(client(2), kvstoretest.Builder().
		Commands(kvstoretest.Append("foo-1", "Z")).Build())
	t.InitSearchState.AddClientWorker(client(3), kvstoretest.Builder().
		Commands(kvstoretest.Append("foo-2", "X"), kvstoretest.Append("foo-2", "Y")).Build())
	t.InitSearchState.AddClientWorker(client(4), kvstoretest.Builder().
		Commands(kvstoretest.Append("foo-2", "Z")).Build())

	t.SearchSettings.
		MaxDepth(1000).
		MaxTimeSecs(20).
		AddInvariant(kvstoretest.AppendsLinearizable(client(1), client(2))).
		AddInvariant(kvstoretest.AppendsLinearizable(client(3), client(4))).
		AddInvariant(harness.ResultsOK).
		AddPrune(harness.ClientsDone)
	t.DFS(t.InitSearchState)
}

func TestShardStorePart1_13SingleServerRandomSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "One server per group random search",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.part1RandomSearch(1)
}

func TestShardStorePart1_14MultiServerRandomSearch(t *testing.T) {
	tt := newShardTest(t, harness.TestOpts{
		Description: "Multiple servers per group random search",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.part1RandomSearch(3)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
