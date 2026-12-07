package shardkv

import (
	"context"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/harness"
	"github.com/Exgene/dslabs-go/labs/kvstore/kvstoretest"
	"github.com/Exgene/dslabs-go/labs/paxos"
	"github.com/Exgene/dslabs-go/labs/shardmaster"
)

// Port of ShardStoreBaseTest.

// cca is the address of the configuration controller, a Paxos client of the
// ShardMaster group.
var cca framework.Address = framework.LocalAddress("configController")

var client = harness.Client

func shardMaster(i int) framework.Address {
	return framework.LocalAddress(fmt.Sprintf("shardmaster%d", i))
}

func server(groupNum, i int) framework.Address {
	return framework.LocalAddress(fmt.Sprintf("server%d-%d", groupNum, i))
}

func serverList(groupNum, numServers int) []framework.Address {
	out := make([]framework.Address, numServers)
	for i := range out {
		out[i] = server(groupNum, i+1)
	}
	return out
}

func servers(groupNum, numServers int) framework.Set[framework.Address] {
	return framework.NewSet(serverList(groupNum, numServers)...)
}

var serverPattern = regexp.MustCompile(`server(\d+)-(\d+)`)

func generator(numServersPerGroup, numShardMasters, numShards int) *harness.NodeGenerator {
	shardMasters := make([]framework.Address, numShardMasters)
	for i := range shardMasters {
		shardMasters[i] = shardMaster(i + 1)
	}
	return &harness.NodeGenerator{
		ServerSupplier: func(a framework.Address) framework.Node {
			if slices.Contains(shardMasters, a) {
				return paxos.NewPaxosServer(a, slices.Clone(shardMasters), shardmaster.NewShardMaster(numShards))
			}
			m := serverPattern.FindStringSubmatch(fmt.Sprint(a))
			if m == nil {
				panic(fmt.Sprintf("can't create server for address %v", a))
			}
			groupID, _ := strconv.Atoi(m[1])
			return NewShardStoreServer(a, slices.Clone(shardMasters), numShards,
				serverList(groupID, numServersPerGroup), groupID)
		},
		ClientSupplier: func(a framework.Address) framework.Client {
			if a == cca {
				return paxos.NewPaxosClient(a, slices.Clone(shardMasters))
			}
			return NewShardStoreClient(a, slices.Clone(shardMasters), numShards)
		},
		WorkloadSupplier: harness.FixedWorkload(kvstoretest.EmptyWorkload()),
	}
}

type addServerer interface{ AddServer(framework.Address) }

func addServers(state addServerer, numGroups, numServersPerGroup, numShardMasters int) {
	for i := 1; i <= numShardMasters; i++ {
		state.AddServer(shardMaster(i))
	}
	for g := 1; g <= numGroups; g++ {
		for i := 1; i <= numServersPerGroup; i++ {
			state.AddServer(server(g, i))
		}
	}
}

type shardTest struct {
	*harness.Test
	categories       harness.Category
	configController framework.Client
}

func newShardTest(t *testing.T, opts harness.TestOpts) *shardTest {
	return &shardTest{Test: harness.NewTest(t, opts), categories: opts.Categories}
}

func (t *shardTest) setupStates(numGroups, numServersPerGroup, numShardMasters, numShards int) {
	gen := generator(numServersPerGroup, numShardMasters, numShards)
	if t.categories&harness.RunTest != 0 {
		if t.RunState != nil {
			t.RunState.Stop()
		}
		t.RunState = harness.NewRunState(gen)
		addServers(t.RunState, numGroups, numServersPerGroup, numShardMasters)
		t.configController = t.RunState.AddClient(cca)
	}
	if t.categories&harness.SearchTest != 0 {
		t.InitSearchState = harness.NewSearchState(gen)
		addServers(t.InitSearchState, numGroups, numServersPerGroup, numShardMasters)
	}
}

/* Run test utils */

func (t *shardTest) joinGroup(groupNum, numServersPerGroup int) {
	t.Helper()
	t.SendCommandAndCheck(t.configController,
		shardmaster.Join{GroupID: groupNum, Servers: servers(groupNum, numServersPerGroup)}, shardmaster.Ok{})
}

func (t *shardTest) removeGroup(groupNum int) {
	t.Helper()
	t.SendCommandAndCheck(t.configController, shardmaster.Leave{GroupID: groupNum}, shardmaster.Ok{})
}

func (t *shardTest) getConfigNum(configNum int) shardmaster.ShardConfig {
	t.Helper()
	t.configController.SendCommand(shardmaster.Query{ConfigNum: configNum})
	result, err := t.configController.GetResult(t.Ctx())
	if err != nil {
		t.Fatalf("waiting for ShardMaster query result: %v", err)
	}
	config, ok := result.(shardmaster.ShardConfig)
	t.AssertTrue(ok, "expected a ShardConfig, got %v", result)
	return config
}

func (t *shardTest) getConfig() shardmaster.ShardConfig {
	t.Helper()
	return t.getConfigNum(-1)
}

func (t *shardTest) assertConfigBalanced() {
	t.Helper()
	config := t.getConfig()
	t.AssertTrue(len(config.GroupInfo) > 0, "config has no groups")
	maxShards, minShards := -1, -1
	for _, gi := range config.GroupInfo {
		n := gi.Shards.Len()
		if maxShards < 0 || n > maxShards {
			maxShards = n
		}
		if minShards < 0 || n < minShards {
			minShards = n
		}
	}
	t.AssertTrue(maxShards-minShards <= 1,
		"config is unbalanced: groups have between %d and %d shards", minShards, maxShards)
}

// moveShards returns a function that moves a random shard to a random group
// every 4 seconds until ctx is done.
func (t *shardTest) moveShards(numGroups, numShards int) func(ctx context.Context) {
	return func(ctx context.Context) {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(4 * time.Second):
			}
			t.configController.SendCommand(shardmaster.Move{
				GroupID:  rand.IntN(numGroups) + 1,
				ShardNum: rand.IntN(numShards) + 1,
			})
			if _, err := t.configController.GetResult(ctx); err != nil {
				return
			}
		}
	}
}

/* Other utils */

func keyForShard(shardNum int) string { return fmt.Sprintf("key-%d", shardNum) }

func ok() shardmaster.Ok { return shardmaster.Ok{} }

func join(groupNum, numServers int) shardmaster.Join {
	return shardmaster.Join{GroupID: groupNum, Servers: servers(groupNum, numServers)}
}

func leave(groupNum int) shardmaster.Leave { return shardmaster.Leave{GroupID: groupNum} }

/* Common search tests */

// singleClientSingleGroupSearch runs a single-client, single-group search.
// The client should be client(1). setupStates(1, 1, 1, N) must be called
// first.
func (t *shardTest) singleClientSingleGroupSearch() {
	t.Helper()
	t.InitSearchState.AddClientWorker(cca,
		harness.NewWorkloadBuilder().Commands(join(1, 1)).Results(ok()).Build())

	// First, just get the Join finished
	t.SearchSettings.
		MaxTimeSecs(15).
		Partition(cca, shardMaster(1)).
		AddInvariant(harness.ResultsOK).
		AddGoal(harness.ClientDone(cca))
	t.BFS(t.InitSearchState)
	joinFinished := t.GoalMatchingState()

	// From there, make sure the client can finish all operations
	t.SearchSettings.ResetNetwork().ClearGoals().AddGoal(harness.ClientsDone)
	t.BFS(joinFinished)
	t.AssertGoalFound()

	// Now, check from the end of the Join
	t.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone).MaxTimeSecs(30)
	t.BFS(joinFinished)

	// Search from the beginning with no timers (potentially not useful)
	t.SearchSettings.DeliverTimers(false)
	t.BFS(t.InitSearchState)
}

// singleClientMultiGroupSearch runs a single-client, multi-group search.
// The client should be client(1). setupStates(2, 1, 1, N) must be called
// first.
func (t *shardTest) singleClientMultiGroupSearch() {
	t.Helper()
	// Group 1 joins -> group 2 joins -> group 1 leaves
	t.InitSearchState.AddClientWorker(cca,
		harness.NewWorkloadBuilder().
			Commands(join(1, 1), join(2, 1), leave(1)).
			Results(ok(), ok(), ok()).
			Build())

	// Find state where first Join is finished
	t.SearchSettings.
		MaxTimeSecs(15).
		Partition(cca, shardMaster(1)).
		AddInvariant(harness.ResultsOK).
		AddGoal(harness.ClientHasResults(cca, 1))
	t.BFS(t.InitSearchState)
	firstJoin := t.GoalMatchingState()

	// Then, find a state where the Put is finished
	t.SearchSettings.
		ResetNetwork().
		Partition(client(1), shardMaster(1), server(1, 1)).
		ClearGoals().
		AddGoal(harness.ClientHasResults(client(1), 1))
	t.BFS(firstJoin)
	putDone := t.GoalMatchingState()

	// From there, finish the second Join and the Leave
	t.SearchSettings.
		ResetNetwork().
		Partition(cca, shardMaster(1)).
		ClearGoals().
		AddGoal(harness.ClientDone(cca))
	t.BFS(putDone)
	ccaDone := t.GoalMatchingState()

	// Search for invariant violations from there
	t.SearchSettings.ClearGoals().ResetNetwork().AddPrune(harness.ClientsDone).MaxTimeSecs(30)
	t.BFS(ccaDone)

	// Search for invariant violations from first Join
	t.BFS(firstJoin)

	// Again without timers (potentially not useful)
	t.SearchSettings.DeliverTimers(false).MaxTimeSecs(15)
	t.BFS(firstJoin)
}

// multiClientMultiGroupSearch runs a multi-client, multi-group search. The
// clients should be client(1) and client(2). It forces client(1)'s commands
// to be executed before client(2)'s. setupStates(2, 1, 1, N) must be called
// first.
func (t *shardTest) multiClientMultiGroupSearch() {
	t.Helper()
	// Both groups join
	t.InitSearchState.AddClientWorker(cca,
		harness.NewWorkloadBuilder().Commands(join(1, 1), join(2, 1)).Build())

	// Find state where first join is finished
	t.SearchSettings.
		MaxTimeSecs(15).
		Partition(cca, shardMaster(1)).
		AddInvariant(harness.ResultsOK).
		AddGoal(harness.ClientHasResults(cca, 1))
	t.BFS(t.InitSearchState)
	firstJoin := t.GoalMatchingState()

	// Find state where client1 is done
	t.SearchSettings.
		ResetNetwork().
		Partition(client(1), shardMaster(1), server(1, 1)).
		MaxTimeSecs(30).
		ClearGoals().
		AddGoal(harness.ClientDone(client(1)))
	t.BFS(firstJoin)
	client1Done := t.GoalMatchingState()

	// Make sure we can find a state where client2 has finished
	t.SearchSettings.
		ResetNetwork().
		Partition(client(2), shardMaster(1), server(1, 1)).
		ClearGoals().
		AddGoal(harness.ClientDone(client(2)))
	t.BFS(client1Done)

	// From here, finish the other join
	t.SearchSettings.
		ResetNetwork().
		MaxTimeSecs(15).
		Partition(cca, shardMaster(1)).
		ClearGoals().
		AddGoal(harness.ClientDone(cca))
	t.BFS(client1Done)
	secondJoin := t.GoalMatchingState()

	// Search for invariant violations from second join being done
	t.SearchSettings.ClearGoals().ResetNetwork().MaxTimeSecs(30).AddPrune(harness.ClientsDone)
	t.BFS(secondJoin)

	// Again without timers (potentially not useful)
	t.SearchSettings.DeliverTimers(false)
	t.BFS(secondJoin)
}

// randomPuts puts a random value to each key, checking the results, and
// returns the values.
func (t *shardTest) randomPuts(c framework.Client, keys []string, valueLen int) map[string]string {
	t.Helper()
	kv := map[string]string{}
	for _, key := range keys {
		value := harness.RandomAlphanumeric(valueLen)
		t.SendCommandAndCheck(c, kvstoretest.Put(key, value), kvstoretest.PutOk())
		kv[key] = value
	}
	return kv
}

func (t *shardTest) checkGets(c framework.Client, keys []string, kv map[string]string) {
	t.Helper()
	for _, key := range keys {
		t.SendCommandAndCheck(c, kvstoretest.Get(key), kvstoretest.GetResult(kv[key]))
	}
}
