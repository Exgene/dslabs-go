package shardmaster

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
	"github.com/Exgene/dslabs-go/framework/harness"
)

// Lab 4, part 1: ShardMasterTest.

const defaultNumShards = 10

type smTest struct {
	*harness.Test
	shardMaster   *ShardMaster
	maxConfigSeen int
	seen          map[int]ShardConfig
}

func newSMTest(t *testing.T, description string, points int) *smTest {
	return &smTest{
		Test: harness.NewTest(t, harness.TestOpts{
			Description: description,
			Timeout:     5 * time.Second,
			Points:      points,
		}),
		shardMaster:   NewShardMaster(defaultNumShards),
		maxConfigSeen: -1,
		seen:          map[int]ShardConfig{},
	}
}

func fullShardRange(numShards int) framework.Set[int] {
	s := framework.NewSet[int]()
	for i := 1; i <= numShards; i++ {
		s.Add(i)
	}
	return s
}

func group(i int) framework.Set[framework.Address] {
	s := framework.NewSet[framework.Address]()
	for j := 3*i - 2; j <= 3*i; j++ {
		s.Add(framework.LocalAddress(fmt.Sprintf("server%d", j)))
	}
	return s
}

func (t *smTest) execute(command framework.Command) framework.Result {
	return deep.CopyValue(t.shardMaster.Execute(command))
}

func (t *smTest) getConfig(configNum int, checkIsNext, checkFresh bool) ShardConfig {
	t.Helper()
	result := t.execute(Query{ConfigNum: configNum})

	// Check that doing the same thing twice returns the same result
	secondTry := t.execute(Query{ConfigNum: configNum})
	t.AssertEqual(result, secondTry)

	config, ok := result.(ShardConfig)
	t.AssertTrue(ok, "expected a ShardConfig, got %s", deep.String(result))

	if configNum >= InitialConfigNum {
		t.AssertTrue(configNum >= config.ConfigNum,
			"queried config %d but got config %d", configNum, config.ConfigNum)
	} else if checkFresh {
		t.AssertTrue(config.ConfigNum >= t.maxConfigSeen,
			"got config %d but already saw config %d", config.ConfigNum, t.maxConfigSeen)
	}

	if prev, ok := t.seen[config.ConfigNum]; ok {
		if checkIsNext {
			t.Fatalf("Got an old configuration.")
		}
		t.AssertEqual(prev, config)
	} else {
		if checkIsNext {
			t.AssertEqual(t.maxConfigSeen+1, config.ConfigNum)
		}
		t.seen[config.ConfigNum] = config
	}

	if config.ConfigNum > t.maxConfigSeen {
		t.maxConfigSeen = config.ConfigNum
	}
	return config
}

func (t *smTest) getLatest(checkIsNext bool) ShardConfig {
	t.Helper()
	return t.getConfig(-1, checkIsNext, true)
}

func sortedGroupIDs(config ShardConfig) []int {
	var ids []int
	for gid := range config.GroupInfo {
		ids = append(ids, gid)
	}
	slices.Sort(ids)
	return ids
}

func (t *smTest) checkConfigMoved(numMoved, numShards int, config ShardConfig, groupIDs ...int) {
	t.Helper()
	// Check that mapping is balanced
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
	t.AssertTrue(maxShards-minShards <= 1+2*numMoved,
		"config is unbalanced: groups have between %d and %d shards", minShards, maxShards)

	// Check that groups have the right addresses
	want := slices.Clone(groupIDs)
	slices.Sort(want)
	t.AssertEqual(want, sortedGroupIDs(config))
	for gid, gi := range config.GroupInfo {
		t.AssertEqual(group(gid), gi.Servers)
	}

	// Check mappings are distinct and union to the full shard range
	seen := framework.NewSet[int]()
	for _, gi := range config.GroupInfo {
		for s := range gi.Shards {
			t.AssertTrue(!seen.Contains(s), "shard %d is assigned to multiple groups", s)
			seen.Add(s)
		}
	}
	t.AssertEqual(fullShardRange(numShards), seen)
}

func (t *smTest) checkConfig(config ShardConfig, groupIDs ...int) {
	t.Helper()
	t.checkConfigMoved(0, defaultNumShards, config, groupIDs...)
}

func (t *smTest) checkShardMovementN(previous, current ShardConfig, numShards int) {
	t.Helper()
	t.AssertEqual(previous.ConfigNum+1, current.ConfigNum)

	numMoved := 0
	for gid, gi := range previous.GroupInfo {
		p := gi.Shards.Clone()
		if cur, ok := current.GroupInfo[gid]; ok {
			for s := range cur.Shards {
				p.Remove(s)
			}
		}
		numMoved += p.Len()
	}

	previousNumGroups, currentNumGroups := len(previous.GroupInfo), len(current.GroupInfo)

	// Can never move more than one group at a time
	t.AssertTrue(abs(previousNumGroups-currentNumGroups) <= 1, "more than one group changed")

	switch {
	case previousNumGroups < currentNumGroups:
		newGroup := -1
		for gid := range current.GroupInfo {
			if _, ok := previous.GroupInfo[gid]; !ok {
				newGroup = gid
			}
		}
		t.AssertTrue(newGroup >= 0, "no new group found")
		t.AssertEqual(current.GroupInfo[newGroup].Shards.Len(), numMoved)
		t.AssertEqual(numShards/len(current.GroupInfo), numMoved)
	case currentNumGroups < previousNumGroups:
		removedGroup := -1
		for gid := range previous.GroupInfo {
			if _, ok := current.GroupInfo[gid]; !ok {
				removedGroup = gid
			}
		}
		t.AssertTrue(removedGroup >= 0, "no removed group found")
		t.AssertEqual(previous.GroupInfo[removedGroup].Shards.Len(), numMoved)
	default:
		// Must have been a move operation
		t.AssertEqual(1, numMoved)
	}
}

func (t *smTest) checkShardMovement(previous, current ShardConfig) {
	t.Helper()
	t.checkShardMovementN(previous, current, defaultNumShards)
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

func anyShard(t *smTest, config ShardConfig, gid int) int {
	t.Helper()
	gi, ok := config.GroupInfo[gid]
	t.AssertTrue(ok && gi.Shards.Len() > 0, "Group %d has no shards mapped to it", gid)
	return framework.SortedItems(gi.Shards)[0]
}

func TestShardMaster01CommandsReturnOk(t *testing.T) {
	tt := newSMTest(t, "Commands return OK", 5)
	tt.AssertEqual(Ok{}, tt.execute(Join{1, group(1)}))
	tt.AssertEqual(Ok{}, tt.execute(Join{2, group(2)}))

	config := tt.getLatest(false)
	shardToMove := anyShard(tt, config, 1)
	tt.AssertEqual(Ok{}, tt.execute(Move{2, shardToMove}))
	tt.AssertEqual(Ok{}, tt.execute(Leave{2}))
}

func TestShardMaster02InitialQueryReturnsNoConfig(t *testing.T) {
	tt := newSMTest(t, "Initial query returns NO_CONFIG", 5)
	tt.AssertEqual(Error{}, tt.execute(Query{-1}))
}

func TestShardMaster03CommandsReturnError(t *testing.T) {
	tt := newSMTest(t, "Bad commands return ERROR", 5)
	tt.execute(Join{1, group(1)})
	tt.AssertEqual(Error{}, tt.execute(Join{1, group(1)}))
	tt.AssertEqual(Error{}, tt.execute(Leave{2}))

	tt.execute(Join{2, group(2)})
	config := tt.getLatest(false)
	shardToMove := anyShard(tt, config, 1)

	tt.AssertEqual(Error{}, tt.execute(Move{1, shardToMove}))
	tt.AssertEqual(Error{}, tt.execute(Move{3, shardToMove}))
	tt.AssertEqual(Error{}, tt.execute(Move{2, 0}))
	tt.AssertEqual(Error{}, tt.execute(Move{2, defaultNumShards + 1}))
}

func TestShardMaster04InitialConfigCorrect(t *testing.T) {
	tt := newSMTest(t, "Initial config correct", 5)
	tt.execute(Join{1, group(1)})
	expected := map[int]GroupInfo{1: {Servers: group(1), Shards: fullShardRange(defaultNumShards)}}
	received := tt.getLatest(true)
	tt.AssertEqual(ShardConfig{ConfigNum: InitialConfigNum, GroupInfo: expected}, received)
}

func (t *smTest) basicJoinLeave() {
	t.Helper()
	t.execute(Join{1, group(1)})
	previous := t.getLatest(true)
	t.checkConfig(previous, 1)

	t.execute(Join{2, group(2)})
	next := t.getLatest(true)
	t.checkConfig(next, 1, 2)
	t.checkShardMovement(previous, next)
	previous = next

	t.execute(Join{3, group(3)})
	next = t.getLatest(true)
	t.checkConfig(next, 1, 2, 3)
	t.checkShardMovement(previous, next)
	previous = next

	t.execute(Leave{3})
	next = t.getLatest(true)
	t.checkConfig(next, 1, 2)
	t.checkShardMovement(previous, next)
	previous = next

	t.execute(Leave{2})
	next = t.getLatest(true)
	t.checkConfig(next, 1)
	t.checkShardMovement(previous, next)
}

func TestShardMaster05BasicJoinLeave(t *testing.T) {
	tt := newSMTest(t, "Basic join/leave", 5)
	tt.basicJoinLeave()
}

func TestShardMaster06HistoricalQueries(t *testing.T) {
	tt := newSMTest(t, "Historical queries", 5)
	tt.basicJoinLeave()
	for i := 0; i < 5; i++ {
		tt.getConfig(InitialConfigNum+i, false, true)
	}
}

func TestShardMaster07MoveShards(t *testing.T) {
	tt := newSMTest(t, "Move command", 5)
	tt.execute(Join{1, group(1)})
	tt.execute(Join{2, group(2)})

	config := tt.getLatest(false)
	groupOneShards := config.GroupInfo[1].Shards.Clone()
	tt.AssertEqual(5, groupOneShards.Len())

	remaining := groupOneShards.Clone()
	for _, shard := range framework.SortedItems(groupOneShards) {
		tt.execute(Move{2, shard})
		remaining.Remove(shard)
		config = tt.getLatest(true)
		tt.checkConfigMoved(groupOneShards.Len()-remaining.Len(), defaultNumShards, config, 1, 2)
		tt.AssertEqual(remaining, config.GroupInfo[1].Shards)
	}

	tt.execute(Join{3, group(3)})
	next := tt.getLatest(true)
	tt.checkConfig(next, 1, 2, 3)
}

func TestShardMaster08Determinism(t *testing.T) {
	tt := newSMTest(t, "Application deterministic", 10)
	for i := 0; i < 10; i++ {
		tt.shardMaster = NewShardMaster(100)
		tt.execute(Join{1, group(1)})
		config := tt.getConfig(-1, false, false)
		tt.checkConfigMoved(0, 100, config, 1)

		tt.execute(Join{2, group(2)})
		config = tt.getConfig(-1, false, false)
		tt.checkConfigMoved(0, 100, config, 1, 2)

		tt.execute(Join{3, group(3)})
		config = tt.getConfig(-1, false, false)
		tt.checkConfigMoved(0, 100, config, 1, 2, 3)

		tt.execute(Leave{3})
		config = tt.getConfig(-1, false, false)
		tt.checkConfigMoved(0, 100, config, 1, 2)

		groupOneShards := framework.SortedItems(config.GroupInfo[1].Shards)
		tt.AssertEqual(50, len(groupOneShards))
		for j := 0; j < 10; j++ {
			tt.execute(Move{2, groupOneShards[j]})
			config = tt.getConfig(-1, false, false)
			tt.checkConfigMoved(j+1, 100, config, 1, 2)
		}

		tt.execute(Join{3, group(3)})
		tt.getConfig(-1, false, false)
	}
}
