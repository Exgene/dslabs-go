package paxos

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
	"github.com/Exgene/dslabs-go/framework/harness"
	"github.com/Exgene/dslabs-go/labs/atmostonce"
	"github.com/Exgene/dslabs-go/labs/kvstore"
	. "github.com/Exgene/dslabs-go/labs/kvstore/kvstoretest"
)

// Lab 3: PaxosTest.

var (
	client = harness.Client
	server = harness.Server
)

func generator(servers []framework.Address, workload harness.Workload) *harness.NodeGenerator {
	if workload == nil {
		workload = EmptyWorkload()
	}
	return &harness.NodeGenerator{
		ServerSupplier: func(a framework.Address) framework.Node {
			return NewPaxosServer(a, slices.Clone(servers), kvstore.NewKVStore())
		},
		ClientSupplier: func(a framework.Address) framework.Client {
			return NewPaxosClient(a, slices.Clone(servers))
		},
		WorkloadSupplier: harness.FixedWorkload(workload),
	}
}

func servers(numServers int) []framework.Address {
	out := make([]framework.Address, numServers)
	for i := range out {
		out[i] = server(i + 1)
	}
	return out
}

type paxosTest struct {
	*harness.Test
	categories harness.Category
}

func newPaxosTest(t *testing.T, opts harness.TestOpts) *paxosTest {
	return &paxosTest{Test: harness.NewTest(t, opts), categories: opts.Categories}
}

func (t *paxosTest) setupStatesWithWorkload(numServers int, workload harness.Workload) {
	ss := servers(numServers)
	gen := generator(ss, workload)
	if t.categories&harness.RunTest != 0 {
		if t.RunState != nil {
			t.RunState.Stop()
		}
		t.RunState = harness.NewRunState(gen)
		for _, s := range ss {
			t.RunState.AddServer(s)
		}
	}
	if t.categories&harness.SearchTest != 0 {
		t.InitSearchState = harness.NewSearchState(gen)
		for _, s := range ss {
			t.InitSearchState.AddServer(s)
		}
	}
}

func (t *paxosTest) setupStates(numServers int) { t.setupStatesWithWorkload(numServers, nil) }

/* Predicates */

func paxosServer(s harness.State, a framework.Address) *PaxosServer {
	return s.Server(a).(*PaxosServer)
}

func paxosServers(s harness.State) []*PaxosServer {
	var out []*PaxosServer
	for _, n := range s.Servers() {
		out = append(out, n.(*PaxosServer))
	}
	return out
}

func hasStatus(a framework.Address, i int, st PaxosLogSlotStatus) *harness.StatePredicate {
	return harness.Predicate(fmt.Sprintf("%v has status %v in slot %d", a, st, i), func(s harness.State) bool {
		return paxosServer(s, a).Status(i) == st
	})
}

func hasCommand(a framework.Address, i int, c framework.Command) *harness.StatePredicate {
	return harness.Predicate(fmt.Sprintf("%v has command %s in slot %d", a, deep.String(c), i), func(s harness.State) bool {
		return deep.Equal(paxosServer(s, a).Command(i), c)
	})
}

// markersValid checks basic validity of the values returned by
// FirstNonCleared and LastNonEmpty. It is included in the log consistency
// invariants and shouldn't be used by itself.
var markersValid = harness.PredicateWithMessage("First non-cleared and last non-empty valid",
	func(st harness.State) (bool, string) {
		for _, p := range paxosServers(st) {
			a := p.Address()
			nc, ne := p.FirstNonCleared(), p.LastNonEmpty()
			if nc < 1 {
				return false, fmt.Sprintf("%v returned %d as first non-cleared slot", a, nc)
			}
			if ne < 0 {
				return false, fmt.Sprintf("%v returned %d as last non-empty slot", a, ne)
			}
			if p.Status(nc) == Cleared {
				return false, fmt.Sprintf("%v returned %d as first non-cleared slot, but slot has status cleared", a, nc)
			}
			if ne > 0 && p.Status(ne) == Empty {
				return false, fmt.Sprintf("%v returned %d as last non-empty slot, but slot has status empty", a, ne)
			}
			if nc > 1 && p.Status(nc-1) != Cleared {
				return false, fmt.Sprintf("%v returned %d as first non-cleared slot, but the previous slot isn't cleared", a, nc)
			}
			if p.Status(ne+1) != Empty {
				return false, fmt.Sprintf("%v returned %d as last non-empty slot, but the next slot isn't empty", a, ne)
			}
			if nc > ne+1 {
				return false, fmt.Sprintf("%v returned first non-cleared slot %d but last non-empty slot %d", a, nc, ne)
			}
		}
		return true, ""
	})

// slotValidIn checks whether a single slot in the log is consistent. Namely:
//
//  1. No two different commands are chosen.
//  2. If a command has been chosen, there is a majority of servers where the
//     command has been chosen or accepted or the slot has been cleared.
//  3. If the slot has been cleared, there is a majority of servers where the
//     slot is non-empty.
//
// It also checks that slots before the first non-cleared slot are cleared,
// slots after the last non-empty slot are empty, cleared and empty slots
// return a nil command, and that servers don't return AMOCommands.
func slotValidIn(st harness.State, i int) (bool, string) {
	var chosen framework.Command
	isChosen, isCleared := false, false
	for _, p := range paxosServers(st) {
		a := p.Address()
		nc, ne := p.FirstNonCleared(), p.LastNonEmpty()
		s, c := p.Status(i), p.Command(i)
		if i < nc && s != Cleared {
			return false, fmt.Sprintf("%v has status %v for slot %d but the firstNonCleared slot is %d", a, s, i, nc)
		}
		if i > ne && s != Empty {
			return false, fmt.Sprintf("%v has status %v for slot %d but the lastNonEmpty slot is %d", a, s, i, ne)
		}
		if (s == Empty || s == Cleared) && c != nil {
			return false, fmt.Sprintf("%v has status %v for slot %d but returned command %s", a, s, i, deep.String(c))
		}
		if _, ok := c.(atmostonce.AMOCommand); ok {
			return false, fmt.Sprintf("%v returned an AMOCommand for slot %d", a, i)
		}
		if s == Cleared {
			isCleared = true
		}
		if s == Chosen {
			if isChosen && !deep.Equal(chosen, c) {
				// There are two different commands chosen in the same slot
				return false, fmt.Sprintf("Two different commands (%s and %s) chosen for slot %d",
					deep.String(chosen), deep.String(c), i)
			}
			chosen = c
			isChosen = true
		}
	}

	if !isChosen && !isCleared {
		return true, ""
	}

	count := 0
	for _, p := range paxosServers(st) {
		s, c := p.Status(i), p.Command(i)
		if s != Empty && (s != Accepted || !isChosen || deep.Equal(chosen, c)) {
			count++
		}
	}
	if 2*count <= st.NumServers() {
		if isChosen {
			return false, fmt.Sprintf("%s chosen for slot %d without a majority accepting", deep.String(chosen), i)
		}
		return false, fmt.Sprintf("Slot %d cleared without a majority accepting", i)
	}
	return true, ""
}

func slotValid(i int) *harness.StatePredicate {
	return harness.PredicateWithMessage(fmt.Sprintf("Logs consistent for slot %d", i),
		func(st harness.State) (bool, string) { return slotValidIn(st, i) })
}

// logsConsistent checks that all non-empty, non-cleared log slots are valid.
var logsConsistent = harness.PredicateWithMessage("Active log slots consistent",
	func(st harness.State) (bool, string) {
		minNonCleared, maxNonEmpty := int(^uint(0)>>1), 0
		for _, p := range paxosServers(st) {
			minNonCleared = min(minNonCleared, p.FirstNonCleared())
			maxNonEmpty = max(maxNonEmpty, p.LastNonEmpty())
		}
		for i := minNonCleared; i <= maxNonEmpty; i++ {
			if ok, msg := slotValidIn(st, i); !ok {
				return false, msg
			}
		}
		return true, ""
	}).And(markersValid)

// logsConsistentAllSlots checks that all non-empty log slots are valid, and
// the validity of the markers.
var logsConsistentAllSlots = harness.PredicateWithMessage("Non-empty log slots consistent",
	func(st harness.State) (bool, string) {
		maxNonEmpty := 0
		for _, p := range paxosServers(st) {
			maxNonEmpty = max(maxNonEmpty, p.LastNonEmpty())
		}
		for i := 1; i <= maxNonEmpty; i++ {
			if ok, msg := slotValidIn(st, i); !ok {
				return false, msg
			}
		}
		return true, ""
	}).And(markersValid)

/* Tests */

func TestPaxos01ThrowsException(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Client returns an error when its context is canceled",
		Categories:  harness.RunTest,
		Timeout:     2 * time.Second,
		Points:      5,
	})
	tt.setupStates(3)
	c := tt.RunState.AddClient(client(1))
	c.SendCommand(Get("foo"))

	// Should never return a result since the RunState wasn't started.
	ctx, cancel := context.WithTimeout(tt.Ctx(), 500*time.Millisecond)
	defer cancel()
	if r, err := c.GetResult(ctx); err == nil {
		t.Fatalf("GetResult returned %v without an error; it must block until the context is done", r)
	}
}

func (t *paxosTest) basic() {
	t.Helper()
	t.setupStates(3)
	workload := SimpleWorkload()
	t.RunState.AddClientWorker(client(1), workload)

	for _, p := range paxosServers(t.RunState) {
		t.AssertEqual(1, p.FirstNonCleared())
		t.AssertEqual(0, p.LastNonEmpty())
	}

	t.RunSettings.AddInvariant(harness.ResultsOK)
	t.RunSettings.AddInvariant(logsConsistentAllSlots)
	// Also check the first 100 slots just to make sure
	for i := 1; i <= 100; i++ {
		t.RunSettings.AddInvariant(slotValid(i))
	}

	t.AssertRunInvariantsHold()
	t.RunSystem()
	t.AssertRunInvariantsHold()

	numLogsFull := 0
	clearedOrChosenSlots := map[int]bool{}
	for _, p := range paxosServers(t.RunState) {
		if p.LastNonEmpty() >= workload.Size() {
			numLogsFull++
		}
		for i := 1; i <= workload.Size(); i++ {
			if s := p.Status(i); s == Cleared || s == Chosen {
				clearedOrChosenSlots[i] = true
			}
		}
	}
	t.AssertTrue(2*numLogsFull > t.RunState.NumServers(), "only %d servers' logs are full", numLogsFull)
	for i := 1; i <= workload.Size(); i++ {
		t.AssertTrue(clearedOrChosenSlots[i], "slot %d is not chosen or cleared at any server", i)
	}
}

func TestPaxos02Basic(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Single client, simple operations",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	tt.basic()
}

func TestPaxos03NoPartition(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Progress with no partition",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	tt.setupStates(5)
	client1 := tt.RunState.AddClient(client(1))
	client2 := tt.RunState.AddClient(client(2))
	client3 := tt.RunState.AddClient(client(3))
	tt.StartSystem()
	tt.SendCommandAndCheck(client1, Put("foo", "bar"), PutOk())
	tt.SendCommandAndCheck(client2, Put("foo", "baz"), PutOk())
	tt.SendCommandAndCheck(client3, Get("foo"), GetResult("baz"))
}

func TestPaxos04ProgressInMajority(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Progress in majority",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	tt.setupStates(5)
	c := tt.RunState.AddClient(client(1))
	tt.RunSettings.Partition(server(1), server(2), server(3), client(1))
	tt.StartSystem()
	tt.SendCommandAndCheck(c, Put("foo", "bar"), PutOk())
}

func TestPaxos05NoProgressInMinority(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "No progress in minority",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      5,
	})
	tt.setupStates(5)
	c := tt.RunState.AddClient(client(1))
	tt.RunSettings.WaitForClients(false)
	tt.RunSettings.MaxTimeSecs(2)
	tt.RunSettings.Partition(server(1), server(2), client(1))
	c.SendCommand(Put("foo", "bar"))
	tt.RunSystem()
	tt.AssertTrue(!c.HasResult(), "client got a result in a minority partition")
}

func TestPaxos06ProgressAfterHeal(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Progress after partition healed",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      5,
	})
	tt.setupStates(5)
	client1 := tt.RunState.AddClient(client(1))
	client2 := tt.RunState.AddClient(client(2))
	tt.RunSettings.MaxTimeSecs(2)
	tt.RunSettings.Partition(server(1), server(2), client(1))
	client1.SendCommand(Put("foo", "bar"))
	tt.RunSystem()

	tt.RunSettings.MaxTimeSecs(-1)
	tt.RunSettings.ResetNetwork()
	tt.StartSystem()
	r, err := client1.GetResult(tt.Ctx())
	if err != nil {
		t.Fatalf("waiting for result: %v", err)
	}
	tt.AssertEqual(PutOk(), r)
	tt.SendCommandAndCheck(client2, Get("foo"), GetResult("bar"))
}

func TestPaxos07ServerSwitchesPartitions(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "One server switches partitions",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      10,
	})
	tt.setupStates(5)
	client1 := tt.RunState.AddClient(client(1))
	client2 := tt.RunState.AddClient(client(2))
	tt.RunSettings.Partition(server(1), server(2), server(3), client(1))
	tt.StartSystem()
	tt.SendCommandAndCheck(client1, Put("foo", "bar"), PutOk())
	tt.StopSystem()

	tt.RunSettings.ResetNetwork()
	tt.RunSettings.Partition(server(3), server(4), server(5), client(2))
	tt.StartSystem()
	tt.SendCommandAndCheck(client2, Get("foo"), GetResult("bar"))
}

func (t *paxosTest) synchronousClients() {
	t.Helper()
	const nIters, nClients = 20, 15
	t.setupStatesWithWorkload(3, Builder().CommandStrings().Build())
	for i := 0; i < nClients; i++ {
		t.RunState.AddClientWorker(client(i), nil)
	}
	t.StartSystem()
	for i := 0; i < nIters; i++ {
		t.RunState.AddCommandString("PUT:foo:%r8")
		t.WaitFor()
		t.RunState.AddCommandString("GET:foo")
		t.WaitFor()
	}
	t.StopSystem()

	t.RunSettings.AddInvariant(harness.AllResultsSame)
	t.RunSettings.AddInvariant(logsConsistentAllSlots)
}

func TestPaxos08SynchronousClients(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Multiple clients, synchronous put/get",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	tt.synchronousClients()
}

func (t *paxosTest) concurrentAppends() {
	t.Helper()
	t.setupStates(3)
	const nClients, nRounds = 25, 5
	for i := 1; i <= nClients; i++ {
		t.RunState.AddClientWorker(client(i), AppendSameKeyWorkload(nRounds))
	}
	t.RunSettings.AddInvariant(harness.ClientsDone)
	t.RunSettings.AddInvariant(AppendsLinearizableAll)
	t.RunSettings.AddInvariant(logsConsistentAllSlots)
	t.RunSystem()
}

func TestPaxos09ConcurrentAppends(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Multiple clients, concurrent appends",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	tt.concurrentAppends()
}

func TestPaxos10MessageCount(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Message count",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	const nRounds, nServers = 500, 5
	tt.setupStates(nServers)
	tt.RunState.AddClientWorker(client(1), AppendSameKeyWorkload(nRounds))
	tt.RunSystem()

	totalServerMessages := 0
	for _, s := range tt.RunState.ServerAddresses() {
		totalServerMessages += tt.RunState.Net().NumMessagesSentTo(s)
	}
	messagesPerAgreement := float64(totalServerMessages) / nRounds
	allowed := 15 * nServers
	if messagesPerAgreement > float64(allowed) {
		t.Fatalf("Too many messages sent, %d per command allowed, got %.2f", allowed, messagesPerAgreement)
	}
}

func TestPaxos11ClearsMemory(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Old commands garbage collected",
		Categories:  harness.RunTest,
		Timeout:     20 * time.Second,
		Points:      15,
	})
	const valueSize, items, iters = 1000000, 10, 2
	tt.setupStates(3)
	c := tt.RunState.AddClient(client(1))
	tt.RunSettings.Partition(server(2), server(3), client(1))

	// Test initial allocated space
	initialBytes := tt.NodesSize()
	fmt.Printf("Using %s at start.\n", harness.ReadableSize(initialBytes))
	// Must use less than 2MB at first
	tt.AssertTrue(initialBytes < 2<<20, "nodes use %s at start, must be under 2 MB", harness.ReadableSize(initialBytes))

	// Now, add a bunch of large items
	tt.StartSystem()
	for i := 0; i < iters; i++ {
		for key := 0; key < items; key++ {
			tt.SendCommandAndCheck(c, Put(key, harness.RandomASCII(valueSize)), PutOk())
		}
	}
	tt.StopSystem()

	afterPutBytes := tt.NodesSize()
	fmt.Printf("Using %s after puts.\n", harness.ReadableSize(afterPutBytes))
	// Must at least have random values in memory at nodes (~27 MB)
	tt.AssertTrue(afterPutBytes > valueSize*items*2, "nodes use only %s after puts", harness.ReadableSize(afterPutBytes))

	// Clear memory and let nodes talk to each other
	tt.RunSettings.ResetNetwork()
	tt.StartSystem()
	for i := 0; i < 2; i++ {
		for key := 0; key < items; key++ {
			tt.SendCommandAndCheck(c, Put(key, "foo"), PutOk())
		}
	}
	tt.Sleep(4 * time.Second)
	tt.StopSystem()

	finishBytes := tt.NodesSize()
	fmt.Printf("Using %s at end.\n", harness.ReadableSize(finishBytes))
	// Must be back under 2MB at end
	tt.AssertTrue(finishBytes < 2<<20, "nodes use %s at end, must be under 2 MB", harness.ReadableSize(finishBytes))
}

func TestPaxos12BasicUnreliable(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Single client, simple operations",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.basic()
}

func TestPaxos13SimplePutGetUnreliable(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Two sequential clients",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	tt.setupStates(3)
	client1 := tt.RunState.AddClient(client(1))
	client2 := tt.RunState.AddClient(client(2))
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.StartSystem()
	tt.SendCommandAndCheck(client1, Put("foo", "bar"), PutOk())
	tt.SendCommandAndCheck(client2, Get("foo"), GetResult("bar"))
}

func TestPaxos14SynchronousClientsUnreliable(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Multiple clients, synchronous put/get",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     30 * time.Second,
		Points:      15,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.synchronousClients()
}

func TestPaxos15ConcurrentAppendsUnreliable(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Multiple clients, concurrent appends",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     20 * time.Second,
		Points:      15,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.concurrentAppends()
}

func TestPaxos16SinglePartition(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Multiple clients, single partition and heal",
		Categories:  harness.RunTest,
		Timeout:     20 * time.Second,
		Points:      15,
	})
	const nClients, nServers = 5, 5
	tt.setupStates(nServers)
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.StartSystem()

	// Startup the clients
	for i := 1; i <= nClients; i++ {
		tt.RunState.AddClientWorkerUnrecorded(client(i), DifferentKeysInfiniteWorkload(0))
	}

	tt.Sleep(5 * time.Second)
	tt.AssertRunInvariantsHold()

	// Partition off some servers and the clients
	partition := []framework.Address{server(1), server(2), server(3)}
	for i := 1; i <= nClients; i++ {
		partition = append(partition, client(i))
	}
	tt.RunSettings.Partition(partition...)
	tt.Sleep(time.Second)
	tt.AssertRunInvariantsHold()

	// Heal the partition
	tt.RunSettings.Reconnect()
	tt.Sleep(5 * time.Second)

	// Shut the clients down
	tt.StopSystem()

	tt.RunSettings.AddInvariant(logsConsistent)
	tt.AssertRunInvariantsHold() // report invariant errors first
	tt.AssertMaxWaitTimeLessThan(3 * time.Second)
}

// repartition repeatedly partitions the servers, putting the clients with a
// random majority, until ctx is done. Each round is two partitions (held for
// the given durations) followed by a heal.
func (t *paxosTest) repartition(ctx context.Context, nClients int, holds [2]time.Duration, heal time.Duration) {
	var clients []framework.Address
	for i := 1; i <= nClients; i++ {
		clients = append(clients, client(i))
	}
	srvs := t.RunState.ServerAddresses()
	sleep := func(d time.Duration) bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(d):
			return true
		}
	}
	for {
		for i := 0; i < 2; i++ {
			newPartition := slices.Clone(clients)
			rand.Shuffle(len(srvs), func(a, b int) { srvs[a], srvs[b] = srvs[b], srvs[a] })
			// Grab a majority
			for j := 0; j*2 <= len(srvs); j++ {
				newPartition = append(newPartition, srvs[j])
			}
			t.RunSettings.Reconnect().Partition(newPartition...)
			if !sleep(holds[i]) {
				return
			}
		}
		t.RunSettings.Reconnect()
		if !sleep(heal) {
			return
		}
	}
}

func (t *paxosTest) constantRepartition() {
	t.Helper()
	const nClients, nServers, testLengthSecs = 5, 5, 30

	// Startup the clients with 10ms inter-request delay
	t.setupStates(nServers)
	for i := 1; i <= nClients; i++ {
		t.RunState.AddClientWorkerUnrecorded(client(i), DifferentKeysInfiniteWorkload(10*time.Millisecond))
	}

	// Re-partition -> 2s -> re-partition -> 2s -> heal -> 2s
	stop := t.Go(func(ctx context.Context) {
		t.repartition(ctx, nClients, [2]time.Duration{2 * time.Second, 2 * time.Second}, 2*time.Second)
	})

	// Let the clients run
	t.StartSystem()
	t.Sleep(testLengthSecs * time.Second)

	// Shut the clients down
	stop()
	t.StopSystem()

	t.RunSettings.AddInvariant(harness.ResultsOK)
	t.RunSettings.AddInvariant(logsConsistent)
	t.AssertRunInvariantsHold()

	// Make sure maximum wait is below 2s (should be much less)
	t.AssertMaxWaitTimeLessThan(2 * time.Second)
}

func TestPaxos17ConstantRepartition(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Constant repartitioning, check maximum wait time",
		Categories:  harness.RunTest,
		Timeout:     35 * time.Second,
		Points:      20,
	})
	tt.constantRepartition()
}

func TestPaxos18ConstantRepartitionUnreliable(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Constant repartitioning, check maximum wait time",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     35 * time.Second,
		Points:      30,
	})
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.constantRepartition()
}

func TestPaxos19RepartitionFullThroughput(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Constant repartitioning, full throughput",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     70 * time.Second,
		Points:      30,
	})
	const nClients, nServers, testLengthSecs, nRounds = 2, 5, 50, 10

	tt.RunSettings.NetworkDeliverRate(0.8)

	// Setup servers and clients
	tt.setupStates(nServers)
	for i := 1; i <= nClients; i++ {
		tt.RunState.AddClientWorkerUnrecorded(client(i), DifferentKeysInfiniteWorkload(0))
	}

	// Re-partition -> 5s -> re-partition -> 1s -> heal -> 5s
	stop := tt.Go(func(ctx context.Context) {
		tt.repartition(ctx, nClients, [2]time.Duration{5 * time.Second, time.Second}, 5*time.Second)
	})

	// Let the clients run
	tt.StartSystem()
	tt.Sleep(testLengthSecs * time.Second)

	// Shut the clients down
	stop()
	tt.StopSystem()

	// Make sure that all clients got the correct results
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSettings.AddInvariant(logsConsistent)
	tt.AssertRunInvariantsHold()

	// Kill the old clients and add a new batch
	for i := 1; i <= nClients; i++ {
		tt.RunState.RemoveNode(client(i))
		tt.RunState.AddClientWorker(client(i+nClients), AppendDifferentKeyWorkload(nRounds))
	}

	// Run the new batch of clients to make sure we're not in deadlock
	tt.RunSettings.Reconnect()
	tt.RunSystem()
}

func TestPaxos20BasicSearch(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Single client, simple operations",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(3)
	tt.InitSearchState.AddClientWorker(client(1), PutGetWorkload())

	// First, check that Paxos can execute a single command
	tt.SearchSettings.
		MaxTimeSecs(15).
		Partition(server(1), server(2), client(1)).
		AddInvariant(harness.ResultsOK).
		AddInvariant(logsConsistentAllSlots).
		AddGoal(harness.NoneDecided.Negate())
	tt.BFS(tt.InitSearchState)
	oneCommandExecuted := tt.GoalMatchingState()

	// From there, make sure the second command can be executed
	tt.SearchSettings.ResetNetwork().ClearGoals().AddGoal(harness.ClientsDone)
	tt.BFS(oneCommandExecuted)
	tt.AssertGoalFound()

	// Check that linearizability is preserved (with and without timers)
	tt.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone).MaxTimeSecs(30)
	tt.BFS(oneCommandExecuted)
	tt.SearchSettings.DeliverTimers(false)
	tt.BFS(oneCommandExecuted)
}

func TestPaxos21NoProgressInMinoritySearch(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Single client, no progress in minority",
		Categories:  harness.SearchTest,
		Points:      15,
	})
	tt.setupStates(5)
	tt.InitSearchState.AddClientWorker(client(1), PutWorkload())

	// Check that no commands can be decided without a majority
	tt.SearchSettings.
		MaxTimeSecs(30).
		AddInvariant(harness.NoneDecided).
		Partition(server(1), server(2), client(1))
	tt.BFS(tt.InitSearchState)

	tt.SearchSettings.DeliverTimers(false)
	tt.BFS(tt.InitSearchState)
}

func TestPaxos22TwoClientsSearch(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Two clients, sequential appends visible",
		Categories:  harness.SearchTest,
		Points:      30,
	})
	tt.setupStates(3)
	tt.InitSearchState.AddClientWorker(client(1),
		harness.WorkloadWithResults([]harness.Command{Append("foo", "X")}, []harness.Result{AppendResult("X")}))
	tt.InitSearchState.AddClientWorker(client(2),
		harness.WorkloadWithResults([]harness.Command{Append("foo", "Y")}, []harness.Result{AppendResult("XY")}))

	// Send first append to one partition
	tt.SearchSettings.
		MaxTimeSecs(30).
		AddInvariant(harness.ResultsOK).
		AddInvariant(logsConsistentAllSlots).
		AddGoal(harness.NoneDecided.Negate()).
		Partition(server(1), server(2), client(1))
	tt.BFS(tt.InitSearchState)
	firstAppendSent := tt.GoalMatchingState()

	// Check that second append can happen in both other partitions
	tt.SearchSettings.
		ClearGoals().
		AddGoal(harness.ClientsDone).
		ResetNetwork().
		Partition(server(1), server(3), client(2))
	tt.BFS(firstAppendSent)
	tt.AssertGoalFound()

	tt.SearchSettings.ResetNetwork().Partition(server(2), server(3), client(2))
	tt.BFS(firstAppendSent)
	tt.AssertGoalFound()

	// Check that linearizability is preserved in both other partitions
	tt.SearchSettings.
		ClearGoals().
		AddPrune(harness.ClientsDone).
		ResetNetwork().
		Partition(server(1), server(3), client(2))
	tt.BFS(firstAppendSent)

	tt.SearchSettings.ResetNetwork().Partition(server(2), server(3), client(2))
	tt.BFS(firstAppendSent)

	// Same checks but without timers (not necessarily useful)
	tt.SearchSettings.DeliverTimers(false).ResetNetwork().Partition(server(1), server(3), client(2))
	tt.BFS(firstAppendSent)

	tt.SearchSettings.ResetNetwork().Partition(server(2), server(3), client(2))
	tt.BFS(firstAppendSent)
}

func TestPaxos23QuorumCheckingSearch(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Two clients, five servers, multiple leader changes",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(5)
	c1 := Append("foo", "X")
	c2 := Append("foo", "Y")
	tt.InitSearchState.AddClientWorker(client(1), harness.WorkloadOf(c1))
	tt.InitSearchState.AddClientWorker(client(2), harness.WorkloadOf(c2))
	s := tt.SearchSettings

	s.MaxTimeSecs(30).AddInvariant(slotValid(1))

	// Nothing ever cleared, nothing in slot 2
	for _, a := range servers(5) {
		s.AddPrune(hasStatus(a, 2, Empty).Negate())
		s.AddPrune(hasStatus(a, 1, Cleared))
	}

	// First two servers don't accept anything for now
	s.AddPrune(hasStatus(server(1), 1, Empty).Negate()).
		AddPrune(hasStatus(server(2), 1, Empty).Negate())

	// Client 1 can talk to server 4; client 2 can talk to server 5
	s.NodeActive(client(1), false).
		LinkActive(client(1), server(4), true).
		NodeActive(client(2), false).
		LinkActive(client(2), server(5), true).
		AddPrune(hasCommand(server(4), 1, c2)).
		AddPrune(hasCommand(server(5), 1, c1))

	// Find a state where server 3 gets client 1's command via quorum
	// {server2, server3, server4}
	s.NodeActive(server(1), false).
		NodeActive(server(5), false).
		DeliverTimersTo(server(1), false).
		DeliverTimersTo(server(5), false).
		DeliverTimersTo(client(2), false).
		AddGoal(hasCommand(server(4), 1, c1))
	tt.BFS(tt.InitSearchState)
	c1AtServer4 := tt.GoalMatchingState()

	s.ClearGoals().AddGoal(hasCommand(server(3), 1, c1))
	tt.BFS(c1AtServer4)
	c1AtServer3 := tt.GoalMatchingState()

	// Now, find a state where server 3 has client 2's command via quorum
	// {server1, server2, server3, server5}
	s.NodeActive(server(4), false).
		NodeActive(server(3), false).
		NodeActive(server(1), true).
		NodeActive(server(5), true).
		ClearDeliverTimers().
		DeliverTimersTo(server(4), false).
		DeliverTimersTo(server(3), false).
		DeliverTimersTo(client(1), false).
		ClearGoals().
		AddGoal(hasCommand(server(5), 1, c2))
	tt.BFS(c1AtServer3)
	c2AtServer5 := tt.GoalMatchingState()

	s.NodeActive(server(3), true).
		DeliverTimersTo(server(3), true).
		ClearGoals().
		AddGoal(hasCommand(server(3), 1, c2))
	tt.BFS(c2AtServer5)
	c2AtServer3 := tt.GoalMatchingState()

	// Now, clear the prunes and find a state where server 1 has c1
	s.Clear().MaxTimeSecs(30).AddInvariant(slotValid(1))

	// Drop all pending messages to narrow search
	c2AtServer3.DropPendingMessages()

	for _, a := range servers(5) {
		s.AddPrune(hasStatus(a, 1, Cleared))
	}
	s.AddPrune(hasCommand(server(4), 1, c2)).
		AddPrune(hasCommand(server(2), 1, c2)).
		AddPrune(hasCommand(server(1), 1, c2)).
		NodeActive(server(5), false).
		NodeActive(server(3), false).
		NodeActive(client(2), false).
		LinkActive(server(1), server(2), false).
		LinkActive(server(2), server(1), false).
		DeliverTimersTo(server(5), false).
		DeliverTimersTo(server(3), false).
		DeliverTimersTo(client(2), false).
		AddGoal(hasCommand(server(1), 1, c1))
	tt.BFS(c2AtServer3)
	c1AtServer1 := tt.GoalMatchingState()

	// Make sure server 4 can get c1 chosen
	s.ClearGoals().AddGoal(hasStatus(server(4), 1, Chosen))
	tt.BFS(c1AtServer1)
	tt.AssertGoalFound()

	// Re-add ignored messages
	c1AtServer1.UndropMessagesFrom(server(3))
	s.LinkActive(server(3), server(4), true).ClearGoals()
	tt.BFS(c1AtServer1)
}

func TestPaxos24LogsWithHolesSearch(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Handling of logs with holes",
		Categories:  harness.SearchTest,
		Points:      0,
	})
	tt.setupStates(3)
	tt.InitSearchState.AddClientWorker(client(1), Builder().Commands(Append("foo", "x"), Append("foo", "z")).Build())
	tt.InitSearchState.AddClientWorker(client(2), Builder().Commands(Append("foo", "y"), Append("foo", "w")).Build())

	tt.SearchSettings.
		MaxTimeSecs(10).
		AddInvariant(AppendsLinearizableAll).
		AddInvariant(logsConsistentAllSlots).
		AddPrune(harness.ClientsDone)

	// Try to find a state where slot 2 is chosen but slot 1 is not
	for _, a := range servers(3) {
		tt.SearchSettings.AddGoal(hasStatus(a, 2, Chosen).And(hasStatus(a, 1, Accepted).Or(hasStatus(a, 1, Empty))))
	}
	tt.BFS(tt.InitSearchState)

	// Not all correct implementations will have such states
	if !tt.GoalFound() {
		return
	}

	logWithHole := tt.GoalMatchingState()
	logWithHole.DropPendingMessages()
	tt.SearchSettings.ClearGoals().MaxTimeSecs(20)
	tt.BFS(logWithHole)
}

func (t *paxosTest) randomSearch() {
	t.Helper()
	t.InitSearchState.AddClientWorker(client(1), Builder().Commands(Append("foo", "x")).Build())
	t.InitSearchState.AddClientWorker(client(2), Builder().Commands(Append("foo", "y")).Build())

	t.SearchSettings.
		MaxDepth(1000).
		MaxTimeSecs(20).
		AddInvariant(AppendsLinearizableAll).
		AddInvariant(logsConsistent).
		AddPrune(harness.ClientsDone)
	t.DFS(t.InitSearchState)
}

func TestPaxos25ThreeServerRandomSearch(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Three server random search",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(3)
	tt.randomSearch()
}

func TestPaxos26FiveServerRandomSearch(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Five server random search",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.setupStates(5)
	tt.randomSearch()
}

func TestPaxos27SingletonPaxos(t *testing.T) {
	tt := newPaxosTest(t, harness.TestOpts{
		Description: "Paxos runs in singleton group",
		Categories:  harness.RunTest | harness.SearchTest,
		Timeout:     40 * time.Second,
		Points:      0,
	})

	// First, do basic run-time tests to validate correctness
	tt.setupStates(1)
	const nClients, nRounds = 10, 30
	for i := 1; i <= nClients; i++ {
		tt.RunState.AddClientWorker(client(i), AppendSameKeyWorkload(nRounds))
	}
	tt.RunSettings.AddInvariant(harness.ClientsDone)
	tt.RunSettings.AddInvariant(AppendsLinearizableAll)
	tt.RunSettings.AddInvariant(logsConsistentAllSlots)
	tt.RunSystem()
	tt.AssertRunInvariantsHold()

	tt.setupStates(1)
	for i := 1; i <= nClients; i++ {
		tt.RunState.AddClientWorker(client(i), AppendSameKeyWorkload(nRounds))
	}
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.RunSystem()
	tt.AssertRunInvariantsHold()

	// Next, do a random search to further validate safety
	tt.setupStates(1)
	tt.InitSearchState.AddClientWorker(client(1), Builder().Commands(Append("foo", "x")).Build())
	tt.InitSearchState.AddClientWorker(client(2), Builder().Commands(Append("foo", "y")).Build())
	tt.SearchSettings.
		MaxDepth(1000).
		MaxTimeSecs(5).
		AddInvariant(AppendsLinearizableAll).
		AddInvariant(logsConsistent).
		AddPrune(harness.ClientsDone)
	tt.DFS(tt.InitSearchState)

	// Finally, do a BFS to check that progress happens in a single step
	fmt.Println("Checking that 3 commands can be processed in 6 steps")
	tt.setupStates(1)
	tt.InitSearchState.AddClientWorker(client(1), PutAppendGetWorkload())
	tt.SearchSettings.
		Clear().
		AddInvariant(harness.ResultsOK).
		AddGoal(harness.ClientsDone).
		MaxTimeSecs(10).
		MaxDepth(6).
		SingleThreaded(true)
	tt.BFS(tt.InitSearchState)
	clientDone := tt.GoalMatchingState()
	tt.AssertEqual(6, clientDone.Depth())

	tt.SearchSettings.MaxDepth(-1).ClearGoals().AddPrune(harness.ClientsDone)
	tt.BFS(tt.InitSearchState)
}
