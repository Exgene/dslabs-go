package primarybackup

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/harness"
	"github.com/Exgene/dslabs-go/labs/kvstore"
	. "github.com/Exgene/dslabs-go/labs/kvstore/kvstoretest"
)

// Lab 2, part 2: PrimaryBackupTest.

var client = harness.Client

func pbGenerator() *harness.NodeGenerator {
	return &harness.NodeGenerator{
		ServerSupplier: func(a framework.Address) framework.Node {
			if a == vsa {
				return NewViewServer(a)
			}
			return NewPBServer(a, vsa, kvstore.NewKVStore())
		},
		ClientSupplier:   func(a framework.Address) framework.Client { return NewPBClient(a, vsa) },
		WorkloadSupplier: harness.FixedWorkload(EmptyWorkload()),
	}
}

type pbTest struct {
	*harness.Test
}

func newPBTest(t *testing.T, opts harness.TestOpts) *pbTest {
	tt := harness.NewTest(t, opts)
	if opts.Categories&harness.RunTest != 0 {
		tt.RunState = harness.NewRunState(pbGenerator())
		tt.RunState.AddServer(vsa)
	}
	if opts.Categories&harness.SearchTest != 0 {
		tt.InitSearchState = harness.NewSearchState(pbGenerator())
		tt.InitSearchState.AddServer(vsa)
	}
	return &pbTest{tt}
}

/* Predicates */

func hasViewReplyNum(viewNum int) *harness.StatePredicate {
	return harness.ContainsMessageMatching(fmt.Sprintf("ViewReply with viewNum: %d", viewNum),
		func(m framework.Message) bool {
			r, ok := m.(ViewReply)
			return ok && r.View.ViewNum >= viewNum
		})
}

func hasViewReply(viewNum int, primary, backup framework.Address) *harness.StatePredicate {
	v := View{ViewNum: viewNum, Primary: primary, Backup: backup}
	return harness.ContainsMessageMatching(fmt.Sprintf("ViewReply with %+v", v),
		func(m framework.Message) bool {
			r, ok := m.(ViewReply)
			return ok && r.View == v
		})
}

/* Search Test Helper Methods */

// initView takes a search state (after nodes have been added), and finds the
// state where the required view has started and all clients know about it.
func (t *pbTest) initView(startState *harness.SearchState, viewNum int, primary, backup framework.Address,
	clients ...framework.Address) *harness.SearchState {
	t.Helper()
	fmt.Println("Initializing view...")

	toStart := View{ViewNum: viewNum, Primary: primary, Backup: backup}
	toInit := []framework.Address{primary}
	if backup != nil {
		toInit = append(toInit, backup)
	}
	toInit = append(toInit, clients...)

	// Find the right state
	viewRepliesSent := harness.Predicate(
		fmt.Sprintf("ViewReply for %+v sent to nodes %v, primary ack sent", toStart, toInit),
		func(s harness.State) bool {
			viewReplyFound := map[framework.Address]bool{}
			ackFound := false
			for _, me := range s.Network() {
				switch m := me.Message().(type) {
				case Ping:
					if me.From() == primary && m.ViewNum == toStart.ViewNum {
						ackFound = true
					}
				case ViewReply:
					if m.View == toStart {
						viewReplyFound[me.To()] = true
					}
				}
			}
			for _, a := range toInit {
				if !viewReplyFound[a] {
					return false
				}
			}
			return ackFound
		})

	temp := harness.NewSearchSettings()
	temp.MaxTimeSecs(30).
		OutputFreqSecs(-1).
		AddPrune(hasViewReplyNum(viewNum+1)).
		AddPrune(hasViewReplyNum(viewNum).And(hasViewReply(viewNum, primary, backup).Negate())).
		NetworkActive(false).
		NodeActive(vsa, true).
		AddGoal(viewRepliesSent.And(hasViewReplyNum(viewNum + 1).Negate()))
	if backup != nil {
		temp.LinkActive(primary, backup, true).LinkActive(backup, primary, true)
	}

	t.BFSWith(startState, temp)
	current := t.GoalMatchingState()
	t.ClearSearchResults()

	// Deliver each of the view replies in turn
	for _, a := range toInit {
		current = current.StepMessage(harness.NewMessageEnvelope(vsa, a, ViewReply{View: toStart}), nil, false)
	}

	// Deliver the Ack from the primary
	current = current.StepMessage(harness.NewMessageEnvelope(primary, vsa, Ping{ViewNum: toStart.ViewNum}), nil, false)
	t.AssertTrue(current != nil, "could not deliver view initialization messages")

	fmt.Println("View initialized.")
	fmt.Println()
	return current
}

func (t *pbTest) initViewDefault(primary, backup framework.Address, clients ...framework.Address) *harness.SearchState {
	t.Helper()
	viewNum := initialViewNum
	if backup != nil {
		viewNum++
	}
	return t.initView(t.InitSearchState, viewNum, primary, backup, clients...)
}

/* Run Test Helper Methods */

// getView polls the view server for the current view. The RunState must be
// running.
func (t *pbTest) getView() View {
	t.Helper()
	t.RunState.Net().Send(harness.NewMessageEnvelope(ta, vsa, GetView{}))
	e, err := t.RunState.Net().Take(t.Ctx(), ta)
	if err != nil {
		t.Fatalf("Interrupted while waiting for view: %v", err)
	}
	me, ok := e.(*harness.MessageEnvelope)
	if !ok {
		t.Fatalf("Polled event is not a message (this should never happen)")
	}
	r, ok := me.Message().(ViewReply)
	if !ok {
		t.Fatalf("Got non-ViewReply message in response to GetView")
	}
	return r.View
}

// waitForView waits until a view becomes active, or for 4 ping checks to
// elapse, whichever comes first. Fails the test if the expected view is not
// returned.
func (t *pbTest) waitForView(primary, backup framework.Address) {
	t.Helper()
	for i := 0; i < 4; i++ {
		v := t.getView()
		if v.Primary == primary && v.Backup == backup {
			return
		}
		t.Sleep(pingCheckInterval)
	}
	v := t.getView()
	if v.Primary != primary || v.Backup != backup {
		t.Fatalf("Expected view primary: %v, backup: %v did not start", primary, backup)
	}
}

// setupRunView sets up a (non-running) state with the given view.
func (t *pbTest) setupRunView(primary, backup framework.Address) {
	t.Helper()
	t.RunState.Start(harness.NewRunSettings())
	t.RunState.AddServer(primary)
	t.waitForView(primary, nil)
	if backup != nil {
		t.RunState.AddServer(backup)
		t.waitForView(primary, backup)
	}
	// Sleep to make sure the view has started and been ack'd
	t.Sleep(pingCheckInterval * 4)
	t.RunState.Stop()
}

func (t *pbTest) removeClientWorkers() {
	for _, c := range t.RunState.ClientWorkerAddresses() {
		t.RunState.RemoveNode(c)
	}
}

/* Tests */

func TestPrimaryBackup01ThrowsException(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Client returns an error when its context is canceled",
		Categories:  harness.RunTest,
		Timeout:     2 * time.Second,
		Points:      5,
	})
	c := tt.RunState.AddClient(client(1))
	c.SendCommand(Get("foo"))

	// Should never return a result since the RunState wasn't started.
	ctx, cancel := context.WithTimeout(tt.Ctx(), 500*time.Millisecond)
	defer cancel()
	if r, err := c.GetResult(ctx); err == nil {
		t.Fatalf("GetResult returned %v without an error; it must block until the context is done", r)
	}
}

func TestPrimaryBackup02Basic(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Single client, single server, simple operations",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	tt.RunState.AddServer(server(1))
	tt.RunState.AddClientWorker(client(1), SimpleWorkload())
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestPrimaryBackup03PrimaryChosen(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Primary chosen",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	tt.setupRunView(server(1), nil)
}

func TestPrimaryBackup04BackupChosen(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Backup is chosen",
		Categories:  harness.RunTest,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	tt.setupRunView(server(1), server(2))
}

func TestPrimaryBackup05MaxViewServerPingsCount(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Count number of ViewServer requests",
		Categories:  harness.RunTest,
		Timeout:     15 * time.Second,
		Points:      10,
	})
	tt.RunState.AddServer(server(1))
	tt.RunState.AddServer(server(2))
	c := tt.RunState.AddClient(client(1))
	tt.StartSystem()

	t1 := time.Now()
	for i := 0; i < 500; i++ {
		tt.SendCommandAndCheck(c, Put(fmt.Sprintf("xk%d", i), i), PutOk())
		tt.SendCommandAndCheck(c, Get(fmt.Sprintf("xk%d", i)), GetResult(i))
		tt.Sleep(pingInterval / 10)
	}
	elapsed := time.Since(t1)

	received := tt.RunState.Net().NumMessagesSentTo(vsa)
	allowed := float64(elapsed) / float64(pingInterval) * float64(tt.RunState.NumNodes()) * 2
	if float64(received) > allowed {
		t.Fatalf("Too many ViewServer messages: %d (expected <=%.1f)", received, allowed)
	}
}

func TestPrimaryBackup06BackupTakesOver(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Backup takes over",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	tt.RunState.AddServer(server(1))
	c := tt.RunState.AddClient(client(1))
	tt.StartSystem()

	tt.SendCommandAndCheck(c, Put("foo1", "bar1"), PutOk())

	tt.RunState.AddServer(server(2))
	tt.waitForView(server(1), server(2))
	tt.Sleep(pingCheckInterval * 4)

	tt.SendCommandAndCheck(c, Put("foo2", "bar2"), PutOk())

	tt.RunState.RemoveNode(server(1))

	tt.SendCommandAndCheck(c, Get("foo1"), GetResult("bar1"))
	tt.SendCommandAndCheck(c, Get("foo2"), GetResult("bar2"))

	v := tt.getView()
	tt.AssertEqual(server(2), v.Primary)
	tt.AssertTrue(v.Backup == nil, "expected no backup, got %v", v.Backup)
}

func TestPrimaryBackup07KillLastServerRun(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Kill all servers",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	tt.setupRunView(server(1), server(2))
	c := tt.RunState.AddClient(client(1))
	tt.StartSystem()

	tt.SendCommandAndCheck(c, Put("foo", "bar"), PutOk())

	// Simultaneously kill active nodes and start another
	tt.StopSystem()
	tt.RunState.RemoveNode(server(1))
	tt.RunState.RemoveNode(server(2))
	tt.RunState.AddServer(server(3))
	tt.StartSystem()

	// Try to send an operation, shouldn't return
	c.SendCommand(Get("foo"))
	tt.Sleep(pingCheckInterval * 4)
	tt.AssertTrue(!c.HasResult(), "client got a result after all servers were killed")
}

func TestPrimaryBackup08AtMostOnceUnreliable(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "At-most-once append",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     20 * time.Second,
		Points:      15,
	})
	const numRounds = 100
	tt.setupRunView(server(1), server(2))
	tt.RunState.AddClientWorker(client(1), AppendDifferentKeyWorkload(numRounds))
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestPrimaryBackup09FailPut(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Fail to new backup",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      10,
	})
	tt.setupRunView(server(1), server(2))
	tt.RunState.AddServer(server(3))
	c := tt.RunState.AddClient(client(1))
	tt.StartSystem()

	tt.SendCommandAndCheck(c, Put("a", "aa"), PutOk())
	tt.SendCommandAndCheck(c, Put("b", "bb"), PutOk())
	tt.SendCommandAndCheck(c, Put("c", "cc"), PutOk())
	tt.SendCommandAndCheck(c, Get("a"), GetResult("aa"))
	tt.SendCommandAndCheck(c, Get("b"), GetResult("bb"))
	tt.SendCommandAndCheck(c, Get("c"), GetResult("cc"))

	// Kill the backup
	tt.RunState.RemoveNode(server(2))
	tt.SendCommandAndCheck(c, Put("a", "aaa"), PutOk())
	tt.SendCommandAndCheck(c, Get("a"), GetResult("aaa"))

	tt.waitForView(server(1), server(3))
	tt.Sleep(pingCheckInterval * 4)
	tt.SendCommandAndCheck(c, Get("a"), GetResult("aaa"))

	// Kill the primary
	tt.RunState.RemoveNode(server(1))
	tt.SendCommandAndCheck(c, Put("b", "bbb"), PutOk())
	tt.SendCommandAndCheck(c, Get("b"), GetResult("bbb"))

	tt.waitForView(server(3), nil)
	tt.SendCommandAndCheck(c, Get("a"), GetResult("aaa"))
	tt.SendCommandAndCheck(c, Get("b"), GetResult("bbb"))
	tt.SendCommandAndCheck(c, Get("c"), GetResult("cc"))
}

func (t *pbTest) concurrentPut() {
	t.Helper()
	const nClients, nKeys, nPuts = 3, 2, 100
	t.setupRunView(server(1), server(2))

	// Setup the clients and run the concurrent PUTs
	for i := 1; i <= nClients; i++ {
		var workload []harness.Command
		for j := 0; j < nPuts; j++ {
			workload = append(workload, Put(rand.IntN(nKeys), rand.Int32()))
		}
		t.RunState.AddClientWorker(client(i), Builder().Commands(workload...).Build())
	}
	t.RunSystem()

	// Remove clients
	t.removeClientWorkers()
	t.RunSettings.ResetNetwork()

	// Let system fully heal
	t.StartSystem()
	t.Sleep(pingCheckInterval * 4)
	t.StopSystem()

	// Read from the primary
	var gets []harness.Command
	for k := 0; k < nKeys; k++ {
		gets = append(gets, Get(k))
	}
	readKeys := harness.WorkloadOf(gets...)
	t.RunState.AddClientWorker(framework.LocalAddress("client-readprimary"), readKeys)
	t.RunSystem()

	// Kill the primary
	t.RunState.RemoveNode(server(1))
	t.StartSystem()
	t.waitForView(server(2), nil)
	t.StopSystem()

	// Read from the old backup
	t.RunState.AddClientWorker(framework.LocalAddress("client-readbackup"), readKeys)

	// Ensure primary and backup had equal keys
	t.RunSettings.AddInvariant(harness.AllResultsSame)
	t.RunSystem()
}

func TestPrimaryBackup10ConcurrentPut(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Concurrent puts, same keys, fail to backup",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      15,
	})
	tt.concurrentPut()
}

func (t *pbTest) concurrentAppend() {
	t.Helper()
	const nClients, nAppends = 3, 100
	t.setupRunView(server(1), server(2))

	// Setup the clients and run the concurrent APPENDS
	for i := 1; i <= nClients; i++ {
		t.RunState.AddClientWorker(client(i), AppendSameKeyWorkload(nAppends))
	}
	t.RunSystem()
	t.RunSettings.AddInvariant(AppendsLinearizableAll)
	t.AssertRunInvariantsHold()

	// Remove clients
	t.removeClientWorkers()
	t.RunSettings.ResetNetwork()

	// Let system fully heal
	t.StartSystem()
	t.Sleep(pingCheckInterval * 4)
	t.StopSystem()

	// Read from the primary
	readKeys := harness.WorkloadOf(Get("foo"))
	t.RunState.AddClientWorker(framework.LocalAddress("client-primary"), readKeys)
	t.RunSystem()

	// Kill the primary
	t.RunState.RemoveNode(server(1))
	t.StartSystem()
	t.waitForView(server(2), nil)
	t.StopSystem()

	// Read from the old backup
	t.RunState.AddClientWorker(framework.LocalAddress("client-readbackup"), readKeys)

	// Ensure primary and backup had equal keys
	t.RunSettings.ClearInvariants().AddInvariant(harness.AllResultsSame)
	t.RunSystem()
}

func TestPrimaryBackup11ConcurrentAppend(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Concurrent appends, same key, fail to backup",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      15,
	})
	tt.concurrentAppend()
}

func TestPrimaryBackup12ConcurrentPutUnreliable(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Concurrent puts, same keys, fail to backup",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     30 * time.Second,
		Points:      20,
	})
	// Just re-run the previous test with an unreliable network
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.RunSettings.NodeUnreliable(ta, false)
	tt.concurrentPut()
}

func TestPrimaryBackup13ConcurrentAppendUnreliable(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Concurrent appends, same key, fail to backup",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     30 * time.Second,
		Points:      20,
	})
	// Just re-run the previous test with an unreliable network
	tt.RunSettings.NetworkDeliverRate(0.8)
	tt.RunSettings.NodeUnreliable(ta, false)
	tt.concurrentAppend()
}

func (t *pbTest) repeatedCrashes() {
	t.Helper()
	const nServers, nClients, testLengthSecs = 3, 3, 30

	// Add the servers
	var servers []framework.Address
	for i := 1; i <= nServers; i++ {
		servers = append(servers, server(i))
		t.RunState.AddServer(server(i))
	}
	t.StartSystem()

	// Randomly crash and restart servers
	stopCrashes := t.Go(func(ctx context.Context) {
		totalServers := nServers
		sleep := func(d time.Duration) bool {
			select {
			case <-ctx.Done():
				return false
			case <-time.After(d):
				return true
			}
		}
		if !sleep(pingCheckInterval * 10) {
			return
		}
		for sleep(pingCheckInterval * 10) {
			toKill := servers[rand.IntN(len(servers))]

			// Add a new server with a new name
			totalServers++
			toAdd := server(totalServers)
			servers = append(servers, toAdd)
			t.RunState.AddServer(toAdd)

			// Kill the old server
			servers = slices.DeleteFunc(servers, func(a framework.Address) bool { return a == toKill })
			t.RunState.RemoveNode(toKill)
		}
	})

	for i := 0; i < nClients; i++ {
		t.RunState.AddClientWorkerUnrecorded(client(i), DifferentKeysInfiniteWorkload(0))
	}

	// Let the clients run
	t.Sleep(testLengthSecs * time.Second)

	// Shut the clients down
	stopCrashes()
	t.StopSystem()

	// Check if all the results were right
	t.RunSettings.AddInvariant(harness.ResultsOK)
	t.AssertRunInvariantsHold()

	// Reference implementation just over 1 sec
	t.AssertMaxWaitTimeLessThan(5 * time.Second)
}

func TestPrimaryBackup14RepeatedCrashes(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Repeated crashes",
		Categories:  harness.RunTest,
		Timeout:     50 * time.Second,
		Points:      15,
	})
	tt.repeatedCrashes()
}

func TestPrimaryBackup15RepeatedCrashesUnreliable(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Repeated crashes",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     50 * time.Second,
		Points:      20,
	})
	tt.RunSettings.NetworkDeliverRate(0.8).NodeUnreliable(vsa, false).NodeUnreliable(ta, false)
	tt.repeatedCrashes()
}

func TestPrimaryBackup16SingleClientSearch(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Single client, single server",
		Categories:  harness.SearchTest,
		Points:      15,
	})
	tt.InitSearchState.AddServer(server(1))
	tt.InitSearchState.AddClientWorker(client(1), PutAppendGetWorkload())

	// Make sure clients can finish
	tt.SearchSettings.AddInvariant(harness.ResultsOK).AddGoal(harness.ClientsDone).MaxTimeSecs(30)
	tt.BFS(tt.InitSearchState)
	tt.AssertGoalFound()

	// Make sure results match
	tt.SearchSettings.ClearGoals().AddPrune(harness.ClientsDone).MaxTimeSecs(30)
	tt.BFS(tt.InitSearchState)
}

func TestPrimaryBackup17SingleClientMultiServerSearch(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Single client, multi-server",
		Categories:  harness.SearchTest,
		Points:      15,
	})
	tt.InitSearchState.AddServer(server(1))
	tt.InitSearchState.AddServer(server(2))
	tt.InitSearchState.AddServer(server(3))
	tt.InitSearchState.AddClientWorker(client(1), PutGetWorkload())

	viewInitializedState := tt.initViewDefault(server(1), server(2), client(1))

	// Make sure clients can finish
	tt.SearchSettings.
		AddInvariant(harness.ResultsOK).
		AddGoal(harness.ClientsDone).
		AddPrune(hasViewReplyNum(initialViewNum+2)).
		MaxTimeSecs(20).
		NodeActive(server(3), false)
	tt.BFS(viewInitializedState)
	tt.AssertGoalFound()

	// Make sure results match
	tt.SearchSettings.
		ClearGoals().
		ClearPrunes().
		AddPrune(harness.ClientsDone).
		AddPrune(hasViewReplyNum(initialViewNum + 3))
	tt.BFS(viewInitializedState)

	tt.SearchSettings.ClearPrunes().AddPrune(harness.ClientsDone)
	tt.BFS(viewInitializedState)

	tt.SearchSettings.ResetNetwork()
	tt.BFS(viewInitializedState)
}

func TestPrimaryBackup18MultiClientWritesVisibleSearch(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Multi-client, multi-server; writes visible",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.InitSearchState.AddServer(server(1))
	tt.InitSearchState.AddServer(server(2))
	tt.InitSearchState.AddClientWorker(client(1), Workload("APPEND:foo:x"))
	tt.InitSearchState.AddClientWorker(client(2), Workload("APPEND:foo:y"))

	// Get a state w/ primary and backup initialized
	viewInitialized := tt.initViewDefault(server(1), server(2), client(1), client(2))

	// Find a state where clients have sent messages to primary
	fmt.Println("Sending client requests...")
	senders := []framework.Address{client(1), client(2)}
	tt.SearchSettings.
		OutputFreqSecs(-1).
		MaxTimeSecs(20).
		NetworkActive(false).
		LinkActive(client(1), server(1), true).
		LinkActive(client(2), server(1), true).
		AddInvariant(AppendsLinearizableAll).
		AddGoal(harness.Predicate("Both clients sent messages to primary", func(s harness.State) bool {
			found := map[framework.Address]bool{}
			for _, e := range s.Network() {
				if e.To() == server(1) {
					found[e.From()] = true
				}
			}
			return found[client(1)] && found[client(2)]
		}))
	tt.BFS(viewInitialized)
	requestsSent := tt.GoalMatchingState()
	fmt.Println("Client requests sent.")
	fmt.Println()

	// Grab the messages sent by the clients
	sentMessages := map[framework.Address][]*harness.MessageEnvelope{}
	for _, e := range requestsSent.Network() {
		if e.To() == server(1) && slices.Contains(senders, e.From()) {
			sentMessages[e.From()] = append(sentMessages[e.From()], e)
		}
	}

	step := func(s *harness.SearchState, me *harness.MessageEnvelope) *harness.SearchState {
		t.Helper()
		next := s.StepMessage(me, nil, false)
		tt.AssertTrue(next != nil, "could not deliver %v", me)
		return next
	}

	// Send the requests to the primary, keep track of the resulting messages
	pToB := map[framework.Address][]*harness.MessageEnvelope{}
	deliveredToP := requestsSent.Clone()
	for _, sender := range senders {
		var rs []*harness.MessageEnvelope
		for _, me := range sentMessages[sender] {
			deliveredToP = step(deliveredToP, me)
			rs = append(rs, deliveredToP.NewMessages()...)
		}
		pToB[sender] = rs
	}

	// Forward the messages to the backup in reverse order
	forwardedReversed := deliveredToP.Clone()
	bToP := map[framework.Address][]*harness.MessageEnvelope{}
	for _, sender := range []framework.Address{senders[1], senders[0]} {
		var rs []*harness.MessageEnvelope
		for _, me := range pToB[sender] {
			forwardedReversed = step(forwardedReversed, me)
			rs = append(rs, forwardedReversed.NewMessages()...)
		}
		bToP[sender] = rs
	}

	// Send the backup's message back to the primary in correct order
	for _, sender := range senders {
		for _, me := range bToP[sender] {
			forwardedReversed = step(forwardedReversed, me)
		}
	}

	// Make sure clients can finish from here
	tt.SearchSettings.Clear().AddInvariant(AppendsLinearizableAll).AddGoal(harness.ClientsDone).MaxTimeSecs(20)
	tt.BFS(forwardedReversed)
	tt.AssertGoalFound()

	// Make sure linearizability is preserved
	tt.SearchSettings.
		ClearGoals().
		AddPrune(harness.ClientsDone).
		AddPrune(hasViewReplyNum(initialViewNum + 3)).
		AddPrune(hasViewReply(initialViewNum+2, server(1), nil)).
		MaxTimeSecs(30)
	tt.BFS(forwardedReversed)

	// Do the same thing, but this time, only forward second request to backup
	onlySecondForwarded := deliveredToP.Clone()
	var bToP2 []*harness.MessageEnvelope
	for _, me := range pToB[client(2)] {
		onlySecondForwarded = step(onlySecondForwarded, me)
		bToP2 = append(bToP2, onlySecondForwarded.NewMessages()...)
	}
	for _, me := range bToP2 {
		onlySecondForwarded = step(onlySecondForwarded, me)
	}
	tt.BFS(onlySecondForwarded)

	// Finally, do one last BFS from the very beginning when requests were sent
	tt.BFS(requestsSent)
}

func TestPrimaryBackup19MultipleFailuresSearch(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Multi-client, multi-server; multiple failures to backup",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.InitSearchState.AddServer(server(1))
	tt.InitSearchState.AddServer(server(2))
	tt.InitSearchState.AddClientWorker(client(1),
		Builder().Commands(Append("foo", "x")).Results(AppendResult("x")).Build())
	tt.InitSearchState.AddClientWorker(client(2),
		Builder().Commands(Append("foo", "y")).Results(AppendResult("xy")).Build())

	// Add primary and fail to it
	firstView := tt.initView(tt.InitSearchState, initialViewNum+1, server(1), server(2))
	primaryAlone := tt.initView(firstView, initialViewNum+2, server(1), nil, client(1))

	// Have the client commit the operation to only the primary
	tt.SearchSettings.
		MaxTimeSecs(10).
		Partition(server(1), client(1), vsa).
		AddInvariant(harness.ResultsOK).
		AddGoal(harness.ClientDone(client(1))).
		AddPrune(hasViewReplyNum(initialViewNum + 3))
	tt.BFS(primaryAlone)
	client1Done := tt.GoalMatchingState()

	// Disconnect primary and second client; fail to backup
	tt.SearchSettings.
		MaxTimeSecs(30).
		ResetNetwork().
		Partition(server(1), server(2), client(2), vsa).
		LinkActive(server(1), client(2), false).
		LinkActive(client(2), server(1), false).
		ClearGoals().
		AddGoal(hasViewReply(initialViewNum+4, server(2), nil)).
		ClearPrunes().
		AddPrune(hasViewReplyNum(initialViewNum + 3).
			Implies(hasViewReply(initialViewNum+3, server(1), server(2))).
			Negate()).
		AddPrune(hasViewReplyNum(initialViewNum + 4).
			Implies(hasViewReply(initialViewNum+4, server(2), nil)).
			Negate()).
		AddPrune(hasViewReplyNum(initialViewNum + 5))
	tt.BFS(client1Done)
	backupAlone := tt.GoalMatchingState()

	// Make sure that the second client can finish, sending messages to backup
	tt.SearchSettings.ClearGoals().AddGoal(harness.ClientsDone)
	tt.BFS(backupAlone)
	tt.AssertGoalFound()

	tt.SearchSettings.ClearGoals()
	tt.BFS(backupAlone)
	tt.BFS(client1Done)
}

func TestPrimaryBackup20RandomSearch(t *testing.T) {
	tt := newPBTest(t, harness.TestOpts{
		Description: "Multi-client, multi-server random depth-first search",
		Categories:  harness.SearchTest,
		Points:      20,
	})
	tt.InitSearchState.AddServer(server(1))
	tt.InitSearchState.AddServer(server(2))
	tt.InitSearchState.AddServer(server(3))
	tt.InitSearchState.AddClientWorker(client(1),
		Builder().Commands(Append("foo", "w"), Append("foo", "x")).Build())
	tt.InitSearchState.AddClientWorker(client(2),
		Builder().Commands(Append("foo", "y"), Append("foo", "z")).Build())

	tt.SearchSettings.
		MaxDepth(1000).
		MaxTimeSecs(45).
		AddInvariant(AppendsLinearizableAll).
		AddPrune(harness.ClientsDone)
	tt.DFS(tt.InitSearchState)
}
