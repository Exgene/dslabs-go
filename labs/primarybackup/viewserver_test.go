package primarybackup

import (
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/harness"
)

// Lab 2, part 1: ViewServerTest.

var (
	vsa framework.Address = framework.LocalAddress("viewserver")
	ta  framework.Address = framework.LocalAddress("testserver")
)

// vsEnv records the messages and timers the view server sends and sets.
type vsEnv struct {
	t        *testing.T
	messages []*harness.MessageEnvelope
	timers   []*harness.TimerEnvelope
}

func (e *vsEnv) Send(m framework.Message, from, to framework.Address) {
	e.messages = append(e.messages, harness.NewMessageEnvelope(from, to, m))
}

func (e *vsEnv) Broadcast(m framework.Message, from framework.Address, to []framework.Address) {
	for _, a := range to {
		e.Send(m, from, a)
	}
}

func (e *vsEnv) Set(t framework.Timer, dest framework.Address, min, max time.Duration) {
	e.timers = append(e.timers, harness.NewTimerEnvelope(dest, t, min, max))
}

func (e *vsEnv) HandlePanic(recovered any, stack []byte) bool {
	e.t.Fatalf("view server panicked: %v\n%s", recovered, stack)
	return true
}

type vsTest struct {
	*harness.Test
	vs  *ViewServer
	env *vsEnv
}

func newVSTest(t *testing.T, description string) *vsTest {
	tt := harness.NewTest(t, harness.TestOpts{
		Description: description,
		Timeout:     5 * time.Second,
		Points:      5,
	})
	vt := &vsTest{Test: tt, vs: NewViewServer(vsa), env: &vsEnv{t: t}}
	framework.Configure(vt.vs, vt.env, framework.Settings{LogExceptions: true})
	framework.InitNode(vt.vs)
	return vt
}

func (v *vsTest) timeout() {
	v.Helper()
	v.AssertTrue(len(v.env.timers) > 0, "view server has no timers set")
	te := v.env.timers[0]
	v.env.timers = v.env.timers[1:]
	_, ok := te.Timer().(PingCheckTimer)
	v.AssertTrue(ok, "expected a PingCheckTimer, got %T", te.Timer())
	framework.DeliverTimer(v.vs, te.Timer(), te.To())
}

func (v *vsTest) sendMessage(m framework.Message, from framework.Address) {
	framework.DeliverMessage(v.vs, m, from, vsa)
}

func (v *vsTest) sendPing(viewNum int, from framework.Address) {
	v.sendMessage(Ping{ViewNum: viewNum}, from)
}

func (v *vsTest) getView() View {
	v.Helper()
	n := len(v.env.messages)
	v.sendMessage(GetView{}, ta)
	v.AssertTrue(len(v.env.messages) > n, "view server did not reply to GetView")
	me := v.env.messages[len(v.env.messages)-1]
	v.AssertEqual(vsa, me.From())
	v.AssertEqual(ta, me.To())
	m, ok := me.Message().(ViewReply)
	v.AssertTrue(ok, "expected a ViewReply, got %T", me.Message())
	return m.View
}

func (v *vsTest) check(primary, backup framework.Address, viewNum int) {
	v.Helper()
	view := v.getView()
	v.AssertTrue(view.Primary == primary, "Checking view's primary: expected %v, got %v", primary, view.Primary)
	v.AssertTrue(view.Backup == backup, "Checking view's backup: expected %v, got %v", backup, view.Backup)
	if viewNum >= 0 {
		v.AssertTrue(view.ViewNum == viewNum, "Checking view number: expected %d, got %d", viewNum, view.ViewNum)
	}
}

// setupView sets up the initial view with primary and backup (possibly nil),
// optionally acknowledging it. Should only be called at the beginning of a
// test.
func (v *vsTest) setupView(primary, backup framework.Address, ackView bool) {
	v.Helper()
	v.sendPing(startupViewNum, primary)
	v.check(primary, nil, initialViewNum)

	if backup != nil {
		v.sendPing(initialViewNum, primary)
		v.sendPing(startupViewNum, backup)
		v.check(primary, backup, initialViewNum+1)
	}

	if ackView {
		if backup == nil {
			v.sendPing(initialViewNum, primary)
		} else {
			v.sendPing(initialViewNum+1, primary)
		}
	}
}

// timeoutFully delivers 2 timers to the view server, while
// serversSendingPings ping every interval.
func (v *vsTest) timeoutFully(serversSendingPings ...framework.Address) {
	v.Helper()
	current := v.getView()
	for i := 0; i < 2; i++ {
		for _, a := range serversSendingPings {
			v.sendPing(current.ViewNum, a)
		}
		v.timeout()
	}
}

var server = harness.Server

func TestViewServer01StartupViewCorrect(t *testing.T) {
	v := newVSTest(t, "Startup view")
	v.check(nil, nil, startupViewNum)
}

func TestViewServer02FirstPrimary(t *testing.T) {
	v := newVSTest(t, "Primary initialized")
	v.setupView(server(1), nil, false)
}

func TestViewServer03FirstBackup(t *testing.T) {
	v := newVSTest(t, "Backup initialized")
	v.setupView(server(1), server(2), false)
}

func TestViewServer04BackupPingsFirst(t *testing.T) {
	v := newVSTest(t, "Backup pings first, initialized")
	v.setupView(server(1), nil, false)
	v.sendPing(startupViewNum, server(2))
	v.sendPing(initialViewNum, server(1))
	v.check(server(1), server(2), initialViewNum+1)
}

func TestViewServer05BackupTakesOver(t *testing.T) {
	v := newVSTest(t, "Backup takes over")
	v.setupView(server(1), server(2), true)

	// Now, fail the primary
	v.sendPing(initialViewNum+1, server(2))
	v.check(server(1), server(2), initialViewNum+1)
	v.timeout()
	v.sendPing(initialViewNum+1, server(2))
	v.check(server(1), server(2), initialViewNum+1)
	v.timeout()
	v.check(server(2), nil, initialViewNum+2)
}

func TestViewServer06OldServerBecomesBackup(t *testing.T) {
	v := newVSTest(t, "Old primary becomes backup")
	v.setupView(server(1), server(2), true)

	// Now, fail the primary
	v.timeoutFully(server(2))
	v.check(server(2), nil, initialViewNum+2)

	// Acknowledge the view
	v.sendPing(initialViewNum+2, server(2))

	// Bring the first server back
	v.sendPing(initialViewNum+1, server(1))
	v.check(server(2), server(1), initialViewNum+3)
}

func TestViewServer07IdleThirdServerBecomesBackup(t *testing.T) {
	v := newVSTest(t, "Idle server becomes backup")
	v.setupView(server(1), server(2), true)
	v.timeoutFully(server(2), server(3))
	v.check(server(2), server(3), initialViewNum+2)
}

func TestViewServer08WaitForPrimaryAck(t *testing.T) {
	v := newVSTest(t, "Wait for primary ACK")
	// Make sure primary acks before adding backup
	v.sendPing(startupViewNum, server(1))
	v.sendPing(startupViewNum, server(2))
	v.check(server(1), nil, initialViewNum)
	v.sendPing(initialViewNum, server(1))
	v.check(server(1), server(2), initialViewNum+1)
	v.sendPing(initialViewNum, server(2))

	// Now, fail the primary; shouldn't promote backup
	v.timeoutFully(server(2))
	v.check(server(1), server(2), initialViewNum+1)
}

func TestViewServer09DeadBackupRemoved(t *testing.T) {
	v := newVSTest(t, "Dead backup removed")
	v.setupView(server(1), server(2), true)
	v.timeoutFully(server(1))
	v.check(server(1), nil, initialViewNum+2)
}

func TestViewServer10UninitializedNotPromoted(t *testing.T) {
	v := newVSTest(t, "Uninitialized server not made primary")
	v.setupView(server(1), server(2), true)
	v.timeoutFully(server(2), server(3))
	v.check(server(2), server(3), initialViewNum+2)
	v.timeoutFully(server(3))
	v.check(server(2), server(3), initialViewNum+2)
}

func TestViewServer11DeadServerNotMadeBackup(t *testing.T) {
	v := newVSTest(t, "Dead idle server shouldn't become backup")
	v.setupView(server(1), nil, false)
	v.sendPing(startupViewNum, server(2))
	v.timeoutFully()
	v.sendPing(initialViewNum, server(1))
	v.check(server(1), nil, initialViewNum)
}

func TestViewServer12NewViewNotStarted(t *testing.T) {
	v := newVSTest(t, "Consecutive views have different configurations")
	v.setupView(server(1), nil, false)
	v.timeoutFully(server(1))
	v.check(server(1), nil, initialViewNum)
	v.timeoutFully()
	v.check(server(1), nil, initialViewNum)
	v.sendPing(initialViewNum, server(1))
	v.timeoutFully(server(1))
	v.check(server(1), nil, initialViewNum)
	v.timeoutFully()
	v.check(server(1), nil, initialViewNum)
	v.sendPing(startupViewNum, server(2))
	v.check(server(1), server(2), initialViewNum+1)
	v.sendPing(initialViewNum+1, server(1))
	v.check(server(1), server(2), initialViewNum+1)
	v.timeoutFully(server(1), server(2))
	v.check(server(1), server(2), initialViewNum+1)
	v.timeoutFully()
	view := v.getView()
	if view.Primary == server(1) && view.Backup == server(2) {
		v.AssertEqual(initialViewNum+1, view.ViewNum)
	}
}
