package harness

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
)

// RunState runs a system of nodes in real time: in multi-threaded mode each
// node runs its own event loop on a goroutine, receiving messages from an
// in-memory network and firing timers when they are due.
type RunState struct {
	abstractState
	mu sync.Mutex

	network         *Network
	settings        atomic.Pointer[RunSettings]
	exceptionThrown atomic.Bool

	runners      map[Address]*runner
	mainRunner   *runner
	startTime    time.Time
	running      bool
	shuttingDown bool
	stopTime     time.Time
}

type runner struct {
	stop chan struct{}
	done chan struct{}
}

func newRunner() *runner { return &runner{stop: make(chan struct{}), done: make(chan struct{})} }

// NewRunState creates an empty run state.
func NewRunState(gen *NodeGenerator) *RunState {
	s := &RunState{network: newNetwork(), runners: map[Address]*runner{}}
	s.abstractState = newAbstractState(gen, s, &s.mu)
	s.settings.Store(NewRunSettings())
	return s
}

// Net returns the run-mode network.
func (s *RunState) Net() *Network { return s.network }

// Network returns the messages currently in the network.
func (s *RunState) Network() []*MessageEnvelope { return s.network.Messages() }

// Timers returns the pending timers of a node.
func (s *RunState) Timers(a Address) []*TimerEnvelope {
	return s.network.inbox(a.RootAddress()).snapshotTimers()
}

// ExceptionThrown reports whether any handler panicked while running.
func (s *RunState) ExceptionThrown() bool { return s.exceptionThrown.Load() }

type runEnv struct {
	s     *RunState
	inbox *inbox
}

func (e *runEnv) Send(m Message, from, to Address) {
	e.s.network.Send(NewMessageEnvelope(from, to, deep.CopyValue(m)))
}

func (e *runEnv) Broadcast(m Message, from Address, to []Address) {
	for _, a := range to {
		e.Send(m, from, a)
	}
}

func (e *runEnv) Set(t Timer, dest Address, min, max time.Duration) {
	e.inbox.set(NewTimerEnvelope(dest, deep.CopyValue(t), min, max))
}

func (e *runEnv) HandlePanic(any, []byte) bool {
	e.s.exceptionThrown.Store(true)
	return true
}

// setupNode is called with s.mu held.
func (s *RunState) setupNode(a Address) {
	e := s.entry(a)
	configureEntry(e, &runEnv{s: s, inbox: s.network.inbox(a)}, framework.Settings{LogExceptions: true})
	initEntry(e)
	if s.running && !s.shuttingDown && s.settings.Load().MultiThreaded() {
		s.startNodeRunner(a)
	}
}

// cleanupNode is called with s.mu held.
func (s *RunState) cleanupNode(a Address) {
	if r, ok := s.runners[a]; ok {
		close(r.stop)
		<-r.done
		delete(s.runners, a)
	}
	s.network.removeInbox(a)
}

func (s *RunState) invalidate() {}

// replaceWorker keeps the same worker (its goroutine holds it) but uses a new
// entry so that cached hashes are recomputed.
func (s *RunState) replaceWorker(_ Address, e *nodeEntry) *nodeEntry {
	return &nodeEntry{kind: kindClientWorker, cw: e.cw}
}

func (s *RunState) deliver(e *nodeEntry, ev Event) {
	settings := s.settings.Load()
	switch ev := ev.(type) {
	case *MessageEnvelope:
		if settings.ShouldDeliver(ev) {
			s.deliverMessageTo(e, ev, ev.Message())
		}
	case *TimerEnvelope:
		if settings.ShouldDeliverTimers() {
			s.deliverTimerTo(e, ev, ev.Timer())
		}
	}
}

// startNodeRunner must be called with s.mu held.
func (s *RunState) startNodeRunner(a Address) {
	e := s.entry(a)
	in := s.network.inbox(a)
	r := newRunner()
	s.runners[a] = r
	go func() {
		defer close(r.done)
		for {
			ev := in.take(r.stop)
			if ev == nil {
				return
			}
			s.deliver(e, ev)
			runtime.Gosched()
		}
	}()
}

// takeSingleThreadedStep delivers one message and one timer per node. Must
// be called with s.mu held.
func (s *RunState) takeSingleThreadedStep() {
	for _, a := range s.addressesLocked() {
		e := s.entry(a)
		in := s.network.inbox(a)
		if m := in.pollMessage(); m != nil {
			s.deliver(e, m)
		}
		if t := in.pollTimer(); t != nil {
			s.deliver(e, t)
		}
	}
}

func (s *RunState) timeLeft() time.Duration {
	s.mu.Lock()
	start := s.startTime
	s.mu.Unlock()
	return time.Until(start.Add(time.Duration(s.settings.Load().GetMaxTimeSecs()) * time.Second))
}

// WaitFor waits for the run to finish: until the client workers are done (if
// the settings wait for clients) and/or the time limit passes. It returns
// ctx.Err() if ctx is done first.
func (s *RunState) WaitFor(ctx context.Context) error {
	settings := s.settings.Load()
	workers := s.ClientWorkers()
	switch {
	case settings.TimeLimited() && settings.ShouldWaitForClients() && len(workers) > 0:
		for _, c := range workers {
			left := s.timeLeft()
			if left <= 0 {
				break
			}
			wctx, cancel := context.WithTimeout(ctx, left)
			err := c.WaitUntilDone(wctx)
			cancel()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			_ = err
		}
	case settings.TimeLimited():
		if left := s.timeLeft(); left > 0 {
			return sleepCtx(ctx, left)
		}
	case settings.ShouldWaitForClients() && len(workers) > 0:
		for _, c := range workers {
			if err := c.WaitUntilDone(ctx); err != nil {
				return err
			}
		}
	default:
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run runs the system until it finishes (see WaitFor) and stops it.
func (s *RunState) Run(ctx context.Context, settings *RunSettings) error {
	if settings == nil {
		settings = NewRunSettings()
	}
	if settings.MultiThreaded() {
		if s.startInternal(settings) {
			err := s.WaitFor(ctx)
			s.Stop()
			return err
		}
		return nil
	}

	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		logSevere("Cannot run state, either currently running or not yet shutdown completely")
		return nil
	}
	s.running = true
	s.stopTime = time.Time{}
	s.settings.Store(settings)
	s.startTime = time.Now()
	start := s.startTime
	s.mu.Unlock()

	for {
		s.mu.Lock()
		s.takeSingleThreadedStep()
		hasWorkers := len(s.clientWorkers) > 0
		s.mu.Unlock()
		if ctx.Err() != nil ||
			(settings.ShouldWaitForClients() && hasWorkers && s.ClientWorkersDone()) ||
			settings.TimeUp(start) {
			break
		}
		runtime.Gosched()
	}

	s.mu.Lock()
	if !s.shuttingDown {
		s.running = false
	}
	if s.stopTime.IsZero() {
		s.stopTime = time.Now()
	}
	s.mu.Unlock()
	return ctx.Err()
}

// Start starts running the system in the background.
func (s *RunState) Start(settings *RunSettings) {
	s.startInternal(settings)
}

func (s *RunState) startInternal(settings *RunSettings) bool {
	if settings == nil {
		settings = NewRunSettings()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		logSevere("Cannot start state, either currently running or not yet shutdown completely")
		return false
	}
	s.settings.Store(settings)
	s.running = true
	s.stopTime = time.Time{}
	s.startTime = time.Now()

	if settings.MultiThreaded() {
		for _, a := range s.addressesLocked() {
			s.startNodeRunner(a)
		}
	} else {
		r := newRunner()
		s.mainRunner = r
		go func() {
			defer close(r.done)
			for {
				select {
				case <-r.stop:
					return
				default:
				}
				s.mu.Lock()
				s.takeSingleThreadedStep()
				s.mu.Unlock()
				runtime.Gosched()
			}
		}()
	}
	return true
}

// Stop stops running the system, waiting for all node goroutines to exit.
func (s *RunState) Stop() {
	s.mu.Lock()
	for s.shuttingDown {
		s.mu.Unlock()
		time.Sleep(time.Millisecond)
		s.mu.Lock()
	}
	s.shuttingDown = true
	prewait := time.Now()
	var rs []*runner
	if s.mainRunner != nil {
		rs = append(rs, s.mainRunner)
	}
	for _, r := range s.runners {
		rs = append(rs, r)
	}
	if s.stopTime.IsZero() {
		s.stopTime = time.Now()
	}
	s.mu.Unlock()

	for _, r := range rs {
		close(r.stop)
	}
	for _, r := range rs {
		<-r.done
	}

	s.mu.Lock()
	s.mainRunner = nil
	clear(s.runners)
	s.shuttingDown = false
	s.running = false
	s.mu.Unlock()

	if waited := time.Since(prewait); waited > time.Second {
		framework.Logf(framework.LevelWarning, "Took more than one second (%v) to shutdown node goroutines. "+
			"This likely indicates a performance bug where a single message/timer takes more than a second to process.", waited)
	}
}

// StopTime returns when the system was last stopped (zero if it is running
// or was never started).
func (s *RunState) StopTime() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopTime
}

func (s *RunState) String() string {
	var parts []string
	for _, a := range s.Addresses() {
		parts = append(parts, fmt.Sprintf("%v=%s", a, deep.String(s.entry(a).value())))
	}
	return "RunState(nodes={" + strings.Join(parts, ", ") + "})"
}
