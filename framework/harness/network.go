package harness

import (
	"container/heap"
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const minTimerWait = 1500 * time.Microsecond

type timerHeap []*TimerEnvelope

func (h timerHeap) Len() int           { return len(h) }
func (h timerHeap) Less(i, j int) bool { return h[i].EndTime().Before(h[j].EndTime()) }
func (h timerHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *timerHeap) Push(x any)        { *h = append(*h, x.(*TimerEnvelope)) }
func (h *timerHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return x
}

// inbox holds the pending messages and timers of one root node in run mode.
type inbox struct {
	mu          sync.Mutex
	messages    []*MessageEnvelope
	timers      timerHeap
	signal      chan struct{}
	numReceived atomic.Int64
}

func newInbox() *inbox { return &inbox{signal: make(chan struct{}, 1)} }

func (in *inbox) notify() {
	select {
	case in.signal <- struct{}{}:
	default:
	}
}

func (in *inbox) send(m *MessageEnvelope) {
	in.mu.Lock()
	in.messages = append(in.messages, m)
	in.mu.Unlock()
	in.numReceived.Add(1)
	in.notify()
}

func (in *inbox) set(t *TimerEnvelope) {
	in.mu.Lock()
	heap.Push(&in.timers, t)
	in.mu.Unlock()
	in.notify()
}

func (in *inbox) pollMessage() *MessageEnvelope {
	in.mu.Lock()
	defer in.mu.Unlock()
	if len(in.messages) == 0 {
		return nil
	}
	m := in.messages[0]
	in.messages[0] = nil
	in.messages = in.messages[1:]
	return m
}

func (in *inbox) pollTimer() *TimerEnvelope {
	in.mu.Lock()
	defer in.mu.Unlock()
	if len(in.timers) == 0 || !in.timers[0].IsDue() {
		return nil
	}
	return heap.Pop(&in.timers).(*TimerEnvelope)
}

// take blocks until a message or due timer is available, or stop is closed
// (returning nil).
func (in *inbox) take(stop <-chan struct{}) Event {
	for {
		in.mu.Lock()
		var wait time.Duration = -1
		if len(in.timers) > 0 {
			wait = in.timers[0].TimeRemaining()
			if wait <= 0 {
				t := heap.Pop(&in.timers).(*TimerEnvelope)
				in.mu.Unlock()
				return t
			}
		}
		if len(in.messages) > 0 {
			m := in.messages[0]
			in.messages[0] = nil
			in.messages = in.messages[1:]
			in.mu.Unlock()
			return m
		}
		if wait >= 0 && wait <= minTimerWait {
			t := heap.Pop(&in.timers).(*TimerEnvelope)
			in.mu.Unlock()
			return t
		}
		in.mu.Unlock()

		if wait < 0 {
			select {
			case <-in.signal:
			case <-stop:
				return nil
			}
		} else {
			tm := time.NewTimer(wait)
			select {
			case <-in.signal:
			case <-tm.C:
			case <-stop:
				tm.Stop()
				return nil
			}
			tm.Stop()
		}
	}
}

func (in *inbox) snapshotMessages() []*MessageEnvelope {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]*MessageEnvelope(nil), in.messages...)
}

func (in *inbox) snapshotTimers() []*TimerEnvelope {
	in.mu.Lock()
	defer in.mu.Unlock()
	return append([]*TimerEnvelope(nil), in.timers...)
}

// Network is the run-mode network: one inbox per root address. It is safe for
// concurrent use.
type Network struct {
	mu      sync.RWMutex
	inboxes map[Address]*inbox
}

func newNetwork() *Network { return &Network{inboxes: map[Address]*inbox{}} }

func (n *Network) inbox(a Address) *inbox {
	n.mu.RLock()
	in, ok := n.inboxes[a]
	n.mu.RUnlock()
	if ok {
		return in
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if in, ok = n.inboxes[a]; !ok {
		in = newInbox()
		n.inboxes[a] = in
	}
	return in
}

func (n *Network) removeInbox(a Address) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.inboxes, a)
}

// Send puts a message in the network. The message is not copied.
func (n *Network) Send(m *MessageEnvelope) {
	n.inbox(m.To().RootAddress()).send(m)
}

// NumMessagesSentTo returns the number of messages ever sent to a node.
func (n *Network) NumMessagesSentTo(a Address) int {
	return int(n.inbox(a.RootAddress()).numReceived.Load())
}

// Messages returns the messages currently in the network.
func (n *Network) Messages() []*MessageEnvelope {
	n.mu.RLock()
	defer n.mu.RUnlock()
	var out []*MessageEnvelope
	for _, in := range n.inboxes {
		out = append(out, in.snapshotMessages()...)
	}
	return out
}

// Take blocks until a message or timer for the given address is available
// (e.g. to receive replies sent to a test address that is not a node).
func (n *Network) Take(ctx context.Context, a Address) (Event, error) {
	in := n.inbox(a.RootAddress())
	if e := in.take(ctx.Done()); e != nil {
		return e, nil
	}
	return nil, ctx.Err()
}
