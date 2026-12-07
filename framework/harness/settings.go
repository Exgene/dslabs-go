package harness

import (
	"sync"
	"time"
)

const defaultTimeLimitSecs = 5

type link struct{ from, to Address }

// testSettings holds the settings common to run and search tests. It is safe
// for concurrent use. T is the concrete settings type, returned by the fluent
// setters.
type testSettings[T any] struct {
	self T

	mu             sync.RWMutex
	invariants     []*StatePredicate
	maxTimeSecs    int
	singleThreaded bool
	deliverTimers  bool
	timersActive   map[Address]bool
	linkActive     map[link]bool
	senderActive   map[Address]bool
	receiverActive map[Address]bool
	networkActive  bool
}

func (s *testSettings[T]) init(self T) {
	s.self = self
	s.maxTimeSecs = -1
	s.singleThreaded = singleThreaded
	s.deliverTimers = true
	s.timersActive = map[Address]bool{}
	s.linkActive = map[link]bool{}
	s.senderActive = map[Address]bool{}
	s.receiverActive = map[Address]bool{}
	s.networkActive = true
}

func (s *testSettings[T]) copyFrom(o *testSettings[T]) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	s.invariants = append([]*StatePredicate(nil), o.invariants...)
	s.maxTimeSecs = o.maxTimeSecs
	s.singleThreaded = o.singleThreaded
	s.deliverTimers = o.deliverTimers
	for k, v := range o.timersActive {
		s.timersActive[k] = v
	}
	for k, v := range o.linkActive {
		s.linkActive[k] = v
	}
	for k, v := range o.senderActive {
		s.senderActive[k] = v
	}
	for k, v := range o.receiverActive {
		s.receiverActive[k] = v
	}
	s.networkActive = o.networkActive
}

// AddInvariant adds a predicate that must hold in every state.
func (s *testSettings[T]) AddInvariant(p *StatePredicate) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.invariants = append(s.invariants, p)
	return s.self
}

// ClearInvariants removes all invariants.
func (s *testSettings[T]) ClearInvariants() T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.invariants = nil
	return s.self
}

// Invariants returns the current invariants.
func (s *testSettings[T]) Invariants() []*StatePredicate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]*StatePredicate(nil), s.invariants...)
}

// InvariantViolated returns the result of an invariant that does not hold in
// state (or panics while being evaluated), or nil if all invariants hold.
func (s *testSettings[T]) InvariantViolated(state State) *PredicateResult {
	for _, p := range s.Invariants() {
		if r := p.TestUnless(state, true); r != nil {
			return r
		}
	}
	return nil
}

// MaxTimeSecs sets the time limit in seconds (-1 for none).
func (s *testSettings[T]) MaxTimeSecs(secs int) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxTimeSecs = secs
	return s.self
}

// GetMaxTimeSecs returns the time limit in seconds (-1 for none).
func (s *testSettings[T]) GetMaxTimeSecs() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.maxTimeSecs
}

// TimeLimited reports whether a time limit is set.
func (s *testSettings[T]) TimeLimited() bool { return s.GetMaxTimeSecs() > 0 }

// SetTimeLimited sets (to the default) or removes the time limit.
func (s *testSettings[T]) SetTimeLimited(limited bool) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !limited {
		s.maxTimeSecs = -1
	} else if s.maxTimeSecs <= 0 {
		s.maxTimeSecs = defaultTimeLimitSecs
	}
	return s.self
}

// TimeUp reports whether the time limit has passed since start.
func (s *testSettings[T]) TimeUp(start time.Time) bool {
	secs := s.GetMaxTimeSecs()
	return secs > 0 && time.Since(start) > time.Duration(secs)*time.Second
}

// DeliverTimers sets whether timers are delivered (to nodes without a
// per-node setting).
func (s *testSettings[T]) DeliverTimers(deliver bool) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deliverTimers = deliver
	return s.self
}

// DeliverTimersTo sets whether timers are delivered to a specific node.
func (s *testSettings[T]) DeliverTimersTo(a Address, deliver bool) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.timersActive[a] = deliver
	return s.self
}

// ClearDeliverTimers resets timer delivery to the default (on).
func (s *testSettings[T]) ClearDeliverTimers() T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deliverTimers = true
	clear(s.timersActive)
	return s.self
}

// ShouldDeliverTimers reports whether timers are delivered (globally).
func (s *testSettings[T]) ShouldDeliverTimers() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.deliverTimers
}

// ShouldDeliverTimersTo reports whether timers are delivered to a node.
func (s *testSettings[T]) ShouldDeliverTimersTo(a Address) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if v, ok := s.timersActive[a]; ok {
		return v
	}
	return s.deliverTimers
}

// LinkActive sets whether messages from one node to another are delivered.
func (s *testSettings[T]) LinkActive(from, to Address, active bool) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.linkActive[link{from.RootAddress(), to.RootAddress()}] = active
	return s.self
}

// SenderActive sets whether messages from a node are delivered.
func (s *testSettings[T]) SenderActive(from Address, active bool) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.senderActive[from.RootAddress()] = active
	return s.self
}

// ReceiverActive sets whether messages to a node are delivered.
func (s *testSettings[T]) ReceiverActive(to Address, active bool) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.receiverActive[to.RootAddress()] = active
	return s.self
}

// NodeActive sets whether messages from and to a node are delivered.
func (s *testSettings[T]) NodeActive(a Address, active bool) T {
	s.ReceiverActive(a, active)
	s.SenderActive(a, active)
	return s.self
}

// NetworkActive sets whether messages are delivered by default.
func (s *testSettings[T]) NetworkActive(active bool) T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.networkActive = active
	return s.self
}

// Partition disables the network except between the given nodes.
func (s *testSettings[T]) Partition(nodes ...Address) T {
	return s.PartitionGroups(nodes)
}

// PartitionGroups disables the network except within each group.
func (s *testSettings[T]) PartitionGroups(groups ...[]Address) T {
	s.NetworkActive(false)
	for _, g := range groups {
		for _, from := range g {
			for _, to := range g {
				if from.RootAddress() != to.RootAddress() {
					s.LinkActive(from, to, true)
				}
			}
		}
	}
	return s.self
}

// Reconnect clears the active/inactive status of the network, all links,
// senders and receivers. It does not change delivery rates (RunSettings).
func (s *testSettings[T]) Reconnect() T {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.networkActive = true
	clear(s.linkActive)
	clear(s.senderActive)
	clear(s.receiverActive)
	return s.self
}

// SetSingleThreaded sets whether the test runs on a single goroutine.
func (s *testSettings[T]) setSingleThreaded(b bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.singleThreaded = b
}

func (s *testSettings[T]) isSingleThreaded() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.singleThreaded
}

// linkUp decides whether a message may be delivered given the activity
// settings, in priority order: link, sender, receiver, network.
func (s *testSettings[T]) linkUp(from, to Address) bool {
	from, to = from.RootAddress(), to.RootAddress()
	if from == to {
		return true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if v, ok := s.linkActive[link{from, to}]; ok {
		return v
	}
	if v, ok := s.senderActive[from]; ok {
		return v
	}
	if v, ok := s.receiverActive[to]; ok {
		return v
	}
	return s.networkActive
}

func (s *testSettings[T]) clearBase() {
	s.ClearInvariants()
	s.ClearDeliverTimers()
	s.SetTimeLimited(false)
	s.setSingleThreaded(false)
	s.Reconnect()
}
