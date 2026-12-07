package harness

import (
	"math/rand/v2"
	"sync"
)

const defaultUnreliableDeliverRate = 0.5

// RunSettings configures run tests. It is safe for concurrent use, so tests
// may change the network while the system runs.
type RunSettings struct {
	testSettings[*RunSettings]

	rmu                 sync.RWMutex
	waitForClients      bool
	linkDeliverRate     map[link]float64
	senderDeliverRate   map[Address]float64
	receiverDeliverRate map[Address]float64
	networkDeliverRate  *float64
}

// NewRunSettings returns the default run settings.
func NewRunSettings() *RunSettings {
	s := &RunSettings{
		waitForClients:      true,
		linkDeliverRate:     map[link]float64{},
		senderDeliverRate:   map[Address]float64{},
		receiverDeliverRate: map[Address]float64{},
	}
	s.init(s)
	return s
}

// WaitForClients sets whether Run waits for client workers to finish.
func (s *RunSettings) WaitForClients(wait bool) *RunSettings {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	s.waitForClients = wait
	return s
}

// ShouldWaitForClients reports whether Run waits for client workers.
func (s *RunSettings) ShouldWaitForClients() bool {
	s.rmu.RLock()
	defer s.rmu.RUnlock()
	return s.waitForClients
}

// SingleThreaded sets whether nodes run on a single goroutine.
func (s *RunSettings) SingleThreaded(b bool) *RunSettings {
	s.setSingleThreaded(b)
	return s
}

// IsSingleThreaded reports whether nodes run on a single goroutine.
func (s *RunSettings) IsSingleThreaded() bool { return s.isSingleThreaded() }

// MultiThreaded reports whether each node runs on its own goroutine.
func (s *RunSettings) MultiThreaded() bool { return !s.isSingleThreaded() }

func checkRate(r float64) {
	if r < 0 || r > 1 {
		panic("deliver rate must be in [0, 1]")
	}
}

// NetworkDeliverRate sets the fraction of messages delivered by default.
func (s *RunSettings) NetworkDeliverRate(rate float64) *RunSettings {
	checkRate(rate)
	s.rmu.Lock()
	defer s.rmu.Unlock()
	s.networkDeliverRate = &rate
	return s
}

// NetworkUnreliable makes the network drop half of all messages (or makes it
// reliable again).
func (s *RunSettings) NetworkUnreliable(unreliable bool) *RunSettings {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	if unreliable && s.networkDeliverRate == nil {
		r := defaultUnreliableDeliverRate
		s.networkDeliverRate = &r
	} else if !unreliable {
		s.networkDeliverRate = nil
	}
	return s
}

// LinkDeliverRate sets the delivery rate of a link.
func (s *RunSettings) LinkDeliverRate(from, to Address, rate float64) *RunSettings {
	checkRate(rate)
	s.rmu.Lock()
	defer s.rmu.Unlock()
	s.linkDeliverRate[link{from.RootAddress(), to.RootAddress()}] = rate
	return s
}

// LinkUnreliable makes a link drop messages (or makes it reliable).
func (s *RunSettings) LinkUnreliable(from, to Address, unreliable bool) *RunSettings {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	mapUnreliable(s.linkDeliverRate, link{from.RootAddress(), to.RootAddress()}, unreliable)
	return s
}

// SenderDeliverRate sets the delivery rate of messages from a node.
func (s *RunSettings) SenderDeliverRate(from Address, rate float64) *RunSettings {
	checkRate(rate)
	s.rmu.Lock()
	defer s.rmu.Unlock()
	s.senderDeliverRate[from.RootAddress()] = rate
	return s
}

// SenderUnreliable makes messages from a node unreliable (or reliable).
func (s *RunSettings) SenderUnreliable(from Address, unreliable bool) *RunSettings {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	mapUnreliable(s.senderDeliverRate, from.RootAddress(), unreliable)
	return s
}

// ReceiverDeliverRate sets the delivery rate of messages to a node.
func (s *RunSettings) ReceiverDeliverRate(to Address, rate float64) *RunSettings {
	checkRate(rate)
	s.rmu.Lock()
	defer s.rmu.Unlock()
	s.receiverDeliverRate[to.RootAddress()] = rate
	return s
}

// ReceiverUnreliable makes messages to a node unreliable (or reliable).
func (s *RunSettings) ReceiverUnreliable(to Address, unreliable bool) *RunSettings {
	s.rmu.Lock()
	defer s.rmu.Unlock()
	mapUnreliable(s.receiverDeliverRate, to.RootAddress(), unreliable)
	return s
}

// NodeDeliverRate sets the delivery rate of messages from and to a node.
func (s *RunSettings) NodeDeliverRate(a Address, rate float64) *RunSettings {
	s.SenderDeliverRate(a, rate)
	s.ReceiverDeliverRate(a, rate)
	return s
}

// NodeUnreliable makes messages from and to a node unreliable (or reliable).
func (s *RunSettings) NodeUnreliable(a Address, unreliable bool) *RunSettings {
	s.SenderUnreliable(a, unreliable)
	s.ReceiverUnreliable(a, unreliable)
	return s
}

// reliableMarker marks an entry explicitly set reliable.
const reliableMarker = 2.0

func mapUnreliable[K comparable](m map[K]float64, k K, unreliable bool) {
	if unreliable {
		if v, ok := m[k]; !ok || v > 1 {
			m[k] = defaultUnreliableDeliverRate
		}
	} else {
		m[k] = reliableMarker
	}
}

// ResetNetwork reconnects the network and clears all delivery rates.
func (s *RunSettings) ResetNetwork() *RunSettings {
	s.Reconnect()
	s.rmu.Lock()
	defer s.rmu.Unlock()
	clear(s.linkDeliverRate)
	clear(s.senderDeliverRate)
	clear(s.receiverDeliverRate)
	s.networkDeliverRate = nil
	return s
}

// ShouldDeliver decides whether a message is delivered: first whether its
// link is active, then (randomly) according to the delivery rate of, in
// priority order, the link, the sender, the receiver and the network.
func (s *RunSettings) ShouldDeliver(m *MessageEnvelope) bool {
	from, to := m.From().RootAddress(), m.To().RootAddress()
	if from == to {
		return true
	}
	if !s.linkUp(from, to) {
		return false
	}
	s.rmu.RLock()
	var rate *float64
	if r, ok := s.linkDeliverRate[link{from, to}]; ok {
		rate = &r
	} else if r, ok := s.senderDeliverRate[from]; ok {
		rate = &r
	} else if r, ok := s.receiverDeliverRate[to]; ok {
		rate = &r
	} else {
		rate = s.networkDeliverRate
	}
	s.rmu.RUnlock()
	return rate == nil || *rate > 1 || rand.Float64() < *rate
}

// Clear resets all settings to their defaults.
func (s *RunSettings) Clear() *RunSettings {
	s.clearBase()
	s.WaitForClients(true)
	s.ResetNetwork()
	return s
}
