package harness

import (
	"runtime"
	"sync"
)

// SearchSettings configures model-checking searches. It is safe for
// concurrent use.
type SearchSettings struct {
	testSettings[*SearchSettings]

	smu            sync.RWMutex
	maxDepth       int
	numThreads     int
	outputFreqSecs int
	prunes         []*StatePredicate
	goals          []*StatePredicate
}

func defaultNumThreads() int { return runtime.NumCPU() }

// NewSearchSettings returns the default search settings.
func NewSearchSettings() *SearchSettings {
	s := &SearchSettings{maxDepth: -1, numThreads: defaultNumThreads(), outputFreqSecs: -1}
	if verbose {
		s.outputFreqSecs = 5
	}
	s.init(s)
	if singleThreaded {
		s.numThreads = 1
	}
	return s
}

// Clone returns an independent copy of the settings.
func (s *SearchSettings) Clone() *SearchSettings {
	c := NewSearchSettings()
	c.copyFrom(&s.testSettings)
	s.smu.RLock()
	defer s.smu.RUnlock()
	c.maxDepth = s.maxDepth
	c.numThreads = s.numThreads
	c.outputFreqSecs = s.outputFreqSecs
	c.prunes = append([]*StatePredicate(nil), s.prunes...)
	c.goals = append([]*StatePredicate(nil), s.goals...)
	return c
}

// MaxDepth limits the search depth (-1 for unlimited).
func (s *SearchSettings) MaxDepth(d int) *SearchSettings {
	s.smu.Lock()
	defer s.smu.Unlock()
	s.maxDepth = d
	return s
}

// GetMaxDepth returns the depth limit (-1 for unlimited).
func (s *SearchSettings) GetMaxDepth() int {
	s.smu.RLock()
	defer s.smu.RUnlock()
	return s.maxDepth
}

// DepthLimited reports whether the depth is limited.
func (s *SearchSettings) DepthLimited() bool { return s.GetMaxDepth() >= 0 }

// NumThreads sets the number of search goroutines.
func (s *SearchSettings) NumThreads(n int) *SearchSettings {
	s.smu.Lock()
	defer s.smu.Unlock()
	s.numThreads = n
	return s
}

// GetNumThreads returns the number of search goroutines.
func (s *SearchSettings) GetNumThreads() int {
	s.smu.RLock()
	defer s.smu.RUnlock()
	return s.numThreads
}

// OutputFreqSecs sets how often search status is printed (-1 for never).
func (s *SearchSettings) OutputFreqSecs(secs int) *SearchSettings {
	s.smu.Lock()
	defer s.smu.Unlock()
	s.outputFreqSecs = secs
	return s
}

func (s *SearchSettings) getOutputFreqSecs() int {
	s.smu.RLock()
	defer s.smu.RUnlock()
	return s.outputFreqSecs
}

// ShouldOutputStatus reports whether search status is printed.
func (s *SearchSettings) ShouldOutputStatus() bool { return s.getOutputFreqSecs() > 0 }

// SingleThreaded sets whether the search uses a single goroutine.
func (s *SearchSettings) SingleThreaded(b bool) *SearchSettings {
	s.setSingleThreaded(b)
	if b {
		s.NumThreads(1)
	} else {
		s.NumThreads(defaultNumThreads())
	}
	return s
}

// IsSingleThreaded reports whether the search uses a single goroutine.
func (s *SearchSettings) IsSingleThreaded() bool { return s.GetNumThreads() <= 1 }

// MultiThreaded reports whether the search uses multiple goroutines.
func (s *SearchSettings) MultiThreaded() bool { return !s.IsSingleThreaded() }

// AddPrune adds a predicate; states matching it are not explored further.
func (s *SearchSettings) AddPrune(p *StatePredicate) *SearchSettings {
	s.smu.Lock()
	defer s.smu.Unlock()
	s.prunes = append(s.prunes, p)
	return s
}

// ClearPrunes removes all prunes.
func (s *SearchSettings) ClearPrunes() *SearchSettings {
	s.smu.Lock()
	defer s.smu.Unlock()
	s.prunes = nil
	return s
}

// ShouldPrune reports whether any prune matches the state. Prunes that panic
// are logged and treated as matching.
func (s *SearchSettings) ShouldPrune(state State) bool {
	s.smu.RLock()
	prunes := s.prunes
	s.smu.RUnlock()
	for _, p := range prunes {
		r := p.TestUnless(state, false)
		if r == nil {
			continue
		}
		if r.Panicked {
			logSevere(r.ErrorMessage())
		}
		return true
	}
	return false
}

// AddGoal adds a goal; the search ends when a state matching a goal is found.
func (s *SearchSettings) AddGoal(p *StatePredicate) *SearchSettings {
	s.smu.Lock()
	defer s.smu.Unlock()
	s.goals = append(s.goals, p)
	return s
}

// ClearGoals removes all goals.
func (s *SearchSettings) ClearGoals() *SearchSettings {
	s.smu.Lock()
	defer s.smu.Unlock()
	s.goals = nil
	return s
}

// Goals returns the current goals.
func (s *SearchSettings) Goals() []*StatePredicate {
	s.smu.RLock()
	defer s.smu.RUnlock()
	return append([]*StatePredicate(nil), s.goals...)
}

// GoalMatched returns the result of a goal matching the state, or nil. Goals
// that panic are logged and ignored.
func (s *SearchSettings) GoalMatched(state State) *PredicateResult {
	for _, p := range s.Goals() {
		r := p.TestUnless(state, false)
		if r == nil {
			continue
		}
		if r.Panicked {
			logSevere(r.ErrorMessage())
			continue
		}
		return r
	}
	return nil
}

// ShouldDeliver reports whether the network settings allow the message.
func (s *SearchSettings) ShouldDeliver(m *MessageEnvelope) bool {
	return s.linkUp(m.From(), m.To())
}

// ResetNetwork reconnects the network.
func (s *SearchSettings) ResetNetwork() *SearchSettings { return s.Reconnect() }

// Clear resets all settings to their defaults.
func (s *SearchSettings) Clear() *SearchSettings {
	s.clearBase()
	s.ClearPrunes()
	s.ClearGoals()
	s.MaxDepth(-1)
	s.OutputFreqSecs(5)
	s.NumThreads(defaultNumThreads())
	return s
}
