package harness

import (
	"strings"

	"github.com/Exgene/dslabs-go/framework/deep"
)

// timerQueue is the abstract timer queue of a single node used in search. In
// an asynchronous system, the only restriction on timer delivery is: if a node
// sets timers t1, t2 in that order and t2.min >= t1.max, then t1 must be
// delivered before t2.
//
// Queues are immutable once shared between states; clone before mutating.
type timerQueue struct {
	timers []*TimerEnvelope
	hash   deep.Hash
}

func newTimerQueue() *timerQueue {
	q := &timerQueue{}
	q.rehash()
	return q
}

func (q *timerQueue) clone() *timerQueue {
	return &timerQueue{timers: append([]*TimerEnvelope(nil), q.timers...), hash: q.hash}
}

func (q *timerQueue) rehash() {
	hs := make([]deep.Hash, len(q.timers))
	for i, t := range q.timers {
		hs[i] = t.hash
	}
	q.hash = deep.Combine(hs...)
}

func (q *timerQueue) add(t *TimerEnvelope) {
	q.timers = append(q.timers, t)
	q.rehash()
}

func (q *timerQueue) remove(t *TimerEnvelope) {
	for i, te := range q.timers {
		if te.hash == t.hash {
			q.timers = append(q.timers[:i:i], q.timers[i+1:]...)
			q.rehash()
			return
		}
	}
}

// deliverable returns the timers that may fire next.
func (q *timerQueue) deliverable() []*TimerEnvelope {
	var out []*TimerEnvelope
	var minMax int64
	haveMin := false
	for _, t := range q.timers {
		if haveMin && int64(t.minLength) >= minMax {
			continue
		}
		out = append(out, t)
		if !haveMin || int64(t.maxLength) < minMax {
			minMax = int64(t.maxLength)
			haveMin = true
		}
	}
	return out
}

func (q *timerQueue) isDeliverable(t *TimerEnvelope) bool {
	for _, te := range q.timers {
		if te.hash == t.hash {
			return true
		}
		if t.minLength >= te.maxLength {
			return false
		}
	}
	return false
}

func (q *timerQueue) String() string {
	parts := make([]string, len(q.timers))
	for i, t := range q.timers {
		parts[i] = t.String()
	}
	return "[" + strings.Join(parts, ", ") + "]"
}
