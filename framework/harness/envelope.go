package harness

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
)

// Address, Message, etc. are re-exported for convenience in tests.
type (
	Address = framework.Address
	Message = framework.Message
	Timer   = framework.Timer
	Command = framework.Command
	Result  = framework.Result
)

// Event is either a message to deliver (*MessageEnvelope) or a timer to fire
// (*TimerEnvelope).
type Event interface {
	// LocationRootAddress is the root address of the node the event is
	// delivered to.
	LocationRootAddress() Address
	IsMessage() bool
	IsTimer() bool
	String() string
	hashKey() deep.Hash
}

var addrHashes sync.Map // Address -> deep.Hash

func addrHash(a Address) deep.Hash {
	if h, ok := addrHashes.Load(a); ok {
		return h.(deep.Hash)
	}
	h := deep.HashOf(a)
	addrHashes.Store(a, h)
	return h
}

// MessageEnvelope is a message in the network together with its sender and
// destination. Envelopes are immutable and compared structurally.
type MessageEnvelope struct {
	from, to Address
	message  Message
	hash     deep.Hash
}

// NewMessageEnvelope creates an envelope. The message is not copied.
func NewMessageEnvelope(from, to Address, message Message) *MessageEnvelope {
	return &MessageEnvelope{
		from:    from,
		to:      to,
		message: message,
		hash:    deep.Combine(addrHash(from), addrHash(to), deep.HashOf(message)),
	}
}

// From returns the sender's address.
func (m *MessageEnvelope) From() Address { return m.from }

// To returns the destination address.
func (m *MessageEnvelope) To() Address { return m.to }

// Message returns the message.
func (m *MessageEnvelope) Message() Message { return m.message }

// Equal reports whether two envelopes are structurally equal.
func (m *MessageEnvelope) Equal(o *MessageEnvelope) bool { return o != nil && m.hash == o.hash }

// LocationRootAddress implements Event.
func (m *MessageEnvelope) LocationRootAddress() Address { return m.to.RootAddress() }

// IsMessage implements Event.
func (m *MessageEnvelope) IsMessage() bool { return true }

// IsTimer implements Event.
func (m *MessageEnvelope) IsTimer() bool { return false }

func (m *MessageEnvelope) hashKey() deep.Hash { return m.hash }

func (m *MessageEnvelope) String() string {
	return fmt.Sprintf("Message(%v -> %v, %s)", m.from, m.to, deep.String(m.message))
}

// TimerEnvelope is a timer set by a node, with its destination and duration.
// Equality considers the destination, timer and duration bounds only.
type TimerEnvelope struct {
	to                   Address
	timer                Timer
	minLength, maxLength time.Duration
	length               time.Duration
	startTime            time.Time
	hash                 deep.Hash
}

// NewTimerEnvelope creates a timer envelope whose actual length is chosen
// uniformly at random in [minLength, maxLength].
func NewTimerEnvelope(to Address, timer Timer, minLength, maxLength time.Duration) *TimerEnvelope {
	if minLength > maxLength {
		panic("minimum timer length greater than maximum timer length")
	}
	length := minLength
	if maxLength > minLength {
		length = minLength + time.Duration(rand.Int64N(int64(maxLength-minLength)+1))
	}
	return &TimerEnvelope{
		to:        to,
		timer:     timer,
		minLength: minLength,
		maxLength: maxLength,
		length:    length,
		startTime: time.Now(),
		hash: deep.Combine(addrHash(to), deep.HashOf(timer),
			deep.Hash{uint64(minLength), uint64(maxLength)}),
	}
}

// To returns the timer's destination.
func (t *TimerEnvelope) To() Address { return t.to }

// Timer returns the timer.
func (t *TimerEnvelope) Timer() Timer { return t.timer }

// MinLength returns the minimum timer duration.
func (t *TimerEnvelope) MinLength() time.Duration { return t.minLength }

// MaxLength returns the maximum timer duration.
func (t *TimerEnvelope) MaxLength() time.Duration { return t.maxLength }

// EndTime returns when the timer fires (in real time).
func (t *TimerEnvelope) EndTime() time.Time { return t.startTime.Add(t.length) }

// TimeRemaining returns the time until the timer fires.
func (t *TimerEnvelope) TimeRemaining() time.Duration { return time.Until(t.EndTime()) }

// IsDue reports whether the timer should fire now.
func (t *TimerEnvelope) IsDue() bool { return t.TimeRemaining() <= 0 }

// Equal reports whether two timer envelopes are structurally equal.
func (t *TimerEnvelope) Equal(o *TimerEnvelope) bool { return o != nil && t.hash == o.hash }

// LocationRootAddress implements Event.
func (t *TimerEnvelope) LocationRootAddress() Address { return t.to.RootAddress() }

// IsMessage implements Event.
func (t *TimerEnvelope) IsMessage() bool { return false }

// IsTimer implements Event.
func (t *TimerEnvelope) IsTimer() bool { return true }

func (t *TimerEnvelope) hashKey() deep.Hash { return t.hash }

func (t *TimerEnvelope) String() string {
	return fmt.Sprintf("Timer(-> %v, %s)", t.to, deep.String(t.timer))
}
