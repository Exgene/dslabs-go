// Package framework is a Go port of the DSLabs framework
// (https://github.com/emichael/dslabs). Distributed systems are built from
// Nodes: message-passing state machines with message and timer handlers.
//
// # Defining nodes
//
// A Node is a pointer to a struct that embeds BaseNode and has an Init method:
//
//	type PingServer struct {
//		framework.BaseNode
//		app *PingApplication
//	}
//
//	func NewPingServer(addr framework.Address) *PingServer {
//		return &PingServer{BaseNode: framework.NewBaseNode(addr), app: &PingApplication{}}
//	}
//
//	func (s *PingServer) Init() {}
//
// Message handlers are exported methods named "Handle" followed by the
// message type's name, taking the message and its sender; timer handlers are
// named "On" followed by the timer type's name:
//
//	func (s *PingServer) HandlePingRequest(m PingRequest, sender framework.Address)
//	func (c *PingClient) OnPingTimer(t PingTimer)
//
// Handlers (and Init) run sequentially and must be deterministic; they must
// not block, sleep or start goroutines. All node state must live in the node
// struct (no globals). Messages and timers are deep-copied by the framework
// when they are sent or set, so they may safely share data with node state.
//
// # State, equality and copying
//
// The model checker copies node state with deep.Copy and compares states with
// deep.HashOf, so node state is compared structurally: there is no need to
// write equals/hashCode methods. Fields can be excluded with struct tags; see
// package dslabs/framework/deep.
package framework

import "context"

// Message is any value sent between Nodes. Messages should be plain data
// (structs of values, slices, maps); they are deep-copied on send.
type Message = any

// Timer is any value set by a Node to be redelivered to itself later.
type Timer = any

// Command is an operation on an Application.
type Command = any

// Result is the value returned by executing a Command on an Application.
type Result = any

// ReadOnlyCommand is implemented by commands that may declare themselves
// read-only (they do not modify application state).
type ReadOnlyCommand interface {
	ReadOnly() bool
}

// IsReadOnly reports whether a command declares itself read-only.
func IsReadOnly(c Command) bool {
	r, ok := c.(ReadOnlyCommand)
	return ok && r.ReadOnly()
}

// Application is a deterministic state machine used by Nodes. Execute should
// panic if it cannot handle the command's type.
type Application interface {
	Execute(command Command) Result
}

// Client is a Node that also exposes an interface for sending Commands and
// receiving Results. Clients are "closed-loop": they have at most one
// outstanding command.
//
// Client methods are called concurrently with the client's message and timer
// handlers, so clients must embed Monitor (or otherwise implement sync.Locker)
// and lock it in SendCommand, HasResult and GetResult. The framework holds the
// same lock while running the client's handlers.
type Client interface {
	Node
	// SendCommand sends a command to the system and returns immediately.
	SendCommand(command Command)
	// HasResult reports, without blocking, whether the result of the most
	// recently sent command has been received.
	HasResult() bool
	// GetResult blocks until the result of the most recently sent command is
	// available and returns it. If ctx is cancelled while waiting it must
	// return ctx.Err() (the analogue of Java's InterruptedException).
	GetResult(ctx context.Context) (Result, error)
}
