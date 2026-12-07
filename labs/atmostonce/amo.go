// Package atmostonce provides at-most-once semantics for applications.
package atmostonce

import (
	"fmt"

	"github.com/Exgene/dslabs-go/framework"
)

// AMOCommand wraps a command so that it is executed at most once.
type AMOCommand struct {
	// Your code here...
}

// AMOResult wraps the result of an AMOCommand.
type AMOResult struct {
	// Your code here...
}

// AMOApplication wraps an application, executing each AMOCommand at most
// once.
type AMOApplication[T framework.Application] struct {
	application T

	// Your code here...
}

// NewAMOApplication wraps application.
func NewAMOApplication[T framework.Application](application T) *AMOApplication[T] {
	return &AMOApplication[T]{
		application: application,
		// Your code here...
	}
}

// Application returns the wrapped application.
func (a *AMOApplication[T]) Application() T { return a.application }

// Execute implements framework.Application. It only accepts AMOCommands.
func (a *AMOApplication[T]) Execute(command framework.Command) framework.Result {
	amoCommand, ok := command.(AMOCommand)
	if !ok {
		panic(fmt.Sprintf("illegal command %T", command))
	}
	_ = amoCommand

	// Your code here...

	return nil
}

// ExecuteReadOnly executes a read-only command, which need not be an
// AMOCommand.
func (a *AMOApplication[T]) ExecuteReadOnly(command framework.Command) framework.Result {
	if !framework.IsReadOnly(command) {
		panic(fmt.Sprintf("command %T is not read-only", command))
	}
	if _, ok := command.(AMOCommand); ok {
		return a.Execute(command)
	}
	return a.application.Execute(command)
}

// AlreadyExecuted reports whether the command has already been executed.
func (a *AMOApplication[T]) AlreadyExecuted(amoCommand AMOCommand) bool {
	// Your code here...
	return false
}
