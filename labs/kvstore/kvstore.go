// Package kvstore contains the key-value store application used by labs 1–4.
package kvstore

import (
	"fmt"

	"github.com/Exgene/dslabs-go/framework"
)

// KVStoreCommand is implemented by all key-value store commands.
type KVStoreCommand interface {
	isKVStoreCommand()
}

// SingleKeyCommand is implemented by commands that operate on a single key.
type SingleKeyCommand interface {
	KVStoreCommand
	CommandKey() string
}

// Get returns the value of a key.
type Get struct {
	Key string
}

// Put sets the value of a key.
type Put struct {
	Key, Value string
}

// Append appends to the value of a key (treating a missing key as empty)
// and returns the new value.
type Append struct {
	Key, Value string
}

func (Get) isKVStoreCommand()    {}
func (Put) isKVStoreCommand()    {}
func (Append) isKVStoreCommand() {}

// CommandKey implements SingleKeyCommand.
func (g Get) CommandKey() string { return g.Key }

// CommandKey implements SingleKeyCommand.
func (p Put) CommandKey() string { return p.Key }

// CommandKey implements SingleKeyCommand.
func (a Append) CommandKey() string { return a.Key }

// ReadOnly marks Get as a read-only command (see framework.ReadOnlyCommand).
func (Get) ReadOnly() bool { return true }

// KVStoreResult is implemented by all key-value store results.
type KVStoreResult interface {
	isKVStoreResult()
}

// GetResult is the result of a Get of an existing key.
type GetResult struct {
	Value string
}

// KeyNotFound is the result of a Get of a missing key.
type KeyNotFound struct{}

// PutOk is the result of a Put.
type PutOk struct{}

// AppendResult is the result of an Append: the key's new value.
type AppendResult struct {
	Value string
}

func (GetResult) isKVStoreResult()    {}
func (KeyNotFound) isKVStoreResult()  {}
func (PutOk) isKVStoreResult()        {}
func (AppendResult) isKVStoreResult() {}

// KVStore is a key-value store application.
type KVStore struct {
	// Your code here...
}

// NewKVStore creates an empty key-value store.
func NewKVStore() *KVStore {
	return &KVStore{
		// Your code here...
	}
}

// Execute implements framework.Application.
func (s *KVStore) Execute(command framework.Command) framework.Result {
	switch c := command.(type) {
	case Get:
		_ = c
		// Your code here...
		return nil
	case Put:
		_ = c
		// Your code here...
		return nil
	case Append:
		_ = c
		// Your code here...
		return nil
	}
	panic(fmt.Sprintf("illegal command %T", command))
}
