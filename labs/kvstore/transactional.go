package kvstore

import "github.com/Exgene/dslabs-go/framework"

// Transaction is a simple, single-round transaction (i.e., a transaction
// whose read and write sets are known a priori).
type Transaction interface {
	KVStoreCommand
	ReadSet() framework.Set[string]
	WriteSet() framework.Set[string]
	// KeySet is the union of the read and write sets.
	KeySet() framework.Set[string]
	// Run takes a map that holds the keys and values of all keys in the
	// read and write sets that currently have values, writes the resulting
	// values to the keys in the write set (potentially deleting keys), and
	// returns the result.
	Run(db map[string]string) KVStoreResult
	// ReadOnly reports whether the write set is empty.
	ReadOnly() bool
}

// MultiGet reads several keys atomically.
type MultiGet struct {
	Keys framework.Set[string]
}

// MultiPut writes several keys atomically.
type MultiPut struct {
	Values map[string]string
}

// Swap swaps the values of two keys atomically.
type Swap struct {
	Key1, Key2 string
}

func (MultiGet) isKVStoreCommand() {}
func (MultiPut) isKVStoreCommand() {}
func (Swap) isKVStoreCommand()     {}

// ReadSet implements Transaction.
func (t MultiGet) ReadSet() framework.Set[string] { return t.Keys.Clone() }

// WriteSet implements Transaction.
func (t MultiGet) WriteSet() framework.Set[string] { return framework.NewSet[string]() }

// KeySet implements Transaction.
func (t MultiGet) KeySet() framework.Set[string] { return t.ReadSet().Union(t.WriteSet()) }

// ReadOnly implements Transaction.
func (t MultiGet) ReadOnly() bool { return true }

// Run implements Transaction.
func (t MultiGet) Run(db map[string]string) KVStoreResult {
	result := map[string]string{}
	for key := range t.Keys {
		if v, ok := db[key]; ok {
			result[key] = v
		} else {
			result[key] = MultiGetKeyNotFound
		}
	}
	return MultiGetResult{Values: result}
}

// ReadSet implements Transaction.
func (t MultiPut) ReadSet() framework.Set[string] { return framework.NewSet[string]() }

// WriteSet implements Transaction.
func (t MultiPut) WriteSet() framework.Set[string] {
	s := framework.NewSet[string]()
	for k := range t.Values {
		s.Add(k)
	}
	return s
}

// KeySet implements Transaction.
func (t MultiPut) KeySet() framework.Set[string] { return t.ReadSet().Union(t.WriteSet()) }

// ReadOnly implements Transaction.
func (t MultiPut) ReadOnly() bool { return len(t.Values) == 0 }

// Run implements Transaction.
func (t MultiPut) Run(db map[string]string) KVStoreResult {
	for k, v := range t.Values {
		db[k] = v
	}
	return MultiPutOk{}
}

// ReadSet implements Transaction.
func (t Swap) ReadSet() framework.Set[string] { return framework.NewSet(t.Key1, t.Key2) }

// WriteSet implements Transaction.
func (t Swap) WriteSet() framework.Set[string] { return t.ReadSet() }

// KeySet implements Transaction.
func (t Swap) KeySet() framework.Set[string] { return t.ReadSet() }

// ReadOnly implements Transaction.
func (t Swap) ReadOnly() bool { return false }

// Run implements Transaction.
func (t Swap) Run(db map[string]string) KVStoreResult {
	v1, k1e := db[t.Key1]
	v2, k2e := db[t.Key2]
	if k2e {
		db[t.Key1] = v2
	} else {
		delete(db, t.Key1)
	}
	if k1e {
		db[t.Key2] = v1
	} else {
		delete(db, t.Key2)
	}
	return SwapOk{}
}

// MultiGetKeyNotFound is the value MultiGet returns for missing keys.
const MultiGetKeyNotFound = "KeyNotFound"

// MultiGetResult is the result of a MultiGet.
type MultiGetResult struct {
	Values map[string]string
}

// MultiPutOk is the result of a MultiPut.
type MultiPutOk struct{}

// SwapOk is the result of a Swap.
type SwapOk struct{}

func (MultiGetResult) isKVStoreResult() {}
func (MultiPutOk) isKVStoreResult()     {}
func (SwapOk) isKVStoreResult()         {}

// TransactionalKVStore is a KVStore that also executes Transactions.
type TransactionalKVStore struct {
	KVStore

	// Your code here...
}

// NewTransactionalKVStore creates an empty transactional key-value store.
func NewTransactionalKVStore() *TransactionalKVStore {
	return &TransactionalKVStore{KVStore: *NewKVStore()}
}

// Execute implements framework.Application.
func (s *TransactionalKVStore) Execute(command framework.Command) framework.Result {
	if t, ok := command.(Transaction); ok {
		_ = t
		// Your code here...
	}
	return s.KVStore.Execute(command)
}
