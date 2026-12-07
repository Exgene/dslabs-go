package kvstoretest

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/harness"
	"github.com/Exgene/dslabs-go/labs/kvstore"
)

/* TransactionalKVStore command and result constructors */

// MultiGet returns a MultiGet of the given keys.
func MultiGet(keys ...any) kvstore.MultiGet {
	s := framework.NewSet[string]()
	for _, k := range keys {
		s.Add(fmt.Sprint(k))
	}
	return kvstore.MultiGet{Keys: s}
}

func pairs(kvs []any) map[string]string {
	if len(kvs) == 0 || len(kvs)%2 != 0 {
		panic("expected a non-empty list of key-value pairs")
	}
	m := map[string]string{}
	for i := 0; i < len(kvs); i += 2 {
		m[fmt.Sprint(kvs[i])] = fmt.Sprint(kvs[i+1])
	}
	return m
}

// MultiPut returns a MultiPut of alternating keys and values.
func MultiPut(keysAndValues ...any) kvstore.MultiPut {
	return kvstore.MultiPut{Values: pairs(keysAndValues)}
}

// MultiPutMap returns a MultiPut of the given values.
func MultiPutMap(values map[string]string) kvstore.MultiPut {
	return kvstore.MultiPut{Values: clone(values)}
}

// Swap returns a Swap of two keys.
func Swap(key1, key2 any) kvstore.Swap {
	return kvstore.Swap{Key1: fmt.Sprint(key1), Key2: fmt.Sprint(key2)}
}

// MultiGetResult returns a MultiGetResult of alternating keys and values.
func MultiGetResult(keysAndValues ...any) kvstore.MultiGetResult {
	return kvstore.MultiGetResult{Values: pairs(keysAndValues)}
}

// MultiGetResultMap returns a MultiGetResult of the given values.
func MultiGetResultMap(values map[string]string) kvstore.MultiGetResult {
	return kvstore.MultiGetResult{Values: clone(values)}
}

func MultiPutOk() kvstore.MultiPutOk { return kvstore.MultiPutOk{} }
func SwapOk() kvstore.SwapOk         { return kvstore.SwapOk{} }

func clone(m map[string]string) map[string]string {
	c := make(map[string]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// parseTransaction parses "MULTIGET:k1:k2...", "MULTIPUT:k1:v1:k2:v2..."
// and "SWAP:k1:k2" command strings.
func parseTransaction(_ []string, c, r string, hasResult bool) (harness.Command, harness.Result, error) {
	split := strings.SplitN(c, ":", 2)
	if len(split) == 1 {
		return nil, nil, fmt.Errorf("could not parse command %q", c)
	}
	var command harness.Command
	var result harness.Result
	switch split[0] {
	case "MULTIGET":
		keys := strings.Split(split[1], ":")
		args := make([]any, len(keys))
		for i, k := range keys {
			args[i] = k
		}
		command = MultiGet(args...)
		if hasResult {
			values := strings.Split(r, ":")
			if len(keys) != len(values) {
				return nil, nil, fmt.Errorf("MULTIGET result %q does not match keys", r)
			}
			rp := map[string]string{}
			for i := range keys {
				rp[keys[i]] = values[i]
			}
			result = kvstore.MultiGetResult{Values: rp}
		}
	case "MULTIPUT":
		parts := strings.Split(split[1], ":")
		if len(parts)%2 != 0 {
			return nil, nil, fmt.Errorf("MULTIPUT needs key-value pairs")
		}
		args := make([]any, len(parts))
		for i, p := range parts {
			args[i] = p
		}
		command = MultiPut(args...)
		if hasResult && r == OK {
			result = MultiPutOk()
		}
	case "SWAP":
		keys := strings.SplitN(split[1], ":", 2)
		if len(keys) != 2 {
			return nil, nil, fmt.Errorf("SWAP needs two keys")
		}
		command = Swap(keys[0], keys[1])
		if hasResult && r == OK {
			result = SwapOk()
		}
	default:
		return nil, nil, fmt.Errorf("unknown command %q", c)
	}
	return command, result, nil
}

// TransactionalBuilder returns a workload builder whose parser also accepts
// transactions. (The KVStore parser accepts them too; this name mirrors
// TransactionalKVStoreWorkload.builder() in the Java framework.)
func TransactionalBuilder() *harness.WorkloadBuilder { return Builder() }

/* TransactionalKVStore-specific workloads */

// TransactionalSimpleWorkload exercises every transaction type.
func TransactionalSimpleWorkload() harness.Workload {
	return Builder().
		Commands(
			MultiPut("key1-1", "foo1", "key1-2", "foo2"),
			MultiGet("key1-1", "key1-2"),
			Append("key1-1", "bar1"),
			Append("key1-2", "bar2"),
			MultiGet("key1-1", "key1-2"),
			Swap("key1-1", "key1-2"),
			MultiGet("key1-1", "key1-2"),
			Put("key2-1", "baz1"),
			Put("key2-2", "baz2"),
			MultiGet("key2-1", "key2-2"),
			MultiGet("key1-1", "key2-1", "key3-1")).
		Results(
			MultiPutOk(),
			MultiGetResult("key1-1", "foo1", "key1-2", "foo2"),
			AppendResult("foo1bar1"),
			AppendResult("foo2bar2"),
			MultiGetResult("key1-1", "foo1bar1", "key1-2", "foo2bar2"),
			SwapOk(),
			MultiGetResult("key1-1", "foo2bar2", "key1-2", "foo1bar1"),
			PutOk(),
			PutOk(),
			MultiGetResult("key2-1", "baz1", "key2-2", "baz2"),
			MultiGetResult("key1-1", "foo2bar2", "key2-1", "baz1", "key3-1", kvstore.MultiGetKeyNotFound)).
		Build()
}

// TransactionalPutGetWorkload does a MultiPut and a MultiGet.
func TransactionalPutGetWorkload() harness.Workload {
	return Builder().
		Commands(MultiPut("key1", "foo1", "key2", "foo2"), MultiGet("key1", "key2")).
		Results(MultiPutOk(), MultiGetResult("key1", "foo1", "key2", "foo2")).
		Build()
}

type transactionalDifferentKeysInfiniteWorkload struct {
	harness.InfiniteWorkloadBase
	Rand       *rand.Rand
	NumShards  int
	ShardNums  []int
	Data       map[string]string
	LastWasGet bool
}

func (w *transactionalDifferentKeysInfiniteWorkload) NextCommandAndResult(a framework.Address) (harness.Command, harness.Result) {
	// Randomly choose the key set
	w.Rand.Shuffle(len(w.ShardNums), func(i, j int) { w.ShardNums[i], w.ShardNums[j] = w.ShardNums[j], w.ShardNums[i] })
	numKeys := w.Rand.IntN(w.NumShards) + 1
	var keys []string
	for i := 0; i < numKeys; i++ {
		keys = append(keys, fmt.Sprintf("key-%v-%d", a, w.ShardNums[i]))
	}

	if w.LastWasGet {
		puts := map[string]string{}
		for _, k := range keys {
			puts[k] = harness.RandomAlphanumericFrom(w.Rand, 8)
		}
		for k, v := range puts {
			w.Data[k] = v
		}
		w.LastWasGet = false
		return MultiPutMap(puts), MultiPutOk()
	}
	values := map[string]string{}
	args := make([]any, len(keys))
	for i, k := range keys {
		args[i] = k
		if v, ok := w.Data[k]; ok {
			values[k] = v
		} else {
			values[k] = kvstore.MultiGetKeyNotFound
		}
	}
	w.LastWasGet = true
	return MultiGet(args...), MultiGetResultMap(values)
}

func (w *transactionalDifferentKeysInfiniteWorkload) NextCommand(a framework.Address) harness.Command {
	c, _ := w.NextCommandAndResult(a)
	return c
}

func (w *transactionalDifferentKeysInfiniteWorkload) HasResults() bool { return true }

func (w *transactionalDifferentKeysInfiniteWorkload) Reset() {
	clear(w.Data)
	w.LastWasGet = true
}

func (w *transactionalDifferentKeysInfiniteWorkload) InterRequestDelay() time.Duration { return 0 }

// TransactionalDifferentKeysInfiniteWorkload alternates MultiPuts of random
// values to random sets of per-client keys (one per shard) with MultiGets of
// random key sets.
func TransactionalDifferentKeysInfiniteWorkload(numShards int) harness.Workload {
	shardNums := make([]int, numShards)
	for i := range shardNums {
		shardNums[i] = i + 1
	}
	return &transactionalDifferentKeysInfiniteWorkload{
		Rand:       rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		NumShards:  numShards,
		ShardNums:  shardNums,
		Data:       map[string]string{},
		LastWasGet: true,
	}
}

/* TransactionalKVStore-specific predicates */

// MultiGetsMatch holds if every MultiGet result has the same value for all
// keys.
var MultiGetsMatch = harness.ResultsPredicateWithMessage("Multi-get returns same values for all keys",
	func(rs [][]harness.Result) (bool, string) {
		for _, r := range rs {
			for _, result := range r {
				mgr, ok := result.(kvstore.MultiGetResult)
				if !ok {
					continue
				}
				distinct := map[string]bool{}
				for _, v := range mgr.Values {
					distinct[v] = true
				}
				if len(distinct) != 1 {
					return false, fmt.Sprintf("%v has multiple distinct values", mgr)
				}
			}
		}
		return true, ""
	})
