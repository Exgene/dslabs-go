// Package kvstoretest provides workloads and predicates for testing systems
// that run the key-value store (KVStore and TransactionalKVStore).
package kvstoretest

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/harness"
	"github.com/Exgene/dslabs-go/labs/kvstore"
)

// Result strings used in workloads.
const (
	OK          = "Ok"
	KeyNotFound = "KeyNotFound"
)

// Command and result constructors.
func Get(key any) kvstore.Get { return kvstore.Get{Key: fmt.Sprint(key)} }
func Put(key, value any) kvstore.Put {
	return kvstore.Put{Key: fmt.Sprint(key), Value: fmt.Sprint(value)}
}
func Append(key, value any) kvstore.Append {
	return kvstore.Append{Key: fmt.Sprint(key), Value: fmt.Sprint(value)}
}
func GetResult(value any) kvstore.GetResult  { return kvstore.GetResult{Value: fmt.Sprint(value)} }
func KeyNotFoundResult() kvstore.KeyNotFound { return kvstore.KeyNotFound{} }
func PutOk() kvstore.PutOk                   { return kvstore.PutOk{} }
func AppendResult(value any) kvstore.AppendResult {
	return kvstore.AppendResult{Value: fmt.Sprint(value)}
}

// Parse parses a command string ("GET:key", "PUT:key:value",
// "APPEND:key:value") and, if hasResult, its result string.
func Parse(c, r string, hasResult bool) (harness.Command, harness.Result, error) {
	split := strings.SplitN(c, ":", 3)
	var command harness.Command
	var result harness.Result
	switch split[0] {
	case "GET":
		if len(split) == 1 {
			return nil, nil, fmt.Errorf("GET needs a key")
		}
		key := split[1]
		if len(split) == 3 {
			key = split[1] + split[2]
		}
		command = Get(key)
		if hasResult {
			if r == KeyNotFound {
				result = KeyNotFoundResult()
			} else {
				result = GetResult(r)
			}
		}
	case "PUT":
		if len(split) != 3 {
			return nil, nil, fmt.Errorf("PUT needs a key and value")
		}
		command = Put(split[1], split[2])
		if hasResult && r == OK {
			result = PutOk()
		}
	case "APPEND":
		if len(split) != 3 {
			return nil, nil, fmt.Errorf("APPEND needs a key and value")
		}
		command = Append(split[1], split[2])
		if hasResult {
			result = AppendResult(r)
		}
	default:
		return parseTransaction(split, c, r, hasResult)
	}
	return command, result, nil
}

// Builder returns a workload builder using the KVStore parser.
func Builder() *harness.WorkloadBuilder {
	return harness.NewWorkloadBuilder().Parser(Parse)
}

// EmptyWorkload returns an empty KVStore workload.
func EmptyWorkload() harness.Workload { return Builder().Commands().Build() }

// Workload returns a workload of command strings without results.
func Workload(commandStrings ...string) harness.Workload {
	return Builder().CommandStrings(commandStrings...).Build()
}

/* KVStore-specific workloads */

// SimpleWorkload exercises every KVStore operation.
func SimpleWorkload() harness.Workload {
	return Builder().
		Commands(
			Put("key1", "v1a"),
			Get("key1"),
			Put("key2", "v2a"),
			Get("key2"),
			Put("key1", "v1b"),
			Get("key1"),
			Append("key3", "v3a"),
			Put("key3", "v3b"),
			Append("key3", "v3c"),
			Append("key3", "v3d"),
			Append("key4", "v4"),
			Append("key4", "v4"),
			Get("key4"),
			Get("key5")).
		Results(
			PutOk(),
			GetResult("v1a"),
			PutOk(),
			GetResult("v2a"),
			PutOk(),
			GetResult("v1b"),
			AppendResult("v3a"),
			PutOk(),
			AppendResult("v3bv3c"),
			AppendResult("v3bv3cv3d"),
			AppendResult("v4"),
			AppendResult("v4v4"),
			GetResult("v4v4"),
			KeyNotFoundResult()).
		Build()
}

// PutAppendGetWorkload puts, appends to and gets one key.
func PutAppendGetWorkload() harness.Workload {
	return Builder().
		Commands(Put("foo", "bar"), Append("foo", "baz"), Get("foo")).
		Results(PutOk(), AppendResult("barbaz"), GetResult("barbaz")).
		Build()
}

// AppendAppendGet appends twice to one key and gets it.
func AppendAppendGet() harness.Workload {
	return Builder().
		Commands(Append("foo", "bar"), Append("foo", "bar"), Get("foo")).
		Results(AppendResult("bar"), AppendResult("barbar"), GetResult("barbar")).
		Build()
}

// PutGetWorkload puts and gets one key.
func PutGetWorkload() harness.Workload {
	return Builder().Commands(Put("foo", "bar"), Get("foo")).Results(PutOk(), GetResult("bar")).Build()
}

// PutWorkload puts one key.
func PutWorkload() harness.Workload {
	return Builder().Commands(Put("foo", "bar")).Results(PutOk()).Build()
}

// AppendDifferentKeyWorkload has each client append 0, 1, ... to its own key.
func AppendDifferentKeyWorkload(numRounds int) harness.Workload {
	var workload, results []string
	for i := range numRounds {
		workload = append(workload, fmt.Sprintf("APPEND:KEY-%%a:%d", i))
		prev := ""
		if i > 0 {
			prev = results[i-1]
		}
		results = append(results, fmt.Sprintf("%s%d", prev, i))
	}
	return Builder().CommandStrings(workload...).ResultStrings(results...).Build()
}

// AppendSameKeyWorkload has each client append to the key "foo".
func AppendSameKeyWorkload(numRounds int) harness.Workload {
	return Builder().CommandStrings("APPEND:foo:%a,%i").NumTimes(numRounds).Build()
}

type differentKeysInfiniteWorkload struct {
	harness.InfiniteWorkloadBase
	Rand       *rand.Rand
	Data       map[string]string
	LastWasGet bool
	LastPutKey string
	Delay      time.Duration
}

func (w *differentKeysInfiniteWorkload) NextCommandAndResult(a framework.Address) (harness.Command, harness.Result) {
	if w.LastWasGet {
		w.LastPutKey = fmt.Sprintf("%v-%d", a, w.Rand.IntN(5)+1)
		v := harness.RandomAlphanumericFrom(w.Rand, 8)
		w.Data[w.LastPutKey] = v
		w.LastWasGet = false
		return Put(w.LastPutKey, v), PutOk()
	}
	w.LastWasGet = true
	return Get(w.LastPutKey), GetResult(w.Data[w.LastPutKey])
}

func (w *differentKeysInfiniteWorkload) NextCommand(a framework.Address) harness.Command {
	c, _ := w.NextCommandAndResult(a)
	return c
}

func (w *differentKeysInfiniteWorkload) HasResults() bool { return true }

func (w *differentKeysInfiniteWorkload) Reset() {
	clear(w.Data)
	w.LastWasGet = true
	w.LastPutKey = ""
}

func (w *differentKeysInfiniteWorkload) InterRequestDelay() time.Duration { return w.Delay }

var _ harness.Workload = (*differentKeysInfiniteWorkload)(nil)

// DifferentKeysInfiniteWorkload alternates puts of random values to random
// per-client keys with gets of those keys, waiting delay between requests.
func DifferentKeysInfiniteWorkload(delay time.Duration) harness.Workload {
	return &differentKeysInfiniteWorkload{
		Rand:       rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		Data:       map[string]string{},
		LastWasGet: true,
		Delay:      delay,
	}
}

/* KVStore-specific predicates */

func appendsLinearizableInternal(clientWorkers []framework.Address) *harness.StatePredicate {
	return harness.PredicateWithMessage("Sequence of appends to the same key is linearizable",
		func(s harness.State) (bool, string) {
			addrs := clientWorkers
			if addrs == nil {
				addrs = s.ClientWorkerAddresses()
			}
			var all []string
			for _, a := range addrs {
				cw := s.ClientWorker(a)
				cs, rs := cw.SentCommands(), cw.Results()
				for i := 0; i < len(cs) && i < len(rs); i++ {
					ap, ok := cs[i].(kvstore.Append)
					if !ok {
						panic("client workers have non-Append commands")
					}
					ar, ok := rs[i].(kvstore.AppendResult)
					if !ok || !strings.HasSuffix(ar.Value, ap.Value) {
						return false, fmt.Sprintf("%v got %v as result for %v", a, rs[i], cs[i])
					}
					all = append(all, ar.Value)
				}
			}
			sort.SliceStable(all, func(i, j int) bool { return len(all[i]) < len(all[j]) })
			for i := 0; i+1 < len(all); i++ {
				if !strings.HasPrefix(all[i+1], all[i]) || all[i+1] == all[i] {
					return false, fmt.Sprintf("%v is inconsistent with %v", AppendResult(all[i]), AppendResult(all[i+1]))
				}
			}
			return true, ""
		})
}

// AppendsLinearizable holds if the results the given clients got from
// appending to the same key are linearizable. Assumes appended values are
// non-empty.
func AppendsLinearizable(clientWorkers ...framework.Address) *harness.StatePredicate {
	return appendsLinearizableInternal(append([]framework.Address{}, clientWorkers...))
}

// AppendsLinearizableAll is AppendsLinearizable for all client workers.
var AppendsLinearizableAll = appendsLinearizableInternal(nil)
