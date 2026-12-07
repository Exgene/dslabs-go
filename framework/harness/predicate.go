package harness

import (
	"fmt"
	"reflect"
	"runtime/debug"
	"strings"

	"github.com/Exgene/dslabs-go/framework/deep"
)

// PredicateFunc evaluates a predicate on a state, returning its value and an
// optional detail message.
type PredicateFunc func(s State) (bool, string)

// StatePredicate is a named predicate over system states, used as invariants,
// goals and prunes.
type StatePredicate struct {
	name string
	fn   PredicateFunc
}

// Name returns the predicate's name.
func (p *StatePredicate) Name() string { return p.name }

func (p *StatePredicate) String() string { return p.name }

// PredicateWithMessage creates a predicate whose function also returns a
// detail message explaining its value.
func PredicateWithMessage(name string, fn PredicateFunc) *StatePredicate {
	if fn == nil {
		panic("nil predicate function")
	}
	return &StatePredicate{name: name, fn: fn}
}

// Predicate creates a predicate from a boolean function.
func Predicate(name string, fn func(s State) bool) *StatePredicate {
	return PredicateWithMessage(name, func(s State) (bool, string) { return fn(s), "" })
}

// ResultsPredicateWithMessage creates a predicate over the lists of results
// received by every client worker.
func ResultsPredicateWithMessage(name string, fn func(results [][]Result) (bool, string)) *StatePredicate {
	return PredicateWithMessage(name, func(s State) (bool, string) {
		return fn(resultLists(s))
	})
}

// ResultsPredicate creates a predicate over the lists of results received by
// every client worker.
func ResultsPredicate(name string, fn func(results [][]Result) bool) *StatePredicate {
	return ResultsPredicateWithMessage(name, func(rs [][]Result) (bool, string) { return fn(rs), "" })
}

func resultLists(s State) [][]Result {
	var out [][]Result
	for _, a := range s.ClientWorkerAddresses() {
		out = append(out, s.ClientWorker(a).Results())
	}
	return out
}

// Quantifier says whether a per-client predicate must hold for all clients or
// for at least one.
type Quantifier int

// Quantifiers.
const (
	Any Quantifier = iota
	All
)

// ResultPredicateWithMessage applies fn to each client worker's results,
// combined with the given quantifier.
func ResultPredicateWithMessage(name string, fn func(results []Result) (bool, string), q Quantifier) *StatePredicate {
	return ResultsPredicateWithMessage(name, func(rs [][]Result) (bool, string) {
		for _, r := range rs {
			ok, msg := fn(r)
			if q == All && !ok {
				return false, msg
			}
			if q == Any && ok {
				return true, msg
			}
		}
		return q == All, ""
	})
}

// ResultPredicate applies fn to each client worker's results, combined with
// the given quantifier.
func ResultPredicate(name string, fn func(results []Result) bool, q Quantifier) *StatePredicate {
	return ResultPredicateWithMessage(name, func(r []Result) (bool, string) { return fn(r), "" }, q)
}

// ClientResultPredicate applies fn to one client worker's results.
func ClientResultPredicate(name string, client Address, fn func(results []Result) (bool, string)) *StatePredicate {
	return PredicateWithMessage(name, func(s State) (bool, string) {
		return fn(s.ClientWorker(client).Results())
	})
}

/* Standard predicates */

// ResultsOK holds if every client worker received the expected results.
var ResultsOK = PredicateWithMessage("Clients got expected results", func(s State) (bool, string) {
	for _, c := range s.ClientWorkers() {
		if !c.ResultsOK() {
			exp, recv, ok := c.ExpectedAndReceived()
			if !ok {
				return false, fmt.Sprintf("%v got an unexpected result", c.Address())
			}
			return false, fmt.Sprintf("%v got %s, expected %s", c.Address(), deep.String(recv), deep.String(exp))
		}
	}
	return true, ""
})

// NoneDecided holds if no client worker has received a result.
var NoneDecided = ResultPredicate("No results returned", func(rs []Result) bool { return len(rs) == 0 }, All)

// ClientsDone holds if every client worker's workload is finished.
var ClientsDone = Predicate("All clients' workloads finished", func(s State) bool { return s.ClientWorkersDone() })

// ClientDone holds if the given client worker's workload is finished.
func ClientDone(client Address) *StatePredicate {
	return Predicate(fmt.Sprintf("%v's workload finished", client), func(s State) bool {
		return s.ClientWorker(client).Done()
	})
}

// ClientHasResults holds if the given client worker has received exactly n
// results.
func ClientHasResults(client Address, n int) *StatePredicate {
	return Predicate(fmt.Sprintf("%v received %d results", client, n), func(s State) bool {
		return len(s.ClientWorker(client).Results()) == n
	})
}

// AllResultsSame holds if every client worker received the same results.
var AllResultsSame = ResultsPredicateWithMessage("All clients' results are the same", func(rs [][]Result) (bool, string) {
	for i := 1; i < len(rs); i++ {
		if !deep.Equal(rs[0], rs[i]) {
			return false, fmt.Sprintf("%s does not match %s", deep.String(rs[0]), deep.String(rs[i]))
		}
	}
	return true, ""
})

func resultsMatch(expected []Result, q Quantifier) *StatePredicate {
	er := append([]Result(nil), expected...)
	name := "All clients' results prefix of: " + deep.String(er)
	if q == Any {
		name = "Any client's results prefix of: " + deep.String(er)
	}
	return ResultPredicate(name, func(r []Result) bool {
		return len(r) <= len(er) && deep.Equal(r, er[:len(r)])
	}, q)
}

// AllResultsMatch holds if every client's results are a prefix of expected.
func AllResultsMatch(expected ...Result) *StatePredicate { return resultsMatch(expected, All) }

// AnyResultsMatch holds if some client's results are a prefix of expected.
func AnyResultsMatch(expected ...Result) *StatePredicate { return resultsMatch(expected, Any) }

// ContainsEnvelopeMatching holds if the network contains a message envelope
// satisfying fn.
func ContainsEnvelopeMatching(name string, fn func(e *MessageEnvelope) bool) *StatePredicate {
	return Predicate("Network contains message satisfying: "+name, func(s State) bool {
		for _, e := range s.Network() {
			if fn(e) {
				return true
			}
		}
		return false
	})
}

// ContainsMessageMatching holds if the network contains a message satisfying
// fn.
func ContainsMessageMatching(name string, fn func(m Message) bool) *StatePredicate {
	return ContainsEnvelopeMatching(name, func(e *MessageEnvelope) bool { return fn(e.Message()) })
}

// ResultsHaveType holds if every result received by the client worker has the
// same dynamic type as example.
func ResultsHaveType(client Address, example Result) *StatePredicate {
	t := reflect.TypeOf(example)
	return ClientResultPredicate(fmt.Sprintf("All results for %v have type %v", client, t), client,
		func(rs []Result) (bool, string) {
			for _, r := range rs {
				if reflect.TypeOf(r) != t {
					return false, ""
				}
			}
			return true, ""
		})
}

/* Combinators */

// Negate returns the negation of p.
func (p *StatePredicate) Negate() *StatePredicate {
	name := "¬(" + p.name + ")"
	if strings.HasPrefix(p.name, "¬(") && strings.HasSuffix(p.name, ")") {
		name = strings.TrimSuffix(strings.TrimPrefix(p.name, "¬("), ")")
	}
	return PredicateWithMessage(name, func(s State) (bool, string) {
		v, m := p.fn(s)
		return !v, m
	})
}

// And returns the conjunction of p and o.
func (p *StatePredicate) And(o *StatePredicate) *StatePredicate {
	return PredicateWithMessage(fmt.Sprintf("(%s) ∧ (%s)", p.name, o.name), func(s State) (bool, string) {
		v1, m1 := p.fn(s)
		if !v1 {
			return v1, m1
		}
		v2, m2 := o.fn(s)
		if !v2 {
			return v2, m2
		}
		return true, joinDetails(m1, m2, "and")
	})
}

// Or returns the disjunction of p and o.
func (p *StatePredicate) Or(o *StatePredicate) *StatePredicate {
	return PredicateWithMessage(fmt.Sprintf("(%s) ∨ (%s)", p.name, o.name), func(s State) (bool, string) {
		v1, m1 := p.fn(s)
		if v1 {
			return v1, m1
		}
		v2, m2 := o.fn(s)
		if v2 {
			return v2, m2
		}
		return false, joinDetails(m1, m2, "or")
	})
}

// Implies returns the predicate p → o.
func (p *StatePredicate) Implies(o *StatePredicate) *StatePredicate {
	return PredicateWithMessage(fmt.Sprintf("(%s) → (%s)", p.name, o.name), p.Negate().Or(o).fn)
}

func joinDetails(a, b, conj string) string {
	if a == "" && b == "" {
		return ""
	}
	return fmt.Sprintf("(%s) %s (%s)", a, conj, b)
}

/* Evaluation */

// PredicateResult is the result of evaluating a predicate on a state. Since
// predicates call user code, they may panic; the panic is captured.
type PredicateResult struct {
	Predicate *StatePredicate
	// Value is the predicate's value (meaningless if Panicked).
	Value bool
	// Detail is the predicate's detail message, if any.
	Detail string
	// Panicked reports whether evaluating the predicate panicked.
	Panicked bool
	// Recovered is the recovered panic value and Stack its stack trace.
	Recovered any
	Stack     []byte
}

// ErrorMessage returns a full message explaining the result.
func (r *PredicateResult) ErrorMessage() string {
	var sb strings.Builder
	name := r.Predicate.name
	if len(name) > 100 {
		name = name[:100] + "..."
	}
	if r.Panicked {
		fmt.Fprintf(&sb, "Panic while evaluating %q: %v\n%s", name, r.Recovered, r.Stack)
		return sb.String()
	}
	if r.Value {
		fmt.Fprintf(&sb, "State matches %q", name)
	} else {
		fmt.Fprintf(&sb, "State violates %q", name)
	}
	if r.Detail != "" {
		sb.WriteString("\nError info: " + r.Detail)
	}
	return sb.String()
}

func (p *StatePredicate) eval(s State) (v bool, detail string, panicked bool, rec any, stack []byte) {
	defer func() {
		if x := recover(); x != nil {
			panicked, rec, stack = true, x, debug.Stack()
		}
	}()
	v, detail = p.fn(s)
	return
}

// Test evaluates the predicate on a state.
func (p *StatePredicate) Test(s State) *PredicateResult {
	v, d, panicked, rec, stack := p.eval(s)
	return &PredicateResult{Predicate: p, Value: v, Detail: d, Panicked: panicked, Recovered: rec, Stack: stack}
}

// TestUnless evaluates the predicate and returns nil if its value equals
// normal (and it did not panic); otherwise it returns the result.
func (p *StatePredicate) TestUnless(s State, normal bool) *PredicateResult {
	v, d, panicked, rec, stack := p.eval(s)
	if !panicked && v == normal {
		return nil
	}
	return &PredicateResult{Predicate: p, Value: v, Detail: d, Panicked: panicked, Recovered: rec, Stack: stack}
}
