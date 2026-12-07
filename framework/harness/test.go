package harness

import (
	"context"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
)

// Category classifies a test. Categories are bit flags.
type Category uint

// Test categories.
const (
	// RunTest marks a test that runs the system in real time.
	RunTest Category = 1 << iota
	// SearchTest marks a model-checking test.
	SearchTest
	// UnreliableTest marks a test that runs over an unreliable network.
	UnreliableTest
)

// TestOpts describes a test.
type TestOpts struct {
	// Description is a short human-readable description, printed with the
	// test's result.
	Description string
	// Categories classifies the test (RunTest, SearchTest, UnreliableTest).
	Categories Category
	// Timeout is the time after which the test fails (0 for none). Tests
	// are given their context's cancellation first and are only aborted
	// hard after twice the timeout.
	Timeout time.Duration
	// Points is the test's point value (informational).
	Points int
	// ChecksEnabled turns on determinism checks for the test's searches.
	ChecksEnabled bool
}

// Test wraps a *testing.T with the DSLabs test helpers. Create it with
// NewTest at the top of each test; checks run automatically when the test
// finishes:
//   - all goroutines started with Go are stopped (their context is
//     canceled) and waited for, and the RunState is stopped;
//   - the test fails if a node's handler panicked during a run, or if a run
//     invariant does not hold at the end;
//   - the test fails if a search assertion failed along the way.
type Test struct {
	*testing.T
	opts TestOpts

	ctx    context.Context
	cancel context.CancelFunc

	// RunSettings and SearchSettings are created for run and search tests.
	RunSettings    *RunSettings
	SearchSettings *SearchSettings

	// RunState and InitSearchState are set by the lab's setup helpers.
	RunState        *RunState
	InitSearchState *SearchState

	wg               sync.WaitGroup
	failedSearchTest bool
	searchResults    *SearchResults
}

// NewTest sets up a DSLabs test. It skips the test if its category is
// excluded by the environment.
func NewTest(t *testing.T, opts TestOpts) *Test {
	t.Helper()
	if opts.Categories&RunTest != 0 && excludeRunTests {
		t.Skip("run tests excluded (DSLABS_EXCLUDE_RUN_TESTS)")
	}
	if opts.Categories&SearchTest != 0 && excludeSearchTests {
		t.Skip("search tests excluded (DSLABS_EXCLUDE_SEARCH_TESTS)")
	}

	tt := &Test{T: t, opts: opts}
	// t.Context is canceled when the test ends, just before cleanups run.
	if opts.Timeout > 0 && !timeoutsDisabled {
		tt.ctx, tt.cancel = context.WithTimeout(t.Context(), opts.Timeout)
	} else {
		tt.ctx, tt.cancel = context.WithCancel(t.Context())
	}
	if opts.Categories&RunTest != 0 {
		tt.RunSettings = NewRunSettings()
	}
	if opts.Categories&SearchTest != 0 {
		tt.SearchSettings = NewSearchSettings()
	}
	if opts.ChecksEnabled {
		SetErrorChecksTemporarilyEnabled(true)
	}
	if verbose && opts.Description != "" {
		pts := ""
		if opts.Points > 0 {
			pts = fmt.Sprintf(" (%dpts)", opts.Points)
		}
		fmt.Printf("--------------------------------------------------\n%s: %s%s\n\n", t.Name(), opts.Description, pts)
	}

	start := time.Now()
	done := make(chan struct{})
	if opts.Timeout > 0 && !timeoutsDisabled {
		go func() {
			select {
			case <-done:
			case <-time.After(2*opts.Timeout + 5*time.Second):
				panic(fmt.Sprintf("%s did not finish within twice its timeout (%v); a goroutine is probably "+
					"ignoring context cancellation", t.Name(), opts.Timeout))
			}
		}()
	}

	t.Cleanup(func() {
		defer close(done)
		defer func() {
			if opts.ChecksEnabled {
				SetErrorChecksTemporarilyEnabled(false)
			}
		}()
		timedOut := tt.ctx.Err() == context.DeadlineExceeded
		tt.cancel()
		tt.wg.Wait()
		if tt.RunState != nil {
			tt.RunState.Stop()
		}
		if timedOut {
			t.Errorf("test timed out after %v", opts.Timeout)
		}
		if tt.RunState != nil {
			if tt.RunState.ExceptionThrown() {
				t.Error("Exception(s) thrown by running nodes.")
			}
			if tt.RunSettings != nil {
				if r := tt.RunSettings.InvariantViolated(tt.RunState); r != nil {
					t.Error(r.ErrorMessage())
				}
			}
		}
		if tt.failedSearchTest {
			t.Error("Search test failed.")
		}
		if verbose && opts.Description != "" {
			status := "PASS"
			if t.Failed() {
				status = "FAIL"
			} else if t.Skipped() {
				status = "SKIP"
			}
			fmt.Printf("...%s (%.3fs)\n", status, time.Since(start).Seconds())
		}
	})
	return tt
}

// Ctx returns the test's context, canceled when the test times out or ends.
func (t *Test) Ctx() context.Context { return t.ctx }

// Go starts fn on a goroutine and returns a function that stops it: the
// stop function cancels fn's context and waits for fn to return. Goroutines
// that are still running when the test ends are stopped the same way (like
// Java's startThread with interrupt and join).
func (t *Test) Go(fn func(ctx context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(t.ctx)
	done := make(chan struct{})
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		defer close(done)
		fn(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}

// Sleep sleeps for d or until the test's context is done.
func (t *Test) Sleep(d time.Duration) {
	_ = sleepCtx(t.ctx, d)
}

/* Run test helpers */

// RunSystem runs the RunState with RunSettings until it finishes and stops it.
func (t *Test) RunSystem() {
	t.Helper()
	if err := t.RunState.Run(t.ctx, t.RunSettings); err != nil {
		t.Fatalf("run interrupted: %v", err)
	}
}

// StartSystem starts the RunState in the background with RunSettings.
func (t *Test) StartSystem() { t.RunState.Start(t.RunSettings) }

// StopSystem stops the RunState.
func (t *Test) StopSystem() { t.RunState.Stop() }

// WaitFor waits for the running RunState to finish (see RunState.WaitFor).
func (t *Test) WaitFor() {
	t.Helper()
	if err := t.RunState.WaitFor(t.ctx); err != nil {
		t.Fatalf("wait interrupted: %v", err)
	}
}

// AssertRunInvariantsHold fails the test if a run invariant does not hold.
func (t *Test) AssertRunInvariantsHold() {
	t.Helper()
	if r := t.RunSettings.InvariantViolated(t.RunState); r != nil {
		t.Fatal(r.ErrorMessage())
	}
}

// SendCommandAndCheck sends a command and checks the result it returns.
func (t *Test) SendCommandAndCheck(client framework.Client, command Command, expected Result) {
	t.Helper()
	client.SendCommand(command)
	result, err := client.GetResult(t.ctx)
	if err != nil {
		t.Fatalf("waiting for result of %s: %v", deep.String(command), err)
	}
	t.AssertEqual(expected, result)
}

// AssertMaxWaitTimeLessThan fails the test if any client worker waited
// longer than allowed for a result.
func (t *Test) AssertMaxWaitTimeLessThan(allowed time.Duration) {
	t.Helper()
	stop := t.RunState.StopTime()
	var maxWait time.Duration
	for _, cw := range t.RunState.ClientWorkers() {
		wait, start, ok := cw.MaxWait(stop)
		if !ok {
			continue
		}
		if wait > allowed {
			t.Fatalf("%v waited too long, %d ms (%d ms allowed), started waiting at %s",
				cw.Address(), wait.Milliseconds(), allowed.Milliseconds(), start.Format("2006-01-02 15:04:05.000000"))
		}
		maxWait = max(maxWait, wait)
	}
	fmt.Printf("Maximum client wait time %d ms (%d ms allowed)\n", maxWait.Milliseconds(), allowed.Milliseconds())
}

/* Search test helpers */

// BFS runs a breadth-first search from state with SearchSettings.
func (t *Test) BFS(state *SearchState) { t.Helper(); t.BFSWith(state, t.SearchSettings) }

// BFSWith runs a breadth-first search with the given settings.
func (t *Test) BFSWith(state *SearchState, settings *SearchSettings) {
	t.Helper()
	t.searchResults = BFS(state, settings)
	t.assertEndConditionValid()
}

// DFS runs a random depth-first search from state with SearchSettings.
func (t *Test) DFS(state *SearchState) { t.Helper(); t.DFSWith(state, t.SearchSettings) }

// DFSWith runs a random depth-first search with the given settings.
func (t *Test) DFSWith(state *SearchState, settings *SearchSettings) {
	t.Helper()
	t.searchResults = DFS(state, settings)
	t.assertEndConditionValid()
}

// SearchResults returns the last search's results.
func (t *Test) SearchResults() *SearchResults { return t.searchResults }

// ClearSearchResults forgets the last search's results.
func (t *Test) ClearSearchResults() { t.searchResults = nil }

func (t *Test) assertEndConditionValid() {
	t.Helper()
	r := t.searchResults
	switch r.EndCondition {
	case InvariantViolated:
		HumanReadableTraceEndState(r.InvariantViolatingState()).PrintTraceStderr()
		fmt.Fprintf(os.Stderr, "\n%s\n\n", r.InvariantViolated().ErrorMessage())
		t.Fatal("Invariant violated (see above trace and information).")
	case ExceptionThrown:
		st := r.ExceptionalState()
		HumanReadableTraceEndState(st).PrintTraceStderr()
		fmt.Fprintln(os.Stderr)
		t.Fatalf("Exception thrown by nodes during search (see above trace).\n%v", st.ThrownPanic())
	}
}

// GoalFound reports whether the last search found a goal.
func (t *Test) GoalFound() bool {
	t.requireGoals()
	return t.searchResults.EndCondition == GoalFound
}

// GoalMatchingState returns the state matching a goal in the last search,
// failing the test immediately if none was found.
func (t *Test) GoalMatchingState() *SearchState {
	t.Helper()
	t.requireGoals()
	t.assertGoalFound(true)
	return t.searchResults.GoalMatchingState()
}

// AssertGoalFound records a failure (and continues the test) if the last
// search did not find a goal.
func (t *Test) AssertGoalFound() {
	t.Helper()
	t.requireGoals()
	t.assertGoalFound(false)
}

func (t *Test) requireGoals() {
	if t.searchResults == nil || len(t.searchResults.GoalsSought) == 0 {
		panic("no search with goals has run")
	}
}

func (t *Test) assertGoalFound(endTest bool) {
	t.Helper()
	ec := t.searchResults.EndCondition
	if ec == GoalFound {
		return
	}
	var sb strings.Builder
	sb.WriteString("Could not find state matching")
	goals := t.searchResults.GoalsSought
	if len(goals) == 1 {
		fmt.Fprintf(&sb, " %q", goals[0].Name())
	} else {
		sb.WriteString(" one of the following:")
		for _, g := range goals {
			fmt.Fprintf(&sb, "\n\t- %q", g.Name())
		}
	}
	switch ec {
	case SpaceExhausted:
		sb.WriteString("\nSearch space was exhausted.")
	case TimeExhausted:
		sb.WriteString("\nSearch ran out of time.")
	}
	if endTest {
		t.Fatal(sb.String())
	}
	fmt.Fprintln(os.Stderr, sb.String())
	t.failTestAndContinue()
}

// AssertSpaceExhausted records a failure (and continues the test) if the
// last search did not exhaust the state space.
func (t *Test) AssertSpaceExhausted() {
	t.Helper()
	if t.searchResults.EndCondition == SpaceExhausted {
		return
	}
	fmt.Fprintln(os.Stderr, "Could not exhaust search space, ran out of time.")
	t.failTestAndContinue()
}

func (t *Test) failTestAndContinue() {
	fmt.Fprintln(os.Stderr, "Search test failed. Continuing to run the rest of the test...")
	fmt.Fprintln(os.Stderr)
	t.failedSearchTest = true
}

/* Utilities */

// AssertEqual fails the test if expected and actual are not deeply equal.
func (t *Test) AssertEqual(expected, actual any) {
	t.Helper()
	if !deep.Equal(expected, actual) {
		t.Fatalf("expected %s, got %s", deep.String(expected), deep.String(actual))
	}
}

// AssertTrue fails the test with msg if cond is false.
func (t *Test) AssertTrue(cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Fatalf(format, args...)
	}
}

// NodesSize returns the approximate memory size of the RunState's nodes.
func (t *Test) NodesSize() int64 {
	var total int64
	for _, a := range t.RunState.Addresses() {
		e := t.RunState.entry(a)
		if e.kind == kindClientWorker {
			total += deep.Size(e.cw.Client())
		} else {
			total += deep.Size(e.node)
		}
	}
	return total
}

// ReadableSize formats a size in bytes, e.g. "1.5 MB".
func ReadableSize(size int64) string {
	if size == 0 {
		return "0 B"
	}
	prefix := ""
	if size < 0 {
		prefix, size = "-", -size
	}
	units := []string{"B", "kB", "MB", "GB", "TB"}
	g := int(math.Log10(float64(size)) / math.Log10(1024))
	v := float64(size) / math.Pow(1024, float64(g))
	s := fmt.Sprintf("%.1f", v)
	s = strings.TrimSuffix(s, ".0")
	return prefix + s + " " + units[g]
}

/* Addresses */

// Client returns the address of the i-th client, "client<i>".
func Client(i int) Address { return framework.LocalAddress(fmt.Sprintf("client%d", i)) }

// Server returns the address of the i-th server, "server<i>".
func Server(i int) Address { return framework.LocalAddress(fmt.Sprintf("server%d", i)) }
