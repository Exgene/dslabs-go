// Package harness is the Go port of the DSLabs testing framework: it runs
// systems of Nodes in real time (RunState), model checks them by exploring
// their state space (SearchState with breadth-first and random depth-first
// search), and provides workloads, predicates and test helpers.
//
// Global behaviour is configured with environment variables:
//
//	DSLABS_VERBOSE=false            suppress search status output (default true)
//	DSLABS_SINGLE_THREADED=true     run nodes and searches on a single goroutine
//	DSLABS_DO_CHECKS=true           check that handlers are deterministic and idempotent
//	DSLABS_TIMEOUTS_DISABLED=true   disable per-test timeouts (useful when debugging)
//	DSLABS_EXCLUDE_RUN_TESTS=true   skip run tests
//	DSLABS_EXCLUDE_SEARCH_TESTS=true skip search (model checking) tests
//	DSLABS_LOG_LEVEL=FINEST         framework log level (default WARNING)
//	DSLABS_SEARCH_MEMORY_MB=1536    heap size above which breadth-first search
//	                                stores its frontier compactly (default 1536)
package harness

import (
	"os"
	"strconv"
	"sync/atomic"

	"github.com/Exgene/dslabs-go/framework"
)

func envInt(name string, def int) int {
	v, err := strconv.Atoi(os.Getenv(name))
	if err != nil || v <= 0 {
		return def
	}
	return v
}

func envBool(name string, def bool) bool {
	v, ok := os.LookupEnv(name)
	if !ok {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

var (
	verbose            = envBool("DSLABS_VERBOSE", true)
	singleThreaded     = envBool("DSLABS_SINGLE_THREADED", false)
	doChecks           = envBool("DSLABS_DO_CHECKS", false)
	timeoutsDisabled   = envBool("DSLABS_TIMEOUTS_DISABLED", false)
	excludeRunTests    = envBool("DSLABS_EXCLUDE_RUN_TESTS", false)
	excludeSearchTests = envBool("DSLABS_EXCLUDE_SEARCH_TESTS", false)
	searchMemoryBytes  = uint64(envInt("DSLABS_SEARCH_MEMORY_MB", 1536)) << 20

	errorChecksTemporarilyEnabled atomic.Bool
)

// Verbose reports whether verbose output is enabled.
func Verbose() bool { return verbose }

// SingleThreadedDefault reports whether tests run single-threaded by default.
func SingleThreadedDefault() bool { return singleThreaded }

func doAllChecks() bool   { return doChecks }
func doErrorChecks() bool { return doChecks || errorChecksTemporarilyEnabled.Load() }

// SetErrorChecksTemporarilyEnabled turns determinism checks on or off.
func SetErrorChecksTemporarilyEnabled(b bool) { errorChecksTemporarilyEnabled.Store(b) }

func logSevere(msg string) { framework.Logf(framework.LevelSevere, "%s", msg) }
