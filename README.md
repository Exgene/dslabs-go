# DSLabs in Go

A Go port of [DSLabs](https://github.com/emichael/dslabs), the distributed
systems labs from the University of Washington. It includes the labs and
their test suites. It also includes the framework that runs them: a
real-time runner and an exhaustive and randomized model checker.

Lab 0 (ping-pong) is complete and serves as a worked example. Labs 1–4 are
templates: every place you need to write code is marked
`// Your code here...`. The tests are ports of the Java test suites, with
the same names, point values, timeouts and model-checking searches.

Requires Go 1.24 or newer. The module path is
`github.com/Exgene/dslabs-go`, so packages are imported as, for example,
`github.com/Exgene/dslabs-go/framework`.

## Labs

| Lab | Part | What you build | Package | Run with |
| --- | ---- | -------------- | ------- | -------- |
| 0 | — | Ping-pong (complete example) | `labs/pingpong` | `make lab0` |
| 1 | 1 | Key-value store application | `labs/kvstore` | `make lab1 PART=1` |
| 1 | 2 | Exactly-once RPC | `labs/clientserver` | `make lab1 PART=2` |
| 1 | 3 | At-most-once wrapper (`AMOApplication`) | `labs/atmostonce` + `labs/clientserver` | `make lab1 PART=3` |
| 2 | 1 | View server | `labs/primarybackup` | `make lab2 PART=1` |
| 2 | 2 | Primary-backup replication | `labs/primarybackup` | `make lab2 PART=2` |
| 3 | — | Multi-Paxos | `labs/paxos` | `make lab3` |
| 4 | 1 | Shard master | `labs/shardmaster` | `make lab4 PART=1` |
| 4 | 2 | Sharded key-value store | `labs/shardkv` | `make lab4 PART=2` |
| 4 | 3 | Cross-group transactions (`TransactionalKVStore`) | `labs/shardkv` + `labs/kvstore` | `make lab4 PART=3` |

Later labs build on earlier ones in the same way as the Java DSLabs.
Lab 1's KVStore and AMOApplication are reused everywhere. Lab 3's Paxos runs
the ShardMaster in lab 4, and your lab 4 replica groups should run Paxos as a
sub-node.

You can also run tests directly with `go test`. For example:

```sh
go test ./labs/paxos/                                  # all of lab 3
go test -run 'TestPaxos0[1-5]' ./labs/paxos/           # tests 1-5
go test -run 'TestClientServerPart2_' ./labs/clientserver/
go test -v -run TestPaxos20BasicSearch ./labs/paxos/   # one test, verbose
```

Quote `-run` patterns in zsh, because the shell would otherwise expand
brackets such as `[12]`. Most labs need a longer `-timeout` than the
default 10 minutes; the Makefile uses 30m.

## Writing your solution

Nodes are structs that embed `framework.BaseNode` and are created with
`framework.NewBaseNode(addr)`. Clients also embed `framework.Monitor`.

```go
type MyServer struct {
	framework.BaseNode
	app *atmostonce.AMOApplication[framework.Application]
	// ...
}

func (s *MyServer) Init() { /* send initial messages, set timers */ }

// Called for each Request message. The name is "Handle" + the type name.
func (s *MyServer) HandleRequest(m Request, sender framework.Address) { ... }

// Called when a ClientTimer fires. The name is "On" + the type name.
func (s *MyServer) OnClientTimer(t ClientTimer) { ... }
```

Rules that differ from the Java version:

- **Handlers are found by reflection and must be exported.** A message of
  type `Request` (or `request`) is delivered to `HandleRequest(m Request,
  sender framework.Address)`. A timer of type `PingTimer` is delivered to
  `OnPingTimer(t PingTimer)`. If a handler is missing, the framework logs
  a SEVERE message and drops the message.
- **Messages, timers, commands and results are values** (plain structs), not
  pointers. They are deep-copied when sent, so they must not share mutable
  state with the sender.
- **Locking.** The framework locks the root node, if it implements
  `sync.Locker`, around `Init` and every handler. Clients embed
  `framework.Monitor`, which is that lock. Client methods called by the
  tests (`SendCommand`, `HasResult`, `GetResult`) must lock it themselves:
  `c.Lock(); defer c.Unlock()`. `GetResult` waits with
  `c.Wait(ctx)` and handlers wake it with `c.NotifyAll()`.
- **Nodes must be deterministic and copyable.** The model checker copies,
  hashes and compares node state with `framework/deep`. Use
  `framework.Set[T]` for sets, avoid goroutines, channels and wall-clock
  time inside nodes, and don't rely on map iteration order for anything
  that affects state or messages. Use `framework.SortedItems(s)` or
  `slices.Sorted(s.All())` when order matters.
- **Struct tags** control what the checker sees:
  - `dslabs:"ignore"`: not compared or hashed, but still copied.
  - `dslabs:"transient"`: not copied either.
  - `dslabs:"hide"`: not shown in traces.
  - `dslabs:"omitempty"`: hidden from traces when empty.
- **Don't panic in stubs.** A panic outside a handler aborts the whole
  `go test` binary. Inside handlers, panics are caught and reported as test
  failures.
- **Sub-nodes** (lab 4). Create a node at
  `framework.NewSubAddress(parent.Address(), "paxos")`, register it with
  `AddSubNode`, then call its `Init`. Talk to it with
  `HandleMessageLocally`, and have it reach its parent the same way.
- **Logging.** `framework.Logger()` returns a `log/slog` logger whose level
  follows `DSLABS_LOG_LEVEL`, e.g.
  `framework.Logger().Debug("elected", "node", s.Address(), "ballot", b)`.
  `framework.SetLogger` replaces it.

## Test options

These are set with environment variables. For example, `DSLABS_SINGLE_THREADED=true make lab3`.

| Variable | Effect |
| -------- | ------ |
| `DSLABS_VERBOSE=false` | Suppress search progress output |
| `DSLABS_SINGLE_THREADED=true` | Run nodes and searches on one goroutine |
| `DSLABS_DO_CHECKS=true` | Check that handlers are deterministic and idempotent during searches |
| `DSLABS_TIMEOUTS_DISABLED=true` | Disable per-test timeouts (for debugging) |
| `DSLABS_EXCLUDE_RUN_TESTS=true` | Skip run (real-time) tests |
| `DSLABS_EXCLUDE_SEARCH_TESTS=true` | Skip search (model-checking) tests |
| `DSLABS_LOG_LEVEL=FINEST` | Framework log level (default `WARNING`) |
| `DSLABS_SEARCH_MEMORY_MB=1536` | Heap size above which breadth-first search stores its frontier compactly. The frontier is then rebuilt by replay, which is slower but bounds memory. Raise it on machines with more RAM. |

When a search finds an invariant violation, the test prints a minimized
trace of the messages and timers that led to it, together with the final
state.

Use `go test -race` to catch data races in client code. It is too slow for
the long search tests.

## Layout

```
framework/          Node, Address, Monitor, Set, logging
framework/deep/     Deep copy, hashing, equality and printing of node state
framework/harness/  RunState, SearchState, BFS/DFS, workloads, predicates, Test helper
labs/...            One package per lab part (see the table above)
labs/kvstore/kvstoretest/  Workloads and predicates shared by the KV-store labs
```

## Differences from the Java DSLabs

These are not ported:

- The visual debugger.
- Saving and replaying traces (`--save-trace`, `--replay-traces`).
- The grading scripts and the `run-tests.py` options. Use `go test` flags
  and the environment variables above instead.

Test names are `Test<Suite><NN><Name>`, or `Test<Suite>Part<P>_<NN><Name>`
for suites with parts. They keep the Java numbering, so the handout's
`-t`/`-n` numbers translate directly to `-run` patterns.
