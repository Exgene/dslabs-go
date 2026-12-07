package harness

import (
	"fmt"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Workload is a (possibly infinite) sequence of commands, optionally with the
// results expected for them, that a ClientWorker sends.
type Workload interface {
	// NextCommandAndResult returns the next command and its expected result.
	// It panics if the workload has no results.
	NextCommandAndResult(client Address) (Command, Result)
	// NextCommand returns the next command.
	NextCommand(client Address) Command
	HasNext() bool
	HasResults() bool
	Add(command Command)
	AddWithResult(command Command, result Result)
	AddString(command string)
	AddStringWithResult(command, result string)
	// InterRequestDelay is the time a client waits between receiving a result
	// and sending its next command (0 for no delay).
	InterRequestDelay() time.Duration
	Reset()
	// Size is the number of commands in a finite workload (-1 if infinite).
	Size() int
	Infinite() bool
}

// Parser turns command and result strings into a command and its expected
// result. hasResult is false when the workload has no result strings.
type Parser func(command, result string, hasResult bool) (Command, Result, error)

// InfiniteWorkloadBase can be embedded by custom infinite workloads; it
// provides the methods that do not depend on the workload's contents.
type InfiniteWorkloadBase struct{}

// HasNext implements Workload.
func (InfiniteWorkloadBase) HasNext() bool { return true }

// Add implements Workload.
func (InfiniteWorkloadBase) Add(Command) { panic("cannot add to an infinite workload") }

// AddWithResult implements Workload.
func (InfiniteWorkloadBase) AddWithResult(Command, Result) {
	panic("cannot add to an infinite workload")
}

// AddString implements Workload.
func (InfiniteWorkloadBase) AddString(string) { panic("cannot add to an infinite workload") }

// AddStringWithResult implements Workload.
func (InfiniteWorkloadBase) AddStringWithResult(string, string) {
	panic("cannot add to an infinite workload")
}

// Size implements Workload.
func (InfiniteWorkloadBase) Size() int { return -1 }

// Infinite implements Workload.
func (InfiniteWorkloadBase) Infinite() bool { return true }

// InterRequestDelay implements Workload.
func (InfiniteWorkloadBase) InterRequestDelay() time.Duration { return 0 }

/* Replacements */

var replacementToken = regexp.MustCompile(`%(?:r(\d*)|n(\d*)|i(?:-1|\+1)?|a)`)

const alphanumeric = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

// RandomAlphanumeric returns a random alphanumeric string of length n.
func RandomAlphanumeric(n int) string {
	return RandomAlphanumericFrom(nil, n)
}

// RandomAlphanumericFrom is RandomAlphanumeric with an explicit source of
// randomness (nil for the global source).
func RandomAlphanumericFrom(r *rand.Rand, n int) string {
	b := make([]byte, n)
	for i := range b {
		if r == nil {
			b[i] = alphanumeric[rand.IntN(len(alphanumeric))]
		} else {
			b[i] = alphanumeric[r.IntN(len(alphanumeric))]
		}
	}
	return string(b)
}

// RandomASCII returns a random string of n printable ASCII characters.
func RandomASCII(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(32 + rand.IntN(95))
	}
	return string(b)
}

// DoReplacements applies workload string replacements to a command string and
// its result string: %r becomes a random string of 8 characters (%rN: N
// characters), %n a random number from 1 to 100 (%nN: 1 to N), %a the client
// address, %i the value of i, %i-1 one less and %i+1 one more. The same random
// values are used in the command and the result when the same tokens appear.
func DoReplacements(command, result string, hasResult bool, a Address, i int) (string, string) {
	randomness := map[string][]string{}
	cmd := replace(command, a, i, randomness, false)
	if !hasResult {
		return cmd, ""
	}
	return cmd, replace(result, a, i, randomness, true)
}

func replace(s string, a Address, i int, randomness map[string][]string, reuse bool) string {
	var sb strings.Builder
	last := 0
	for _, m := range replacementToken.FindAllStringSubmatchIndex(s, -1) {
		sb.WriteString(s[last:m[0]])
		last = m[1]
		full := s[m[0]:m[1]]
		group := func(g int) string {
			if m[2*g] < 0 {
				return ""
			}
			return s[m[2*g]:m[2*g+1]]
		}
		switch full[1] {
		case 'r', 'n':
			var val string
			if reuse && len(randomness[full]) > 0 {
				val = randomness[full][0]
				randomness[full] = randomness[full][1:]
			} else if full[1] == 'r' {
				n := 8
				if g := group(1); g != "" {
					n, _ = strconv.Atoi(g)
				}
				val = RandomAlphanumeric(n)
			} else {
				bound := 100
				if g := group(2); g != "" {
					bound, _ = strconv.Atoi(g)
				}
				val = strconv.Itoa(rand.IntN(bound) + 1)
			}
			if !reuse {
				randomness[full] = append(randomness[full], val)
			}
			sb.WriteString(val)
		case 'i':
			switch full {
			case "%i-1":
				sb.WriteString(strconv.Itoa(i - 1))
			case "%i+1":
				sb.WriteString(strconv.Itoa(i + 1))
			default:
				sb.WriteString(strconv.Itoa(i))
			}
		case 'a':
			sb.WriteString(a.String())
		}
	}
	sb.WriteString(s[last:])
	return sb.String()
}

/* Standard workload */

type standardWorkload struct {
	commands       []Command
	results        []Result
	commandStrings []string
	resultStrings  []string
	useStrings     bool
	parser         Parser
	numTimes       int
	finite         bool
	doReplacements bool
	i              int
}

func (w *standardWorkload) listSize() int {
	if w.useStrings {
		return len(w.commandStrings)
	}
	return len(w.commands)
}

func (w *standardWorkload) next(a Address) (Command, Result) {
	if !w.HasNext() {
		panic("workload finished")
	}
	index := w.i % w.listSize()
	var command Command
	var result Result
	if !w.useStrings {
		command = w.commands[index]
		if w.HasResults() {
			result = w.results[index]
		}
	} else {
		cs := w.commandStrings[index]
		hasResult := w.HasResults()
		rs := ""
		if hasResult {
			rs = w.resultStrings[index]
		}
		if w.doReplacements {
			cs, rs = DoReplacements(cs, rs, hasResult, a, w.i+1)
		}
		var err error
		command, result, err = w.parser(cs, rs, hasResult)
		if err != nil {
			panic(fmt.Sprintf("could not parse workload command %q (result %q): %v", cs, rs, err))
		}
	}
	w.i++
	return command, result
}

func (w *standardWorkload) NextCommandAndResult(a Address) (Command, Result) {
	if !w.HasResults() {
		panic("workload doesn't contain results")
	}
	return w.next(a)
}

func (w *standardWorkload) NextCommand(a Address) Command {
	c, _ := w.next(a)
	return c
}

func (w *standardWorkload) HasNext() bool {
	return !w.finite || w.i < w.listSize()*w.numTimes
}

func (w *standardWorkload) HasResults() bool {
	if w.useStrings {
		return len(w.commandStrings) == len(w.resultStrings)
	}
	return len(w.commands) == len(w.results)
}

func (w *standardWorkload) checkAddable() {
	if !w.finite || w.numTimes > 1 {
		panic("cannot add to an infinite or repeating workload")
	}
}

func (w *standardWorkload) Add(c Command) {
	if w.useStrings {
		panic("workload has command strings")
	}
	if len(w.commands) > 0 && w.HasResults() {
		panic("workload has results")
	}
	w.checkAddable()
	w.commands = append(w.commands, c)
}

func (w *standardWorkload) AddWithResult(c Command, r Result) {
	if w.useStrings {
		panic("workload has command strings")
	}
	if !w.HasResults() {
		panic("workload does not have results")
	}
	w.checkAddable()
	w.commands = append(w.commands, c)
	w.results = append(w.results, r)
}

func (w *standardWorkload) AddString(c string) {
	if !w.useStrings {
		panic("workload doesn't have command strings")
	}
	if len(w.commandStrings) > 0 && w.HasResults() {
		panic("workload has results")
	}
	w.checkAddable()
	w.commandStrings = append(w.commandStrings, c)
}

func (w *standardWorkload) AddStringWithResult(c, r string) {
	if !w.useStrings {
		panic("workload doesn't have command strings")
	}
	if !w.HasResults() {
		panic("workload does not have results")
	}
	w.checkAddable()
	w.commandStrings = append(w.commandStrings, c)
	w.resultStrings = append(w.resultStrings, r)
}

func (w *standardWorkload) InterRequestDelay() time.Duration { return 0 }

func (w *standardWorkload) Reset() { w.i = 0 }

func (w *standardWorkload) Size() int {
	if !w.finite {
		return -1
	}
	return w.listSize() * w.numTimes
}

func (w *standardWorkload) Infinite() bool { return !w.finite }

// WorkloadBuilder builds standard workloads from commands (and results) or
// from command (and result) strings plus a Parser.
type WorkloadBuilder struct {
	commands       []Command
	results        []Result
	commandStrings []string
	resultStrings  []string
	setCommands    bool
	setResults     bool
	setCmdStrings  bool
	setResStrings  bool
	parser         Parser
	finite         bool
	doReplacements bool
	numTimes       int
}

// NewWorkloadBuilder returns a builder for a finite workload.
func NewWorkloadBuilder() *WorkloadBuilder {
	return &WorkloadBuilder{finite: true, doReplacements: true, numTimes: 1}
}

// Commands sets the workload's commands.
func (b *WorkloadBuilder) Commands(cs ...Command) *WorkloadBuilder {
	b.commands, b.setCommands = append([]Command{}, cs...), true
	return b
}

// Results sets the workload's expected results.
func (b *WorkloadBuilder) Results(rs ...Result) *WorkloadBuilder {
	b.results, b.setResults = append([]Result{}, rs...), true
	return b
}

// CommandStrings sets the workload's command strings (requires a Parser).
func (b *WorkloadBuilder) CommandStrings(cs ...string) *WorkloadBuilder {
	b.commandStrings, b.setCmdStrings = append([]string{}, cs...), true
	return b
}

// ResultStrings sets the workload's expected result strings.
func (b *WorkloadBuilder) ResultStrings(rs ...string) *WorkloadBuilder {
	b.resultStrings, b.setResStrings = append([]string{}, rs...), true
	return b
}

// Parser sets the parser used for command and result strings.
func (b *WorkloadBuilder) Parser(p Parser) *WorkloadBuilder {
	b.parser = p
	return b
}

// NumTimes repeats the workload's commands n times.
func (b *WorkloadBuilder) NumTimes(n int) *WorkloadBuilder {
	b.numTimes = n
	return b
}

// Infinite makes the workload repeat forever.
func (b *WorkloadBuilder) Infinite(infinite bool) *WorkloadBuilder {
	b.finite = !infinite
	return b
}

// DoReplacements enables or disables string replacements (default enabled).
func (b *WorkloadBuilder) DoReplacements(do bool) *WorkloadBuilder {
	b.doReplacements = do
	return b
}

// Build creates the workload.
func (b *WorkloadBuilder) Build() Workload {
	w := &standardWorkload{finite: b.finite, doReplacements: b.doReplacements}
	if !b.finite && ((b.setCommands && len(b.commands) == 0) || (b.setCmdStrings && len(b.commandStrings) == 0)) {
		panic("cannot create empty infinite workload")
	}
	switch {
	case b.setCommands:
		if b.setCmdStrings || b.setResStrings {
			panic("cannot create workload with commands and command strings")
		}
		if b.setResults && len(b.commands) != len(b.results) {
			panic("commands size and results size must match")
		}
		w.commands = b.commands
		w.results = b.results
		if w.results == nil {
			w.results = []Result{}
		}
	case b.setCmdStrings:
		if b.setResults {
			panic("cannot create workload with commands and command strings")
		}
		if b.parser == nil {
			panic("must have parser for command and result strings")
		}
		if b.setResStrings && len(b.commandStrings) != len(b.resultStrings) {
			panic("commands size and results size must match")
		}
		w.useStrings = true
		w.commandStrings = b.commandStrings
		w.resultStrings = b.resultStrings
		if w.resultStrings == nil {
			w.resultStrings = []string{}
		}
		w.parser = b.parser
	default:
		panic("must have commands or command strings")
	}
	w.numTimes = 1
	if b.finite && b.numTimes > 1 {
		w.numTimes = b.numTimes
	}
	return w
}

// EmptyWorkload returns a finite workload with no commands; commands can be
// added later.
func EmptyWorkload() Workload { return NewWorkloadBuilder().Commands().Build() }

// WorkloadOf returns a workload of the given commands without results.
func WorkloadOf(commands ...Command) Workload {
	return NewWorkloadBuilder().Commands(commands...).Build()
}

// WorkloadWithResults returns a workload of commands with expected results.
func WorkloadWithResults(commands []Command, results []Result) Workload {
	return NewWorkloadBuilder().Commands(commands...).Results(results...).Build()
}
