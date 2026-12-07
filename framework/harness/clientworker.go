package harness

import (
	"context"
	"fmt"
	"time"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
)

// interRequestTimer is set by rate-limited client workers between requests.
type interRequestTimer struct{}

// ClientWorker drives a Client with a Workload: it sends the workload's
// commands one at a time, records the results and checks them against the
// expected results.
type ClientWorker struct {
	mon framework.Monitor

	client                   framework.Client
	workload                 Workload `dslabs:"ignore"`
	recordCommandsAndResults bool     `dslabs:"ignore"`

	initialized     bool    `dslabs:"ignore"`
	waitingOnResult bool    `dslabs:"ignore"`
	waitingToSend   bool    `dslabs:"ignore"`
	lastCommand     Command `dslabs:"ignore"`
	expectedResult  Result  `dslabs:"ignore"`

	sentCommands []Command `dslabs:"ignore"`
	results      []Result
	resultsOK    bool   `dslabs:"ignore"`
	mismatch     bool   `dslabs:"ignore"`
	mismatchExp  Result `dslabs:"ignore"`
	mismatchRecv Result `dslabs:"ignore"`

	lastSendTime time.Time             `dslabs:"transient"`
	maxWait      time.Duration         `dslabs:"transient"`
	maxWaitStart time.Time             `dslabs:"transient"`
	hasMaxWait   bool                  `dslabs:"transient"`
	env          framework.Environment `dslabs:"transient"`
}

// NewClientWorker creates a worker for client running a copy of workload.
func NewClientWorker(client framework.Client, workload Workload, recordCommandsAndResults bool) *ClientWorker {
	if client == nil || workload == nil {
		panic("client and workload must be non-nil")
	}
	w := deep.Copy(workload)
	w.Reset()
	return &ClientWorker{
		client:                   client,
		workload:                 w,
		recordCommandsAndResults: recordCommandsAndResults,
		resultsOK:                true,
	}
}

// Address returns the client's address.
func (c *ClientWorker) Address() Address { return c.client.(interface{ Address() Address }).Address() }

// Client returns the wrapped client.
func (c *ClientWorker) Client() framework.Client { return c.client }

// Workload returns the worker's workload.
func (c *ClientWorker) Workload() Workload { return c.workload }

// RecordCommandsAndResults reports whether results are recorded.
func (c *ClientWorker) RecordCommandsAndResults() bool { return c.recordCommandsAndResults }

// Results returns the results received so far.
func (c *ClientWorker) Results() []Result {
	c.mon.Lock()
	defer c.mon.Unlock()
	return append([]Result(nil), c.results...)
}

// SentCommands returns the commands whose results have been received.
func (c *ClientWorker) SentCommands() []Command {
	c.mon.Lock()
	defer c.mon.Unlock()
	return append([]Command(nil), c.sentCommands...)
}

// ResultsOK reports whether every received result matched the expected one.
func (c *ClientWorker) ResultsOK() bool {
	c.mon.Lock()
	defer c.mon.Unlock()
	return c.resultsOK
}

// ExpectedAndReceived returns the first mismatching expected and received
// results, if any.
func (c *ClientWorker) ExpectedAndReceived() (expected, received Result, ok bool) {
	c.mon.Lock()
	defer c.mon.Unlock()
	return c.mismatchExp, c.mismatchRecv, c.mismatch
}

// appendable returns the workload as an AppendableWorkload, panicking if
// commands can't be added to it.
func (c *ClientWorker) appendable() AppendableWorkload {
	w, ok := c.workload.(AppendableWorkload)
	if !ok {
		panic(fmt.Sprintf("cannot add commands to %v's workload (%T)", c.Address(), c.workload))
	}
	return w
}

// AddCommand appends a command to the workload.
func (c *ClientWorker) AddCommand(command Command) {
	c.mon.Lock()
	defer c.mon.Unlock()
	c.appendable().Add(command)
	c.sendNextCommandWhilePossible()
}

// AddCommandWithResult appends a command and its expected result.
func (c *ClientWorker) AddCommandWithResult(command Command, result Result) {
	c.mon.Lock()
	defer c.mon.Unlock()
	c.appendable().AddWithResult(command, result)
	c.sendNextCommandWhilePossible()
}

// AddCommandString appends a command string.
func (c *ClientWorker) AddCommandString(command string) {
	c.mon.Lock()
	defer c.mon.Unlock()
	c.appendable().AddString(command)
	c.sendNextCommandWhilePossible()
}

// AddCommandStringWithResult appends a command string and result string.
func (c *ClientWorker) AddCommandStringWithResult(command, result string) {
	c.mon.Lock()
	defer c.mon.Unlock()
	c.appendable().AddStringWithResult(command, result)
	c.sendNextCommandWhilePossible()
}

// MaxWait returns the longest time this worker has waited for a result and
// when it started waiting, assuming the system stopped at stopTime (or is
// still running if stopTime is zero). ok is false if no command was sent.
func (c *ClientWorker) MaxWait(stopTime time.Time) (wait time.Duration, start time.Time, ok bool) {
	c.mon.Lock()
	defer c.mon.Unlock()
	if stopTime.IsZero() {
		stopTime = time.Now()
	}
	return c.maxWaitAt(stopTime)
}

func (c *ClientWorker) maxWaitAt(ref time.Time) (time.Duration, time.Time, bool) {
	if !c.waitingOnResult || c.lastSendTime.IsZero() {
		return c.maxWait, c.maxWaitStart, c.hasMaxWait
	}
	current := ref.Sub(c.lastSendTime)
	if c.hasMaxWait && c.maxWait >= current {
		return c.maxWait, c.maxWaitStart, true
	}
	return current, c.lastSendTime, true
}

func (c *ClientWorker) sendNextCommandWhilePossible() {
	if !c.initialized {
		return
	}
	for {
		if c.waitingOnResult && c.client.HasResult() {
			result, err := c.client.GetResult(context.Background())
			if err != nil {
				return
			}
			c.maxWait, c.maxWaitStart, c.hasMaxWait = c.maxWaitAt(time.Now())

			if c.recordCommandsAndResults {
				c.sentCommands = append(c.sentCommands, c.lastCommand)
				c.results = append(c.results, result)
			}
			if c.workload.HasResults() && !deep.Equal(c.expectedResult, result) {
				c.resultsOK = false
				if !c.mismatch {
					c.mismatch, c.mismatchExp, c.mismatchRecv = true, c.expectedResult, result
				}
			}
			c.waitingOnResult = false
			c.lastCommand = nil
			c.expectedResult = nil
		}

		if c.waitingOnResult || c.waitingToSend || !c.workload.HasNext() {
			break
		}

		if d := c.workload.InterRequestDelay(); d > 0 {
			if c.env != nil {
				c.env.Set(interRequestTimer{}, c.Address(), d, d)
			} else {
				logSevere("client worker not configured; cannot set inter-request timer")
			}
			c.waitingToSend = true
			break
		}

		c.sendNextCommand()
	}

	if c.done() {
		c.mon.NotifyAll()
	}
}

func (c *ClientWorker) sendNextCommand() {
	if c.workload.HasResults() {
		c.lastCommand, c.expectedResult = c.workload.NextCommandAndResult(c.Address())
	} else {
		c.lastCommand = c.workload.NextCommand(c.Address())
	}
	c.client.SendCommand(c.lastCommand)
	c.waitingToSend = false
	c.waitingOnResult = true
	c.lastSendTime = time.Now()
}

func (c *ClientWorker) done() bool { return !c.waitingOnResult && !c.workload.HasNext() }

// Done reports whether the workload is finished and the last result received.
func (c *ClientWorker) Done() bool {
	c.mon.Lock()
	defer c.mon.Unlock()
	return c.done()
}

// WaitUntilDone blocks until the worker is done or ctx is done.
func (c *ClientWorker) WaitUntilDone(ctx context.Context) error {
	c.mon.Lock()
	defer c.mon.Unlock()
	for !c.done() {
		if err := c.mon.Wait(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (c *ClientWorker) init() {
	c.mon.Lock()
	defer c.mon.Unlock()
	c.initialized = true
	framework.InitNode(c.client)
	c.sendNextCommandWhilePossible()
}

func (c *ClientWorker) deliverMessage(m Message, from, to Address) {
	c.mon.Lock()
	defer c.mon.Unlock()
	framework.DeliverMessage(c.client, m, from, to)
	c.sendNextCommandWhilePossible()
}

func (c *ClientWorker) deliverTimer(t Timer, to Address) {
	c.mon.Lock()
	defer c.mon.Unlock()
	if _, ok := t.(interRequestTimer); ok {
		c.sendNextCommand()
	} else {
		framework.DeliverTimer(c.client, t, to)
	}
	c.sendNextCommandWhilePossible()
}

func (c *ClientWorker) configure(env framework.Environment, s framework.Settings) {
	c.env = env
	framework.Configure(c.client, env, s)
}

func (c *ClientWorker) String() string {
	return "ClientWorker(client=" + deep.String(c.client) + ", results=" + deep.String(c.results) + ")"
}
