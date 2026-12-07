package clientserver

import (
	"context"
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework/harness"
	. "github.com/Exgene/dslabs-go/labs/kvstore/kvstoretest"
)

// Lab 1, part 2: ClientServerPart1Test.

func TestClientServerPart1_01ThrowsException(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Client returns an error when its context is canceled",
		Categories:  harness.RunTest,
		Timeout:     2 * time.Second,
		Points:      5,
	})
	client := tt.RunState.AddClient(harness.Client(1))
	client.SendCommand(Get("FOO"))

	// Should never return a result since the RunState wasn't started.
	ctx, cancel := context.WithTimeout(tt.Ctx(), 500*time.Millisecond)
	defer cancel()
	if r, err := client.GetResult(ctx); err == nil {
		t.Fatalf("GetResult returned %v without an error; it must block until the context is done", r)
	}
}

func TestClientServerPart1_02SingleClient(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Single client basic operations",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      20,
	})
	tt.RunState.AddClientWorker(harness.Client(1), SimpleWorkload())
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestClientServerPart1_03MultiClient(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Multi-client different key appends",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      20,
	})
	numRounds, numClients := 100, 10
	for i := 1; i <= numClients; i++ {
		tt.RunState.AddClientWorker(harness.Client(i), AppendDifferentKeyWorkload(numRounds))
	}
	tt.RunSettings.AddInvariant(harness.ResultsOK)
	tt.RunSystem()
}

func TestClientServerPart1_04MultiClientAppends(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Multi-client same key appends",
		Categories:  harness.RunTest,
		Timeout:     10 * time.Second,
		Points:      30,
	})
	numRounds, numClients := 5, 10
	for i := 1; i <= numClients; i++ {
		tt.RunState.AddClientWorker(harness.Client(i), AppendSameKeyWorkload(numRounds))
	}
	tt.RunSettings.AddInvariant(AppendsLinearizableAll)
	tt.RunSystem()
}

func TestClientServerPart1_05SingleClientFinishesUnreliable(t *testing.T) {
	tt := newTest(t, harness.TestOpts{
		Description: "Single client can finish operations",
		Categories:  harness.RunTest | harness.UnreliableTest,
		Timeout:     30 * time.Second,
		Points:      20,
	})
	tt.RunState.AddClientWorker(harness.Client(1), AppendDifferentKeyWorkload(25))
	tt.RunSettings.NetworkUnreliable(true)
	tt.RunSystem()
}
