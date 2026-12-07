package paxos

import (
	"context"

	"github.com/Exgene/dslabs-go/framework"
)

// PaxosClient sends commands to a Paxos group.
type PaxosClient struct {
	framework.BaseNode
	framework.Monitor

	servers []framework.Address

	// Your code here...
}

// NewPaxosClient creates a client that talks to the given servers.
func NewPaxosClient(address framework.Address, servers []framework.Address) *PaxosClient {
	return &PaxosClient{BaseNode: framework.NewBaseNode(address), servers: servers}
}

// Init implements framework.Node.
func (c *PaxosClient) Init() {
	// No need to initialize
}

/* -------------------------------------------------------------------------
 *  Client Methods
 * -----------------------------------------------------------------------*/

// SendCommand implements framework.Client.
func (c *PaxosClient) SendCommand(operation framework.Command) {
	c.Lock()
	defer c.Unlock()
	// Your code here...
}

// HasResult implements framework.Client.
func (c *PaxosClient) HasResult() bool {
	c.Lock()
	defer c.Unlock()
	// Your code here...
	return false
}

// GetResult implements framework.Client. It blocks until the result is
// available, returning ctx.Err() if ctx is done first.
func (c *PaxosClient) GetResult(ctx context.Context) (framework.Result, error) {
	c.Lock()
	defer c.Unlock()
	// Your code here...
	return nil, nil
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandlePaxosReply handles a PaxosReply from a server.
func (c *PaxosClient) HandlePaxosReply(m PaxosReply, sender framework.Address) {
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// OnClientTimer handles a ClientTimer.
func (c *PaxosClient) OnClientTimer(t ClientTimer) {
	// Your code here...
}
