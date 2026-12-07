package clientserver

import (
	"context"

	"github.com/Exgene/dslabs-go/framework"
)

// SimpleClient sends requests to a single server and returns responses.
//
// See the documentation of framework.Client and framework.Node for important
// implementation notes.
type SimpleClient struct {
	framework.BaseNode
	framework.Monitor

	serverAddress framework.Address

	// Your code here...
}

// NewSimpleClient creates a client that talks to the given server.
func NewSimpleClient(address, serverAddress framework.Address) *SimpleClient {
	return &SimpleClient{BaseNode: framework.NewBaseNode(address), serverAddress: serverAddress}
}

// Init implements framework.Node.
func (c *SimpleClient) Init() {
	// No initialization necessary
}

/* -------------------------------------------------------------------------
 *  Client Methods
 * -----------------------------------------------------------------------*/

// SendCommand implements framework.Client.
func (c *SimpleClient) SendCommand(command framework.Command) {
	c.Lock()
	defer c.Unlock()
	// Your code here...
}

// HasResult implements framework.Client.
func (c *SimpleClient) HasResult() bool {
	c.Lock()
	defer c.Unlock()
	// Your code here...
	return false
}

// GetResult implements framework.Client. It blocks until the result is
// available, returning ctx.Err() if ctx is done first.
func (c *SimpleClient) GetResult(ctx context.Context) (framework.Result, error) {
	c.Lock()
	defer c.Unlock()
	// Your code here...
	return nil, nil
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandleReply handles a Reply from the server.
func (c *SimpleClient) HandleReply(m Reply, sender framework.Address) {
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// OnClientTimer handles a ClientTimer.
func (c *SimpleClient) OnClientTimer(t ClientTimer) {
	// Your code here...
}
