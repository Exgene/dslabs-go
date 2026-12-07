package primarybackup

import (
	"context"

	"github.com/Exgene/dslabs-go/framework"
)

// PBClient sends commands to the current primary.
type PBClient struct {
	framework.BaseNode
	framework.Monitor

	viewServer framework.Address

	// Your code here...
}

// NewPBClient creates a client that uses the given view server.
func NewPBClient(address, viewServer framework.Address) *PBClient {
	return &PBClient{BaseNode: framework.NewBaseNode(address), viewServer: viewServer}
}

// Init implements framework.Node.
func (c *PBClient) Init() {
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Client Methods
 * -----------------------------------------------------------------------*/

// SendCommand implements framework.Client.
func (c *PBClient) SendCommand(command framework.Command) {
	c.Lock()
	defer c.Unlock()
	// Your code here...
}

// HasResult implements framework.Client.
func (c *PBClient) HasResult() bool {
	c.Lock()
	defer c.Unlock()
	// Your code here...
	return false
}

// GetResult implements framework.Client. It blocks until the result is
// available, returning ctx.Err() if ctx is done first.
func (c *PBClient) GetResult(ctx context.Context) (framework.Result, error) {
	c.Lock()
	defer c.Unlock()
	// Your code here...
	return nil, nil
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandleReply handles a Reply from a server.
func (c *PBClient) HandleReply(m Reply, sender framework.Address) {
	// Your code here...
}

// HandleViewReply handles a ViewReply from the view server.
func (c *PBClient) HandleViewReply(m ViewReply, sender framework.Address) {
	// Your code here...
}

// Your code here...

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// OnClientTimer handles a ClientTimer.
func (c *PBClient) OnClientTimer(t ClientTimer) {
	// Your code here...
}
