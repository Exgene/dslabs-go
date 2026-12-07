package shardkv

import (
	"context"

	"github.com/Exgene/dslabs-go/framework"
)

// ShardStoreClient sends commands to the sharded store.
type ShardStoreClient struct {
	ShardStoreNode
	framework.Monitor

	// Your code here...
}

// NewShardStoreClient creates a client.
func NewShardStoreClient(address framework.Address, shardMasters []framework.Address, numShards int) *ShardStoreClient {
	return &ShardStoreClient{ShardStoreNode: newShardStoreNode(address, shardMasters, numShards)}
}

// Init implements framework.Node.
func (c *ShardStoreClient) Init() {
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Client Methods
 * -----------------------------------------------------------------------*/

// SendCommand implements framework.Client.
func (c *ShardStoreClient) SendCommand(command framework.Command) {
	c.Lock()
	defer c.Unlock()
	// Your code here...
}

// HasResult implements framework.Client.
func (c *ShardStoreClient) HasResult() bool {
	c.Lock()
	defer c.Unlock()
	// Your code here...
	return false
}

// GetResult implements framework.Client. It blocks until the result is
// available, returning ctx.Err() if ctx is done first.
func (c *ShardStoreClient) GetResult(ctx context.Context) (framework.Result, error) {
	c.Lock()
	defer c.Unlock()
	// Your code here...
	return nil, nil
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandleShardStoreReply handles a ShardStoreReply from a server.
func (c *ShardStoreClient) HandleShardStoreReply(m ShardStoreReply, sender framework.Address) {
	// Your code here...
}

// Your code here...

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// OnClientTimer handles a ClientTimer.
func (c *ShardStoreClient) OnClientTimer(t ClientTimer) {
	// Your code here...
}
