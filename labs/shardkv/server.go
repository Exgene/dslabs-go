package shardkv

import "github.com/Exgene/dslabs-go/framework"

// ShardStoreServer is a member of a replica group that stores some of the
// shards.
type ShardStoreServer struct {
	ShardStoreNode

	group   []framework.Address
	groupID int

	// Your code here...
}

// NewShardStoreServer creates a server in replica group groupID, whose
// members are group.
func NewShardStoreServer(address framework.Address, shardMasters []framework.Address, numShards int,
	group []framework.Address, groupID int) *ShardStoreServer {
	s := &ShardStoreServer{
		ShardStoreNode: newShardStoreNode(address, shardMasters, numShards),
		group:          group,
		groupID:        groupID,
	}
	// Your code here...
	return s
}

// Init implements framework.Node.
func (s *ShardStoreServer) Init() {
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandleShardStoreRequest handles a ShardStoreRequest from a client.
func (s *ShardStoreServer) HandleShardStoreRequest(m ShardStoreRequest, sender framework.Address) {
	// Your code here...
}

// Your code here...

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// Your code here...

/* -------------------------------------------------------------------------
 *  Utils
 * -----------------------------------------------------------------------*/

// Your code here...
