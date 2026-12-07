// Package shardmaster is part 1 of lab 4: the application that assigns
// shards to replica groups.
package shardmaster

import (
	"fmt"

	"github.com/Exgene/dslabs-go/framework"
)

// InitialConfigNum is the number of the first configuration.
const InitialConfigNum = 0

// ShardMasterCommand is implemented by all ShardMaster commands.
type ShardMasterCommand interface {
	isShardMasterCommand()
}

// Join adds a replica group with the given servers.
type Join struct {
	GroupID int
	Servers framework.Set[framework.Address]
}

// Leave removes a replica group.
type Leave struct {
	GroupID int
}

// Move assigns a shard to a replica group.
type Move struct {
	GroupID  int
	ShardNum int
}

// Query asks for a configuration (the latest if ConfigNum is -1 or larger
// than the latest configuration's number).
type Query struct {
	ConfigNum int
}

func (Join) isShardMasterCommand()  {}
func (Leave) isShardMasterCommand() {}
func (Move) isShardMasterCommand()  {}
func (Query) isShardMasterCommand() {}

// ReadOnly marks Query as a read-only command (see
// framework.ReadOnlyCommand).
func (Query) ReadOnly() bool { return true }

// ShardMasterResult is implemented by all ShardMaster results.
type ShardMasterResult interface {
	isShardMasterResult()
}

// Ok is returned for successful Join, Leave and Move commands.
type Ok struct{}

// Error is returned for invalid commands, and for queries when there is no
// configuration yet.
type Error struct{}

// GroupInfo describes a replica group in a configuration: its members and
// the shards assigned to it.
type GroupInfo struct {
	Servers framework.Set[framework.Address]
	Shards  framework.Set[int]
}

// ShardConfig is a numbered configuration mapping group IDs to groups.
type ShardConfig struct {
	ConfigNum int
	GroupInfo map[int]GroupInfo
}

func (Ok) isShardMasterResult()          {}
func (Error) isShardMasterResult()       {}
func (ShardConfig) isShardMasterResult() {}

// ShardMaster is the application that assigns shards (numbered 1 to
// numShards) to replica groups.
type ShardMaster struct {
	numShards int

	// Your code here...
}

// NewShardMaster creates a ShardMaster for the given number of shards.
func NewShardMaster(numShards int) *ShardMaster {
	return &ShardMaster{
		numShards: numShards,
		// Your code here...
	}
}

// Execute implements framework.Application.
func (sm *ShardMaster) Execute(command framework.Command) framework.Result {
	switch c := command.(type) {
	case Join:
		_ = c
		// Your code here...
		return nil
	case Leave:
		_ = c
		// Your code here...
		return nil
	case Move:
		_ = c
		// Your code here...
		return nil
	case Query:
		_ = c
		// Your code here...
		return nil
	}
	panic(fmt.Sprintf("illegal command %T", command))
}
