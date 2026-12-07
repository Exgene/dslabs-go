// Package shardkv is parts 2 and 3 of lab 4: a sharded, linearizable
// key-value store with cross-group transactions.
package shardkv

import (
	"unicode/utf16"

	"github.com/Exgene/dslabs-go/framework"
)

// ShardStoreNode holds what servers and clients of the sharded store have in
// common. Embed it in your nodes; it embeds framework.BaseNode.
type ShardStoreNode struct {
	framework.BaseNode
	shardMasters []framework.Address
	numShards    int
}

func newShardStoreNode(address framework.Address, shardMasters []framework.Address, numShards int) ShardStoreNode {
	return ShardStoreNode{
		BaseNode:     framework.NewBaseNode(address),
		shardMasters: shardMasters,
		numShards:    numShards,
	}
}

// ShardMasters returns the addresses of the ShardMaster's Paxos group.
func (n *ShardStoreNode) ShardMasters() []framework.Address { return n.shardMasters }

// NumShards returns the total number of shards.
func (n *ShardStoreNode) NumShards() int { return n.numShards }

// BroadcastToShardMasters sends message to every ShardMaster server.
func (n *ShardStoreNode) BroadcastToShardMasters(message framework.Message) {
	n.Broadcast(message, n.shardMasters)
}

// KeyToShard returns the shard of key (see the package-level KeyToShard).
func (n *ShardStoreNode) KeyToShard(key string) int { return KeyToShard(key, n.numShards) }

// KeyToShard returns the shard number for a given key when the system has
// numShards shards in total. The shards are numbered 1..numShards
// (inclusive). When the key ends in digits (e.g. key-10), the shard number
// is given by that number (e.g., 10 mod numShards). Otherwise, the shard
// number is the hash value of the key (mod numShards). The hash is Java's
// String.hashCode, so keys map to the same shards as in the Java DSLabs.
func KeyToShard(key string, numShards int) int {
	i := len(key)
	for i > 0 && key[i-1] >= '0' && key[i-1] <= '9' {
		i--
	}
	var hash int32
	if i < len(key) {
		for _, c := range key[i:] {
			hash = hash*10 + int32(c-'0')
		}
	} else {
		for _, c := range utf16.Encode([]rune(key)) {
			hash = 31*hash + int32(c)
		}
	}
	mod := int(hash % int32(numShards))
	if mod <= 0 {
		mod += numShards
	}
	return mod
}
