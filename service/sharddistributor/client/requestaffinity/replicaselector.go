package requestaffinity

import (
	"math/rand/v2"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/clientcommon"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/spectatorclient"
)

// ReplicaSelector picks the replica of a shard that serves a request key.
// replicas is never empty and owner is one of them.
type ReplicaSelector interface {
	Select(key string, owner *spectatorclient.ShardOwner, replicas []*spectatorclient.ShardOwner) *spectatorclient.ShardOwner
}

// OwnerSelector sends every key of a shard to its designated replica.
type OwnerSelector struct{}

func (OwnerSelector) Select(_ string, owner *spectatorclient.ShardOwner, _ []*spectatorclient.ShardOwner) *spectatorclient.ShardOwner {
	return owner
}

// KeyRendezvousSelector sticks each key to one replica, so a cache keeps about one copy of a key
// while the shard's keys spread over all its replicas. Losing a replica only moves the keys it served.
type KeyRendezvousSelector struct{}

func (KeyRendezvousSelector) Select(key string, _ *spectatorclient.ShardOwner, replicas []*spectatorclient.ShardOwner) *spectatorclient.ShardOwner {
	executorIDs := make([]string, len(replicas))
	for i, replica := range replicas {
		executorIDs[i] = replica.ExecutorID
	}
	chosen := clientcommon.DesignatedReplica(key, executorIDs)
	for _, replica := range replicas {
		if replica.ExecutorID == chosen {
			return replica
		}
	}
	return replicas[0]
}

// RandomSelector spreads requests over all replicas, for hot keys that need their load spread.
type RandomSelector struct{}

func (RandomSelector) Select(_ string, _ *spectatorclient.ShardOwner, replicas []*spectatorclient.ShardOwner) *spectatorclient.ShardOwner {
	return replicas[rand.IntN(len(replicas))]
}
