package requestaffinity

import (
	"context"
	"strconv"

	farm "github.com/dgryski/go-farm"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/spectatorclient"
)

// KeySpectator looks up shards by request key, such as a user ID, instead of by shard ID.
type KeySpectator struct {
	spectatorclient.Spectator
}

// GetShardOwnerByKey returns the owner of the shard a request key hashes onto, and that shard's ID.
func (s KeySpectator) GetShardOwnerByKey(ctx context.Context, key string) (owner *spectatorclient.ShardOwner, shardID string, err error) {
	shardNum, err := s.GetShardNum(ctx)
	if err != nil {
		return nil, "", err
	}
	shardID = shardIDForKey(key, shardNum)
	owner, err = s.GetShardOwner(ctx, shardID)
	if err != nil {
		return nil, "", err
	}
	return owner, shardID, nil
}

// GetShardReplicaByKey returns the replica that serves a request key, as the selector picks it,
// and the ID of the shard the key hashes onto.
func (s KeySpectator) GetShardReplicaByKey(ctx context.Context, key string, selector ReplicaSelector) (replica *spectatorclient.ShardOwner, shardID string, err error) {
	owner, shardID, err := s.GetShardOwnerByKey(ctx, key)
	if err != nil {
		return nil, "", err
	}
	replicas, err := s.GetShardReplicas(ctx, shardID)
	if err != nil {
		return nil, "", err
	}
	return selector.Select(key, owner, replicas), shardID, nil
}

// holdsReplica reports whether executorID holds a replica of the shard a request key hashes onto,
// and that shard's ID.
func (s KeySpectator) holdsReplica(ctx context.Context, key, executorID string) (bool, string, error) {
	shardNum, err := s.GetShardNum(ctx)
	if err != nil {
		return false, "", err
	}
	shardID := shardIDForKey(key, shardNum)
	replicas, err := s.GetShardReplicas(ctx, shardID)
	if err != nil {
		return false, "", err
	}
	for _, replica := range replicas {
		if replica.ExecutorID == executorID {
			return true, shardID, nil
		}
	}
	return false, shardID, nil
}

// shardIDForKey maps a request key to one of the shardNum shards of a namespace.
// Changing the mapping moves every key to a new shard, so callers and executors must agree on it.
func shardIDForKey(key string, shardNum int64) string {
	shard := farm.Fingerprint64([]byte(key)) % uint64(shardNum)
	return strconv.FormatUint(shard, 10)
}
