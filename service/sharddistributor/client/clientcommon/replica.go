package clientcommon

import (
	farm "github.com/dgryski/go-farm"
)

// DesignatedReplica returns the executor among a shard's replicas that answers
// GetShardOwner: the one with the highest hash of (shard ID, executor ID).
// The server and the spectator both call it, so they agree on the answer for the
// same replica set. The choice only changes when that executor stops holding a
// replica or a new replica outranks it. It returns "" for an empty set.
func DesignatedReplica(shardID string, executorIDs []string) string {
	best := ""
	var bestScore uint64
	for _, executorID := range executorIDs {
		score := replicaScore(shardID, executorID)
		if best == "" || score > bestScore || (score == bestScore && executorID < best) {
			best = executorID
			bestScore = score
		}
	}
	return best
}

func replicaScore(key, executorID string) uint64 {
	buf := make([]byte, 0, len(key)+1+len(executorID))
	buf = append(buf, key...)
	buf = append(buf, 0)
	buf = append(buf, executorID...)
	return farm.Fingerprint64(buf)
}
