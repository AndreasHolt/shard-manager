package requestaffinity

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/spectatorclient"
)

func TestReplicaSelectors(t *testing.T) {
	replicas := []*spectatorclient.ShardOwner{{ExecutorID: "e1"}, {ExecutorID: "e2"}, {ExecutorID: "e3"}}
	owner := replicas[1]

	assert.Same(t, owner, OwnerSelector{}.Select("key", owner, replicas))
	assert.Contains(t, replicas, RandomSelector{}.Select("key", owner, replicas))

	// A key sticks to one replica, and different keys spread over all of them.
	chosen := make(map[string]int)
	for _, key := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"} {
		replica := KeyRendezvousSelector{}.Select(key, owner, replicas)
		assert.Same(t, replica, KeyRendezvousSelector{}.Select(key, owner, replicas))
		chosen[replica.ExecutorID]++
	}
	assert.Len(t, chosen, len(replicas))
}
