package integrationtest

import (
	"testing"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/testcluster"
)

func TestKilledExecutorShardsMoveAfterHeartbeatTimeout(t *testing.T) {
	numShards := 8

	cluster := testcluster.New(t, testcluster.Options{ShardNum: int64(numShards)})
	killedExecutor := cluster.StartExecutor(t, "killed-host")
	killedExecutor.WaitForShardCount(t, numShards)
	survivingExecutor := cluster.StartExecutor(t, "surviving-host")

	killedExecutor.Kill(t)

	survivingExecutor.WaitForShardCount(t, numShards)
	cluster.RequireShardsOnOwners(t)
}
