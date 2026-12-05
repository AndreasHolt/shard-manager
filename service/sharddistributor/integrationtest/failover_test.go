package integrationtest

import (
	"testing"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/testcluster"
)

func TestLeaderFailoverDuringHostDrain(t *testing.T) {
	numShards := 8
	drainedHostname := "drained-host"

	cluster := testcluster.New(t, testcluster.Options{ShardNum: int64(numShards), ServerCount: 2})
	drainedExecutor := cluster.StartExecutor(t, drainedHostname)
	drainedExecutor.WaitForShardCount(t, numShards)
	receivingExecutor := cluster.StartExecutor(t, "receiving-host")
	cluster.WaitForLeader(t)

	// The drain's shard moves may land before, during or after the handover to the new leader.
	cluster.DrainHost(t, drainedHostname)
	cluster.StopLeader(t)

	receivingExecutor.WaitForShardCount(t, numShards)
	drainedExecutor.WaitForShardCount(t, 0)
	cluster.RequireShardsOnOwners(t)
}
