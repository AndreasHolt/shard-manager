package integrationtest

import (
	"errors"
	"testing"
	"time"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/testcluster"
)

// flakyNetwork fails or delays most heartbeat calls, but lets enough reach the server
// that no executor goes without a heartbeat for as long as the heartbeat timeout.
var flakyNetwork = testcluster.FaultPolicy{
	DropRequest:  0.3,
	DropResponse: 0.3,
	Delay:        0.3,
	// A third of the heartbeat timeout, so a delayed call leaves time for others before the server gives up on the executor.
	MaxDelay: heartbeatTimeout / 3,
}

func TestShortNetworkCutMovesNoShards(t *testing.T) {
	cluster := testcluster.New(t, testcluster.Options{})
	cutExecutor := cluster.StartExecutor(t, "cut-host")
	otherExecutor := cluster.StartExecutor(t, "other-host")
	waitForBalancedShards(t, cluster, cutExecutor, otherExecutor)
	since := cluster.LatestRevision(t)

	// Shorter than the heartbeat timeout, so the server keeps the executor's shards where they are.
	cutExecutor.SetFaults(testcluster.FaultPolicy{DropRequest: 1})
	cluster.Wait(t, 1500*time.Millisecond)
	cutExecutor.SetFaults(testcluster.FaultPolicy{})
	// Longer than one process period, so a move the server decided on would be committed.
	cluster.Wait(t, 2500*time.Millisecond)

	cluster.RequireNoShardMoves(t, since)
	cluster.RequireShardsOnOwners(t)
}

func TestFlakyNetworkMovesNoShards(t *testing.T) {
	cluster := testcluster.New(t, testcluster.Options{})
	firstExecutor := cluster.StartExecutor(t, "host-1")
	secondExecutor := cluster.StartExecutor(t, "host-2")
	waitForBalancedShards(t, cluster, firstExecutor, secondExecutor)
	since := cluster.LatestRevision(t)

	firstExecutor.SetFaults(flakyNetwork)
	secondExecutor.SetFaults(flakyNetwork)
	cluster.Wait(t, 4500*time.Millisecond)
	firstExecutor.SetFaults(testcluster.FaultPolicy{})
	secondExecutor.SetFaults(testcluster.FaultPolicy{})

	cluster.RequireShardsOnOwners(t)
	cluster.RequireNoShardMoves(t, since)
}

func TestHostDrainOverFlakyNetwork(t *testing.T) {
	numShards := 8
	drainedHostname := "drained-host"

	cluster := testcluster.New(t, testcluster.Options{ShardNum: int64(numShards)})
	drainedExecutor := cluster.StartExecutor(t, drainedHostname)
	drainedExecutor.WaitForShardCount(t, numShards)
	receivingExecutor := cluster.StartExecutor(t, "receiving-host")
	drainedExecutor.SetFaults(flakyNetwork)
	receivingExecutor.SetFaults(flakyNetwork)

	cluster.DrainHost(t, drainedHostname)

	drainedExecutor.WaitForShardCount(t, 0)
	receivingExecutor.WaitForShardCount(t, numShards)
	drainedExecutor.SetFaults(testcluster.FaultPolicy{})
	receivingExecutor.SetFaults(testcluster.FaultPolicy{})
	cluster.RequireShardsOnOwners(t)
}

// waitForBalancedShards waits until every shard runs once and every executor runs some,
// so the server has no executor left to give shards to and the assignment stays put.
func waitForBalancedShards(t *testing.T, cluster *testcluster.Cluster, executors ...*testcluster.Executor) {
	t.Helper()

	testcluster.WaitFor(t, func() error {
		for _, executor := range executors {
			if len(executor.RunningShards()) == 0 {
				return errors.New("executor " + executor.ID() + " runs no shards")
			}
		}
		return nil
	})
	cluster.WaitForAllShardsRunning(t, executors...)
}
