package testcluster

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"

	"github.com/cadence-workflow/shard-manager/common/clock"
	"github.com/cadence-workflow/shard-manager/common/log/testlogger"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/clientcommon"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/executorclient"
)

const heartbeatInterval = 100 * time.Millisecond

// Executor is a real executor client whose shards do no work, and whose shard starts and stops the cluster records.
type Executor struct {
	client executorclient.Executor[*recordingShardProcessor]
	killed atomic.Bool
	faults *faultyClient
}

// StartExecutor starts an executor on the given host that is stopped when the test ends.
func (c *Cluster) StartExecutor(t *testing.T, hostname string) *Executor {
	t.Helper()

	// Each executor draws its faults from its own source, so the seed gives it the same faults
	// however the calls of different executors interleave.
	index := c.executorCount.Add(1) - 1
	faults := newFaultyClient(c.ExecutorAPI, rand.New(rand.NewPCG(uint64(c.seed), uint64(index))))

	// The client is set before it starts, so its processors always see it.
	executor := &Executor{faults: faults}
	params := executorclient.Params[*recordingShardProcessor]{
		ExecutorClient:        faults,
		MetricsScope:          tally.NoopScope,
		Logger:                testlogger.NewZap(t),
		ShardProcessorFactory: recordingShardProcessorFactory{log: c.shardLog, executor: executor},
		Config: clientcommon.Config{
			Namespaces: []clientcommon.NamespaceConfig{{Namespace: c.Namespace, HeartBeatInterval: heartbeatInterval}},
		},
		TimeSource: clock.NewRealTimeSource(),
		Hostname:   executorclient.Hostname(hostname),
		Enabled:    func() bool { return !executor.killed.Load() },
	}
	client, err := executorclient.NewExecutorWithNamespace(params, c.Namespace)
	require.NoError(t, err)
	executor.client = client

	client.Start(context.Background())
	// Cleanups run in reverse order, so late calls are waited for after the executor has stopped.
	t.Cleanup(faults.waitForLateCalls)
	t.Cleanup(client.Stop)

	return executor
}

// Kill stops the executor the way a crash does: its shards stop and it never sends the draining heartbeat,
// so the server only notices it is gone when its heartbeats time out.
func (e *Executor) Kill(t *testing.T) {
	t.Helper()

	// A disabled executor neither heartbeats nor sends the draining heartbeat when it stops.
	e.killed.Store(true)
	e.client.Stop()
}

// SetFaults applies the policy to the executor's heartbeat calls until the next SetFaults. The zero policy heals it.
func (e *Executor) SetFaults(policy FaultPolicy) {
	e.faults.setPolicy(policy)
}

// ID returns the ID the executor heartbeats with.
func (e *Executor) ID() string {
	return e.client.GetExecutorID()
}

// RunningShards returns the IDs of the shards the executor is running, sorted.
func (e *Executor) RunningShards() []string {
	shardReports := e.client.GetShardStatusReports()
	return slices.Sorted(maps.Keys(shardReports))
}

// WaitForShardCount waits until the executor runs exactly the given number of shards.
func (e *Executor) WaitForShardCount(t *testing.T, shardCount int) {
	t.Helper()

	WaitFor(t, func() error {
		runningShards := e.RunningShards()
		if len(runningShards) != shardCount {
			return fmt.Errorf("executor %s runs shards %v, want %d shards", e.ID(), runningShards, shardCount)
		}
		return nil
	})
}
