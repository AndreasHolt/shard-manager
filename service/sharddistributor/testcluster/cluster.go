// Package testcluster runs a shard distributor and its executors inside a test, connected over gRPC.
package testcluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/yarpc/peer/roundrobin"

	sharddistributorv1 "github.com/cadence-workflow/shard-manager/.gen/proto/sharddistributor/v1"
	"github.com/cadence-workflow/shard-manager/client/sharddistributor"
	"github.com/cadence-workflow/shard-manager/client/sharddistributorexecutor"
	clientgrpc "github.com/cadence-workflow/shard-manager/client/wrappers/grpc"
	timeoutwrapper "github.com/cadence-workflow/shard-manager/client/wrappers/timeout"
	"github.com/cadence-workflow/shard-manager/common/types"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/config"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/invariant"
)

const (
	serviceName     = "shard-distributor"
	serverHostname  = "test-server"
	namespace       = "test-namespace"
	defaultShardNum = 8

	failedElectionCooldown = time.Second
	// heartbeatTTL is how long the server waits for a heartbeat before it treats an executor as gone.
	heartbeatTTL = 3 * time.Second

	waitTimeout  = 30 * time.Second
	pollInterval = 50 * time.Millisecond
)

// Options configures a cluster. The zero value is a usable configuration.
type Options struct {
	// ShardNum is the number of shards in the cluster's namespace.
	ShardNum int64
	// HandoverWindow is the longest a shard may run on more than one executor. Zero means the heartbeat TTL.
	HandoverWindow time.Duration
	// ServerCount is the number of shard distributor instances, which elect one leader. Zero means 1.
	ServerCount int
	// Seed seeds every random choice the cluster makes, such as injected faults. Zero picks a seed.
	// The seed is logged, so a failing run can be repeated with it.
	Seed int64
}

// Cluster is a running shard distributor with one fixed namespace.
type Cluster struct {
	Namespace string
	ShardNum  int64

	// API is the client operators use, and ExecutorAPI the one executors heartbeat with.
	API         sharddistributor.Client
	ExecutorAPI sharddistributorexecutor.Client

	handoverWindow time.Duration
	shardLog       *shardLog
	revisions      revisionSource
	serverConfig   config.ShardDistribution
	backend        storeBackend
	servers        []*server
	peers          *roundrobin.List
	leaders        *leaderTracker
	seed           int64
	executorCount  atomic.Int64
}

// New starts a cluster that is stopped when the test ends.
// When the test ends the cluster also checks the recorded history against the invariant package's rules,
// and fails the test for every violation.
func New(t *testing.T, options Options) *Cluster {
	t.Helper()

	shardNum := options.ShardNum
	if shardNum == 0 {
		shardNum = defaultShardNum
	}
	handoverWindow := options.HandoverWindow
	if handoverWindow == 0 {
		handoverWindow = heartbeatTTL
	}
	serverCount := max(options.ServerCount, 1)
	seed := options.Seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	t.Logf("testcluster seed: %d", seed)

	backend := newEtcdBackend(t, namespace)
	shardDistribution := backend.config
	shardDistribution.Namespaces = []config.Namespace{{Name: namespace, Type: config.NamespaceTypeFixed, ShardNum: shardNum}}
	shardDistribution.Process.Period = backend.leadershipTerm
	shardDistribution.Process.HeartbeatTTL = heartbeatTTL
	shardDistribution.Election.FailedElectionCooldown = failedElectionCooldown

	cluster := &Cluster{
		Namespace:      namespace,
		ShardNum:       shardNum,
		handoverWindow: handoverWindow,
		shardLog:       &shardLog{},
		revisions:      backend.revisions,
		serverConfig:   shardDistribution,
		backend:        backend,
		leaders:        newLeaderTracker(),
		seed:           seed,
	}
	// Registered before the clients and the executors start, so the servers stop after them.
	t.Cleanup(cluster.stopServers)
	addresses := make([]string, serverCount)
	for i := range addresses {
		addresses[i] = cluster.addServer(t).address
	}

	dispatcher, peers := startClientDispatcher(t, addresses)
	clientConfig := dispatcher.ClientConfig(serviceName)
	apiYARPCClient := sharddistributorv1.NewShardDistributorAPIYARPCClient(clientConfig)
	apiClient := clientgrpc.NewShardDistributorClient(apiYARPCClient)
	executorAPIYARPCClient := sharddistributorv1.NewShardDistributorExecutorAPIYARPCClient(clientConfig)
	cluster.API = timeoutwrapper.NewShardDistributorClient(apiClient, timeoutwrapper.ShardDistributorDefaultTimeout)
	cluster.ExecutorAPI = clientgrpc.NewShardDistributorExecutorClient(executorAPIYARPCClient)
	cluster.peers = peers

	// Cleanups run in reverse order, so this runs after every executor has stopped and before the servers stop.
	t.Cleanup(func() { cluster.checkInvariants(t) })
	return cluster
}

// History returns the assignments the store has committed and the shard starts and stops of the executors so far.
func (c *Cluster) History() invariant.History {
	return invariant.History{Revisions: c.revisions.Revisions(), Events: c.shardLog.snapshot(), End: time.Now()}
}

// checkInvariants fails the test for every rule the recorded history breaks.
func (c *Cluster) checkInvariants(t *testing.T) {
	t.Helper()

	c.revisions.Sync(t)
	for _, violation := range invariant.Check(c.History(), invariant.Config{HandoverWindow: c.handoverWindow}) {
		t.Errorf("invariant violated: %s", violation)
	}
}

// RequireShardsOnOwners waits until every shard runs on exactly its owner in the latest assignment the store
// committed, and fails the test if that does not happen.
func (c *Cluster) RequireShardsOnOwners(t *testing.T) {
	t.Helper()

	shardIDs := make([]string, c.ShardNum)
	for i := range shardIDs {
		shardIDs[i] = strconv.Itoa(i)
	}
	WaitFor(t, func() error {
		c.revisions.Sync(t)
		revisions := c.revisions.Revisions()
		if len(revisions) == 0 {
			return errors.New("the store has committed no assignment")
		}
		violations := invariant.CheckEventuallyRunning(revisions[len(revisions)-1], shardIDs, c.shardLog.snapshot())
		if len(violations) > 0 {
			return fmt.Errorf("%d shards are not on their owner, first: %s", len(violations), violations[0])
		}
		return nil
	})
}

// LatestRevision waits until every assignment committed so far is recorded, and returns the version of the latest one.
// It returns 0 when the store has committed no assignment.
func (c *Cluster) LatestRevision(t *testing.T) int64 {
	t.Helper()

	c.revisions.Sync(t)
	revisions := c.revisions.Revisions()
	if len(revisions) == 0 {
		return 0
	}
	return revisions[len(revisions)-1].Revision
}

// RequireNoShardMoves fails the test if any assignment committed after the one at since,
// up to every assignment committed so far, gives a shard a different owner than it had at since.
func (c *Cluster) RequireNoShardMoves(t *testing.T, since int64) {
	t.Helper()

	c.revisions.Sync(t)
	var baseline map[string]string
	moved := make(map[string]bool)
	for _, revision := range c.revisions.Revisions() {
		owners := ownerByShard(revision)
		if revision.Revision <= since {
			baseline = owners
			continue
		}
		for shardID, owner := range baseline {
			if owners[shardID] != owner && !moved[shardID] {
				moved[shardID] = true
				t.Errorf("shard %q moved from executor %q to %q at revision %d", shardID, owner, owners[shardID], revision.Revision)
			}
		}
	}
	if baseline == nil {
		t.Fatalf("the store committed no assignment at or before revision %d", since)
	}
	if moved := len(moved); moved > 0 {
		t.Fatalf("%d shards moved after revision %d", moved, since)
	}
}

// ownerByShard returns an owner of each shard in the revision.
func ownerByShard(revision invariant.Revision) map[string]string {
	owners := make(map[string]string)
	for executorID, shardIDs := range revision.Assignments {
		for _, shardID := range shardIDs {
			owners[shardID] = executorID
		}
	}
	return owners
}

// Wait lets d pass on the cluster's clock while the cluster keeps running.
func (c *Cluster) Wait(t *testing.T, d time.Duration) {
	t.Helper()

	time.Sleep(d)
}

// WaitFor polls check until it returns nil, and fails the test with its last error if that takes too long.
func WaitFor(t *testing.T, check func() error) {
	t.Helper()

	deadline := time.Now().Add(waitTimeout)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("not satisfied within %s: %v", waitTimeout, err)
		}
		time.Sleep(pollInterval)
	}
}

// WaitForAllShardsRunning waits until every shard runs on exactly one of the executors.
func (c *Cluster) WaitForAllShardsRunning(t *testing.T, executors ...*Executor) {
	t.Helper()

	WaitFor(t, func() error {
		var runningShards []string
		for _, executor := range executors {
			runningShards = append(runningShards, executor.RunningShards()...)
		}
		slices.Sort(runningShards)
		distinctShards := slices.Compact(slices.Clone(runningShards))

		if len(runningShards) != len(distinctShards) {
			return fmt.Errorf("some shards run on more than one executor: %v", runningShards)
		}
		if int64(len(distinctShards)) != c.ShardNum {
			return fmt.Errorf("%d of %d shards are running: %v", len(distinctShards), c.ShardNum, distinctShards)
		}
		return nil
	})
}

// UndrainHost undoes DrainHost.
func (c *Cluster) UndrainHost(t *testing.T, hostname string) {
	t.Helper()

	request := &types.UndrainHostsRequest{Namespace: c.Namespace, Hostnames: []string{hostname}}
	_, err := c.API.UndrainHosts(context.Background(), request)
	require.NoError(t, err)
}

// DrainHost drains a host the way an operator does, so its executors stop being assigned shards.
func (c *Cluster) DrainHost(t *testing.T, hostname string) {
	t.Helper()

	request := &types.DrainHostsRequest{
		Namespace: c.Namespace,
		Hosts:     []*types.DrainedHost{{Hostname: hostname}},
	}
	err := c.API.DrainHosts(context.Background(), request)
	require.NoError(t, err)
}
