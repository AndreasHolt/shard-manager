// Package testcluster runs a shard distributor and its executors inside a test, connected over gRPC.
package testcluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"go.uber.org/yarpc"
	yarpcgrpc "go.uber.org/yarpc/transport/grpc"

	sharddistributorv1 "github.com/cadence-workflow/shard-manager/.gen/proto/sharddistributor/v1"
	"github.com/cadence-workflow/shard-manager/client/sharddistributor"
	"github.com/cadence-workflow/shard-manager/client/sharddistributorexecutor"
	clientgrpc "github.com/cadence-workflow/shard-manager/client/wrappers/grpc"
	timeoutwrapper "github.com/cadence-workflow/shard-manager/client/wrappers/timeout"
	"github.com/cadence-workflow/shard-manager/common/clock"
	"github.com/cadence-workflow/shard-manager/common/dynamicconfig"
	"github.com/cadence-workflow/shard-manager/common/log/testlogger"
	"github.com/cadence-workflow/shard-manager/common/metrics"
	"github.com/cadence-workflow/shard-manager/common/types"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/config"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/invariant"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/sharddistributorfx"
)

const (
	serviceName     = "shard-distributor"
	serverHostname  = "test-server"
	namespace       = "test-namespace"
	defaultShardNum = 8

	failedElectionCooldown = time.Second
	// heartbeatTTL is how long the server waits for a heartbeat before it treats an executor as gone.
	heartbeatTTL = 10 * time.Second

	waitTimeout  = 30 * time.Second
	pollInterval = 50 * time.Millisecond
)

// Options configures a cluster. The zero value is a usable configuration.
type Options struct {
	// ShardNum is the number of shards in the cluster's namespace.
	ShardNum int64
	// HandoverWindow is the longest a shard may run on more than one executor. Zero means the heartbeat TTL.
	HandoverWindow time.Duration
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

	backend := newEtcdBackend(t, namespace)
	shardDistribution := backend.config
	shardDistribution.Namespaces = []config.Namespace{{Name: namespace, Type: config.NamespaceTypeFixed, ShardNum: shardNum}}
	shardDistribution.Process.Period = backend.leadershipTerm
	shardDistribution.Process.HeartbeatTTL = heartbeatTTL
	shardDistribution.Election.FailedElectionCooldown = failedElectionCooldown

	dispatcher := newDispatcher(t)
	app := fxtest.New(t,
		testlogger.Module(t),
		fx.Supply(shardDistribution),
		fx.Supply(fx.Annotate(serverHostname, fx.ResultTags(`name:"hostname"`))),
		fx.Provide(
			func() metrics.Client { return metrics.NewNoopMetricsClient() },
			func() *dynamicconfig.Collection { return dynamicconfig.NewNopCollection() },
			func() clock.TimeSource { return clock.NewRealTimeSource() },
			func(lifecycle fx.Lifecycle) (*yarpc.Dispatcher, yarpc.ClientConfig) {
				lifecycle.Append(fx.StartStopHook(dispatcher.Start, dispatcher.Stop))
				return dispatcher, dispatcher
			},
		),
		backend.module,
		sharddistributorfx.Module,
		fx.Invoke(registerProcedures),
	)
	app.RequireStart()
	t.Cleanup(app.RequireStop)

	clientConfig := dispatcher.ClientConfig(serviceName)
	apiYARPCClient := sharddistributorv1.NewShardDistributorAPIYARPCClient(clientConfig)
	apiClient := clientgrpc.NewShardDistributorClient(apiYARPCClient)
	executorAPIYARPCClient := sharddistributorv1.NewShardDistributorExecutorAPIYARPCClient(clientConfig)

	cluster := &Cluster{
		Namespace:      namespace,
		ShardNum:       shardNum,
		API:            timeoutwrapper.NewShardDistributorClient(apiClient, timeoutwrapper.ShardDistributorDefaultTimeout),
		ExecutorAPI:    clientgrpc.NewShardDistributorExecutorClient(executorAPIYARPCClient),
		handoverWindow: handoverWindow,
		shardLog:       &shardLog{},
		revisions:      backend.revisions,
	}
	// Cleanups run in reverse order, so this runs after every executor has stopped and before the server stops.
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

// newDispatcher returns a dispatcher that serves gRPC on a free local port and calls itself.
func newDispatcher(t *testing.T) *yarpc.Dispatcher {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	transport := yarpcgrpc.NewTransport()
	address := listener.Addr().String()
	return yarpc.NewDispatcher(yarpc.Config{
		Name:     serviceName,
		Inbounds: yarpc.Inbounds{transport.NewInbound(listener)},
		Outbounds: yarpc.Outbounds{
			serviceName: {
				Unary:  transport.NewSingleOutbound(address),
				Stream: transport.NewSingleOutbound(address),
			},
		},
	})
}

func registerProcedures(
	dispatcher *yarpc.Dispatcher,
	apiServer sharddistributorv1.ShardDistributorAPIYARPCServer,
	executorServer sharddistributorv1.ShardDistributorExecutorAPIYARPCServer,
) {
	dispatcher.Register(sharddistributorv1.BuildShardDistributorAPIYARPCProcedures(apiServer))
	dispatcher.Register(sharddistributorv1.BuildShardDistributorExecutorAPIYARPCProcedures(executorServer))
}
