package testcluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"
	"go.uber.org/yarpc"
	apipeer "go.uber.org/yarpc/api/peer"
	"go.uber.org/yarpc/peer"
	"go.uber.org/yarpc/peer/hostport"
	"go.uber.org/yarpc/peer/roundrobin"
	yarpcgrpc "go.uber.org/yarpc/transport/grpc"

	sharddistributorv1 "github.com/cadence-workflow/shard-manager/.gen/proto/sharddistributor/v1"
	"github.com/cadence-workflow/shard-manager/common/clock"
	"github.com/cadence-workflow/shard-manager/common/dynamicconfig"
	"github.com/cadence-workflow/shard-manager/common/log/testlogger"
	"github.com/cadence-workflow/shard-manager/common/metrics"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/config"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/sharddistributorfx"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store"
)

// server is one shard distributor instance of a cluster.
type server struct {
	app     *fxtest.App
	address string
	stopped bool
}

// startServer starts the server with the given index. The cluster stops it.
func startServer(t *testing.T, index int, shardDistribution config.ShardDistribution, backend storeBackend, leaders *leaderTracker) *server {
	t.Helper()

	dispatcher, address := newServerDispatcher(t)
	app := fxtest.New(t,
		testlogger.Module(t),
		fx.Supply(shardDistribution),
		fx.Supply(fx.Annotate(fmt.Sprintf("%s-%d", serverHostname, index), fx.ResultTags(`name:"hostname"`))),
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
		fx.Decorate(func(elector store.Elector) store.Elector {
			return &trackingElector{Elector: elector, index: index, leaders: leaders}
		}),
		sharddistributorfx.Module,
		fx.Invoke(registerProcedures),
	)
	app.RequireStart()

	return &server{app: app, address: address}
}

func (s *server) stop() {
	s.app.RequireStop()
	s.stopped = true
}

// WaitForLeader waits until a running server leads the namespace, and returns its index.
func (c *Cluster) WaitForLeader(t *testing.T) int {
	t.Helper()

	leader := -1
	WaitFor(t, func() error {
		leader = c.leaders.current()
		if leader < 0 || c.servers[leader].stopped {
			return errors.New("no running server leads the namespace")
		}
		return nil
	})
	return leader
}

// StopLeader stops the leading server, so a remaining one has to take over, and returns the index of the new leader.
func (c *Cluster) StopLeader(t *testing.T) int {
	t.Helper()

	stopped := c.WaitForLeader(t)
	c.servers[stopped].stop()
	err := c.peers.Update(apipeer.ListUpdates{Removals: []apipeer.Identifier{hostport.Identify(c.servers[stopped].address)}})
	require.NoError(t, err)
	return c.WaitForLeader(t)
}

// StartServer starts another shard distributor instance on the same store and returns its index.
func (c *Cluster) StartServer(t *testing.T) int {
	t.Helper()

	s := c.addServer(t)
	err := c.peers.Update(apipeer.ListUpdates{Additions: []apipeer.Identifier{hostport.Identify(s.address)}})
	require.NoError(t, err)
	return len(c.servers) - 1
}

// addServer starts a server and adds it to the cluster, but not to the clients' peers.
func (c *Cluster) addServer(t *testing.T) *server {
	t.Helper()

	s := startServer(t, len(c.servers), c.serverConfig, c.backend, c.leaders)
	c.servers = append(c.servers, s)
	return s
}

// stopServers stops every server that is still running.
func (c *Cluster) stopServers() {
	for _, s := range c.servers {
		if !s.stopped {
			s.stop()
		}
	}
}

// newServerDispatcher returns a dispatcher that serves gRPC on a free local port and calls itself, and its address.
func newServerDispatcher(t *testing.T) (*yarpc.Dispatcher, string) {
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
	}), address
}

// startClientDispatcher starts a dispatcher that spreads calls over the given servers, and returns it with its peer list,
// which tracks the servers that are up. It is stopped when the test ends.
func startClientDispatcher(t *testing.T, addresses []string) (*yarpc.Dispatcher, *roundrobin.List) {
	t.Helper()

	peerIDs := make([]apipeer.Identifier, len(addresses))
	for i, address := range addresses {
		peerIDs[i] = hostport.Identify(address)
	}
	transport := yarpcgrpc.NewTransport()
	peers := roundrobin.New(transport)
	outbound := transport.NewOutbound(peer.Bind(peers, peer.BindPeers(peerIDs)))
	dispatcher := yarpc.NewDispatcher(yarpc.Config{
		Name:      serviceName + "-client",
		Outbounds: yarpc.Outbounds{serviceName: {Unary: outbound, Stream: outbound}},
	})
	require.NoError(t, dispatcher.Start())
	t.Cleanup(func() { require.NoError(t, dispatcher.Stop()) })
	return dispatcher, peers
}

func registerProcedures(
	dispatcher *yarpc.Dispatcher,
	apiServer sharddistributorv1.ShardDistributorAPIYARPCServer,
	executorServer sharddistributorv1.ShardDistributorExecutorAPIYARPCServer,
) {
	dispatcher.Register(sharddistributorv1.BuildShardDistributorAPIYARPCProcedures(apiServer))
	dispatcher.Register(sharddistributorv1.BuildShardDistributorExecutorAPIYARPCProcedures(executorServer))
}

// leaderTracker knows which server holds the leadership of the namespace.
type leaderTracker struct {
	mu sync.Mutex
	// leader is the index of the leading server, or -1 when no server leads.
	leader int
}

func newLeaderTracker() *leaderTracker {
	return &leaderTracker{leader: -1}
}

func (l *leaderTracker) current() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.leader
}

func (l *leaderTracker) termStarted(index int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.leader = index
}

func (l *leaderTracker) termEnded(index int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.leader == index {
		l.leader = -1
	}
}

// trackingElector reports to the tracker when its server's leadership terms start and end.
type trackingElector struct {
	store.Elector
	index   int
	leaders *leaderTracker
}

func (e *trackingElector) CreateElection(ctx context.Context, namespace string) (store.Election, error) {
	election, err := e.Elector.CreateElection(ctx, namespace)
	if err != nil {
		return nil, err
	}
	return &trackingElection{Election: election, index: e.index, leaders: e.leaders}, nil
}

type trackingElection struct {
	store.Election
	index   int
	leaders *leaderTracker
}

func (e *trackingElection) Campaign(ctx context.Context, hostname string) (context.Context, error) {
	termCtx, err := e.Election.Campaign(ctx, hostname)
	if err != nil {
		return termCtx, err
	}
	e.leaders.termStarted(e.index)
	context.AfterFunc(termCtx, func() { e.leaders.termEnded(e.index) })
	return termCtx, nil
}
