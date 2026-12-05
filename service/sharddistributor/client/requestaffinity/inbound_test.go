package requestaffinity

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/yarpc"
	"go.uber.org/yarpc/api/middleware"
	"go.uber.org/yarpc/encoding/raw"
	"go.uber.org/yarpc/transport/grpc"

	"github.com/cadence-workflow/shard-manager/common/clock"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/executorclient"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/spectatorclient"
)

// The requests go through real YARPC dispatchers, so the shard key has to survive the gRPC transport.
func TestInboundMiddleware(t *testing.T) {
	ctrl := gomock.NewController(t)
	timeSource := clock.NewMockedTimeSource()
	p, _ := (&ShardProcessorFactory{TimeSource: timeSource}).NewShardProcessor("12")
	// With 16 shards "user-1" hashes onto shard 12. This host holds a replica for the first and third requests,
	// and the third time it is not the designated owner.
	spectator := spectatorWithReplicas(ctrl, "12", []string{"executor-1"}, []string{"executor-2"}, []string{"executor-0", "executor-1"})
	executor := executorWithID(ctrl, "executor-1")
	// Only a shard this host holds reaches the executor, which heartbeats on a miss.
	executor.EXPECT().GetShardProcess(gomock.Any(), "12").Return(p, nil).Times(2)

	client := newEchoClient(t, startEchoServer(t, &InboundMiddleware{Spectator: KeySpectator{spectator}, Executor: executor}))
	echoWithShardKey(t, client, "user-1")
	echoWithShardKey(t, client, "user-1")
	echoWithShardKey(t, client, "user-1")

	timeSource.Advance(time.Second)
	assert.Equal(t, 2.0, p.GetShardReport().ShardLoad)
}

// spectatorWithReplicas has 16 shards and answers successive replica lookups of shardID with the replica sets in order.
func spectatorWithReplicas(ctrl *gomock.Controller, shardID string, replicaSets ...[]string) spectatorclient.Spectator {
	spectator := spectatorclient.NewMockSpectator(ctrl)
	spectator.EXPECT().GetShardNum(gomock.Any()).Return(int64(16), nil).Times(len(replicaSets))
	lookups := make([]any, 0, len(replicaSets))
	for _, executorIDs := range replicaSets {
		replicas := make([]*spectatorclient.ShardOwner, 0, len(executorIDs))
		for _, executorID := range executorIDs {
			replicas = append(replicas, &spectatorclient.ShardOwner{ExecutorID: executorID})
		}
		lookups = append(lookups, spectator.EXPECT().GetShardReplicas(gomock.Any(), shardID).Return(replicas, nil))
	}
	gomock.InOrder(lookups...)
	return spectator
}

func executorWithID(ctrl *gomock.Controller, executorID string) *executorclient.MockExecutor[*ShardProcessor] {
	executor := executorclient.NewMockExecutor[*ShardProcessor](ctrl)
	executor.EXPECT().GetExecutorID().Return(executorID).AnyTimes()
	return executor
}

// startEchoServer serves an echo procedure over gRPC behind the middleware and returns its address.
func startEchoServer(t *testing.T, m middleware.UnaryInbound) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := yarpc.NewDispatcher(yarpc.Config{
		Name:              "server",
		Inbounds:          yarpc.Inbounds{grpc.NewTransport().NewInbound(listener)},
		InboundMiddleware: yarpc.InboundMiddleware{Unary: m},
	})
	server.Register(raw.Procedure("echo", func(_ context.Context, body []byte) ([]byte, error) { return body, nil }))
	require.NoError(t, server.Start())
	t.Cleanup(func() { assert.NoError(t, server.Stop()) })
	return listener.Addr().String()
}

func newEchoClient(t *testing.T, address string) raw.Client {
	client := yarpc.NewDispatcher(yarpc.Config{
		Name:      "client",
		Outbounds: yarpc.Outbounds{"server": {Unary: grpc.NewTransport().NewSingleOutbound(address)}},
	})
	require.NoError(t, client.Start())
	t.Cleanup(func() { assert.NoError(t, client.Stop()) })
	return raw.New(client.ClientConfig("server"))
}

func echoWithShardKey(t *testing.T, client raw.Client, shardKey string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	body, err := client.Call(ctx, "echo", []byte("ping"), yarpc.WithShardKey(shardKey))
	require.NoError(t, err)
	assert.Equal(t, []byte("ping"), body)
}
