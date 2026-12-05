package requestaffinity

import (
	"context"

	"go.uber.org/yarpc/api/middleware"
	"go.uber.org/yarpc/api/transport"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/executorclient"
)

// InboundMiddleware counts each request that carries a shard key on this host's replica of its shard.
type InboundMiddleware struct {
	Spectator KeySpectator
	Executor  executorclient.Executor[*ShardProcessor]
}

var _ middleware.UnaryInbound = (*InboundMiddleware)(nil)

func (m *InboundMiddleware) Handle(ctx context.Context, req *transport.Request, resw transport.ResponseWriter, h transport.UnaryHandler) error {
	// Counting is best effort, so errors are ignored. The owner is checked first, since the executor
	// heartbeats when asked about a shard it does not have.
	if req.ShardKey != "" {
		// Any replica serves the shard, so the request counts on whichever replica it reached.
		held, shardID, err := m.Spectator.holdsReplica(ctx, req.ShardKey, m.Executor.GetExecutorID())
		// TODO forward requests for shards with no replica on this host to one that has.
		if err == nil && held {
			if p, err := m.Executor.GetShardProcess(ctx, shardID); err == nil {
				p.RecordRequest()
			}
		}
	}
	return h.Handle(ctx, req, resw)
}
