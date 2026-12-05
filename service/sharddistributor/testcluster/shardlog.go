package testcluster

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/cadence-workflow/shard-manager/common/types"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/client/executorclient"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/invariant"
)

// shardLog records every shard start and stop of the cluster's executors, in the order they happen.
type shardLog struct {
	mu     sync.Mutex
	events []invariant.ShardEvent
}

func (l *shardLog) record(kind invariant.EventKind, executorID, shardID string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.events = append(l.events, invariant.ShardEvent{Time: time.Now(), Kind: kind, ExecutorID: executorID, ShardID: shardID})
}

func (l *shardLog) snapshot() []invariant.ShardEvent {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.events)
}

// recordingShardProcessor does no work and logs when the executor starts and stops it.
type recordingShardProcessor struct {
	log      *shardLog
	executor *Executor
	shardID  string
}

var _ executorclient.ShardProcessor = (*recordingShardProcessor)(nil)

// recordingShardProcessorFactory creates the processors of one executor.
type recordingShardProcessorFactory struct {
	log      *shardLog
	executor *Executor
}

func (f recordingShardProcessorFactory) NewShardProcessor(shardID string) (*recordingShardProcessor, error) {
	return &recordingShardProcessor{log: f.log, executor: f.executor, shardID: shardID}, nil
}

func (p *recordingShardProcessor) Start(context.Context) error {
	p.log.record(invariant.ShardStarted, p.executor.ID(), p.shardID)
	return nil
}

func (p *recordingShardProcessor) Stop() {
	p.log.record(invariant.ShardStopped, p.executor.ID(), p.shardID)
}

func (p *recordingShardProcessor) GetShardReport() executorclient.ShardReport {
	return executorclient.ShardReport{Status: types.ShardStatusREADY}
}

func (p *recordingShardProcessor) SetShardStatus(types.ShardStatus) {}
