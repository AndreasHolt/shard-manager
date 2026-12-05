package process

import (
	"context"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/cadence-workflow/shard-manager/common/types"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/loadbalancer/plan"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store"
)

// replicaCluster is an in-memory store state that rebalances are applied to.
type replicaCluster struct {
	executors   map[string]store.HeartbeatState
	assignments map[string]store.AssignedState
}

func (c *replicaCluster) replicas() store.ShardReplicas {
	ns := &store.NamespaceState{AssignmentState: store.AssignmentState{ShardAssignments: c.assignments}}
	return ns.ShardReplicas()
}

func TestRebalanceShards_Replicas(t *testing.T) {
	type step struct {
		replicaCount   int
		addExecutors   []string
		killExecutors  []string
		wantPerShard   int
		wantPerExecMin int
		wantPerExecMax int
	}
	tests := []struct {
		name     string
		shardNum int64
		steps    []step
	}{
		{
			name:     "three replicas spread over four executors",
			shardNum: 8,
			steps: []step{
				{replicaCount: 3, addExecutors: []string{"e1", "e2", "e3", "e4"}, wantPerShard: 3, wantPerExecMin: 6, wantPerExecMax: 6},
			},
		},
		{
			name:     "losing an executor refills replicas on the others",
			shardNum: 8,
			steps: []step{
				{replicaCount: 3, addExecutors: []string{"e1", "e2", "e3", "e4"}, wantPerShard: 3, wantPerExecMin: 6, wantPerExecMax: 6},
				{replicaCount: 3, killExecutors: []string{"e2"}, wantPerShard: 3, wantPerExecMin: 8, wantPerExecMax: 8},
			},
		},
		{
			name:     "replica count above the executor count is capped",
			shardNum: 4,
			steps: []step{
				{replicaCount: 5, addExecutors: []string{"e1", "e2", "e3"}, wantPerShard: 3, wantPerExecMin: 4, wantPerExecMax: 4},
			},
		},
		{
			name:     "lowering the replica count drops extra replicas",
			shardNum: 6,
			steps: []step{
				{replicaCount: 3, addExecutors: []string{"e1", "e2", "e3"}, wantPerShard: 3, wantPerExecMin: 6, wantPerExecMax: 6},
				{replicaCount: 1, wantPerShard: 1, wantPerExecMin: 2, wantPerExecMax: 2},
			},
		},
		{
			name:     "a new executor takes replicas without doubling up a shard",
			shardNum: 6,
			steps: []step{
				{replicaCount: 2, addExecutors: []string{"e1", "e2"}, wantPerShard: 2, wantPerExecMin: 6, wantPerExecMax: 6},
				{replicaCount: 2, addExecutors: []string{"e3"}, wantPerShard: 2, wantPerExecMin: 4, wantPerExecMax: 4},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mocks := setupProcessorTest(t)
			mocks.cfg.ShardNum = tt.shardNum
			replicaCount := 1
			mocks.sdConfig.ReplicaCount = func(string) int { return replicaCount }
			processor := mocks.factory.CreateProcessor(mocks.cfg, mocks.store, mocks.election).(*namespaceProcessor)

			cluster := &replicaCluster{
				executors:   map[string]store.HeartbeatState{},
				assignments: map[string]store.AssignedState{},
			}
			mocks.election.EXPECT().Guard().Return(store.NopGuard()).AnyTimes()
			mocks.store.EXPECT().GetState(gomock.Any(), mocks.cfg.Name).DoAndReturn(
				func(context.Context, string) (*store.NamespaceState, error) {
					return &store.NamespaceState{
						AssignmentState: store.AssignmentState{ShardAssignments: maps.Clone(cluster.assignments)},
						Executors:       maps.Clone(cluster.executors),
					}, nil
				}).AnyTimes()
			mocks.store.EXPECT().AssignShards(gomock.Any(), mocks.cfg.Name, gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, _ string, request store.AssignShardsRequest, _ store.GuardFunc) error {
					maps.Copy(cluster.assignments, request.ShardAssignments)
					for _, executorID := range request.ExecutorsToDelete {
						delete(cluster.assignments, executorID)
						delete(cluster.executors, executorID)
					}
					return nil
				}).AnyTimes()

			for i, s := range tt.steps {
				replicaCount = s.replicaCount
				for _, executorID := range s.addExecutors {
					cluster.executors[executorID] = store.HeartbeatState{Status: types.ExecutorStatusACTIVE, LastHeartbeat: mocks.timeSource.Now()}
				}
				for _, executorID := range s.killExecutors {
					delete(cluster.executors, executorID)
				}
				// A few passes, as executor changes would trigger, until the placement settles.
				for range 3 {
					require.NoError(t, processor.rebalanceShards(context.Background()))
				}

				replicas := cluster.replicas()
				for _, shardID := range makeShards(tt.shardNum) {
					holders := replicas[shardID]
					assert.Lenf(t, holders, s.wantPerShard, "step %d shard %s replicas %v", i, shardID, holders)
					for _, executorID := range holders {
						assert.Containsf(t, cluster.executors, executorID, "step %d shard %s is on dead executor %s", i, shardID, executorID)
					}
				}
				for executorID := range cluster.executors {
					n := len(cluster.assignments[executorID].AssignedShards)
					assert.GreaterOrEqualf(t, n, s.wantPerExecMin, "step %d executor %s", i, executorID)
					assert.LessOrEqualf(t, n, s.wantPerExecMax, "step %d executor %s", i, executorID)
				}
			}
		})
	}
}

func TestReplicaPlacementHelpers(t *testing.T) {
	t.Run("fill never places a second replica on a holder", func(t *testing.T) {
		current := map[string][]string{"e1": {"0"}, "e2": {}, "e3": {}}
		(&namespaceProcessor{}).updateAssignments([]string{"0", "0"}, []string{"e1", "e2", "e3"}, current)
		assert.Equal(t, []string{"0"}, current["e1"])
		assert.Equal(t, []string{"0"}, current["e2"])
		assert.Equal(t, []string{"0"}, current["e3"])
	})

	t.Run("empty executor steals distinct shards", func(t *testing.T) {
		current := map[string][]string{"e1": {"0", "1"}, "e2": {"0", "1"}, "e3": {}}
		assignShardsToEmptyExecutors(current)
		stolen := current["e3"]
		assert.Equal(t, len(stolen), len(slices.Compact(slices.Sorted(slices.Values(stolen)))))
	})

	t.Run("a move onto a holder is rejected", func(t *testing.T) {
		current := map[string][]string{"e1": {"0"}, "e2": {"0"}}
		err := applyMoves(current, []plan.Move{{ShardID: "0", From: "e1", To: "e2"}})
		assert.ErrorContains(t, err, "already has a replica")
	})
}
