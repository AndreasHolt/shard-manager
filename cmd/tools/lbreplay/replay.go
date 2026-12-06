package main

import (
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/cadence-workflow/shard-manager/common/log"
	"github.com/cadence-workflow/shard-manager/common/types"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/config"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/loadbalancer/plan"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/loadbalancer/strategy/greedy"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store"
)

const replayNamespace = "replay"

type strategy interface {
	Name() string
	Plan(state *store.NamespaceState, assignments map[string][]string, now time.Time) ([]plan.Move, error)
}

type greedyStrategy struct {
	cfg config.LoadBalancingGreedyConfig
}

func (g greedyStrategy) Name() string { return "greedy" }

func (g greedyStrategy) Plan(state *store.NamespaceState, assignments map[string][]string, now time.Time) ([]plan.Move, error) {
	return greedy.PlanRebalance(g.cfg, replayNamespace, state, assignments, now, log.NewNoop(), nil)
}

// tickResult is what the replay records for one CSV row.
type tickResult struct {
	Time time.Time
	// MaxOverMean is the hottest executor's reported load divided by the mean
	// executor load, measured before this tick's rebalance.
	MaxOverMean float64
	// Floor is the lowest MaxOverMean any placement could reach this tick:
	// the hottest single shard, or the mean, whichever is larger.
	Floor float64
	// SmoothedMaxOverMean is the same ratio over smoothed loads, which is
	// what the strategies balance on.
	SmoothedMaxOverMean float64
	Moves               int
	SolveTime           time.Duration
}

type replay struct {
	cfg         config.LoadBalancingGreedyConfig
	shardIDs    []string
	executorIDs []string
	assignments map[string][]string
	stats       map[string]store.ShardStatistics
}

func newReplay(cfg config.LoadBalancingGreedyConfig, shardCount, executorCount int) *replay {
	r := &replay{
		cfg:         cfg,
		shardIDs:    make([]string, shardCount),
		executorIDs: make([]string, executorCount),
		assignments: make(map[string][]string, executorCount),
		stats:       make(map[string]store.ShardStatistics, shardCount),
	}
	for i := range r.executorIDs {
		r.executorIDs[i] = fmt.Sprintf("executor-%03d", i)
		r.assignments[r.executorIDs[i]] = nil
	}
	// Start from an even shard count per executor, as a fresh namespace would.
	for i := range r.shardIDs {
		r.shardIDs[i] = fmt.Sprintf("shard-%d", i)
		executorID := r.executorIDs[i%executorCount]
		r.assignments[executorID] = append(r.assignments[executorID], r.shardIDs[i])
	}
	return r
}

// step reports one sample of loads, records the resulting imbalance, then
// runs one rebalance pass with the strategy and applies its moves.
func (r *replay) step(s strategy, sample loadSample) (tickResult, error) {
	shardIndex := make(map[string]int, len(r.shardIDs))
	for i, id := range r.shardIDs {
		shardIndex[id] = i
	}

	state := &store.NamespaceState{
		Executors:  make(map[string]store.HeartbeatState, len(r.executorIDs)),
		ShardStats: r.stats,
	}
	executorLoads := make([]float64, 0, len(r.executorIDs))
	for _, executorID := range r.executorIDs {
		reported := make(map[string]*types.ShardStatusReport, len(r.assignments[executorID]))
		assigned := &store.AssignedState{AssignedShards: make(map[string]*types.ShardAssignment, len(r.assignments[executorID]))}
		executorLoad := 0.0
		for _, shardID := range r.assignments[executorID] {
			load := sample.Loads[shardIndex[shardID]]
			reported[shardID] = &types.ShardStatusReport{Status: types.ShardStatusREADY, ShardLoad: load}
			assigned.AssignedShards[shardID] = &types.ShardAssignment{Status: types.AssignmentStatusREADY}
			executorLoad += load
		}
		executorLoads = append(executorLoads, executorLoad)

		updated, _ := greedy.PrepareShardStatistics(r.cfg, replayNamespace, executorID, reported, assigned, r.stats, sample.Time, log.NewNoop())
		for shardID, stat := range updated {
			r.stats[shardID] = stat
		}
		state.Executors[executorID] = store.HeartbeatState{
			LastHeartbeat:  sample.Time,
			Status:         types.ExecutorStatusACTIVE,
			ReportedShards: reported,
		}
	}

	result := tickResult{Time: sample.Time}
	result.MaxOverMean, result.Floor = imbalance(executorLoads, slices.Max(sample.Loads))
	smoothedLoads := make([]float64, 0, len(r.executorIDs))
	for _, executorID := range r.executorIDs {
		load := 0.0
		for _, shardID := range r.assignments[executorID] {
			load += r.stats[shardID].SmoothedLoad
		}
		smoothedLoads = append(smoothedLoads, load)
	}
	result.SmoothedMaxOverMean, _ = imbalance(smoothedLoads, 0)

	start := time.Now()
	moves, err := s.Plan(state, cloneAssignments(r.assignments), sample.Time)
	result.SolveTime = time.Since(start)
	if err != nil {
		return result, err
	}
	if err := r.apply(moves, sample.Time); err != nil {
		return result, err
	}
	result.Moves = len(moves)
	return result, nil
}

func (r *replay) apply(moves []plan.Move, now time.Time) error {
	for _, move := range moves {
		shards := r.assignments[move.From]
		i := slices.Index(shards, move.ShardID)
		if i < 0 {
			return fmt.Errorf("move %+v: shard is not on the source executor", move)
		}
		if _, ok := r.assignments[move.To]; !ok {
			return fmt.Errorf("move %+v: unknown destination executor", move)
		}
		r.assignments[move.From] = slices.Delete(shards, i, i+1)
		r.assignments[move.To] = append(r.assignments[move.To], move.ShardID)

		stat := r.stats[move.ShardID]
		stat.LastMoveTime = now
		r.stats[move.ShardID] = stat
	}
	return nil
}

func imbalance(executorLoads []float64, hottestShard float64) (maxOverMean, floor float64) {
	total, hottest := 0.0, 0.0
	for _, load := range executorLoads {
		total += load
		hottest = max(hottest, load)
	}
	if total == 0 {
		return 1, 1
	}
	mean := total / float64(len(executorLoads))
	return hottest / mean, max(hottestShard, mean) / mean
}

func cloneAssignments(assignments map[string][]string) map[string][]string {
	cloned := make(map[string][]string, len(assignments))
	for executorID, shards := range assignments {
		cloned[executorID] = slices.Clone(shards)
	}
	return cloned
}

func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	sort.Float64s(sorted)
	return sorted[int(p*float64(len(sorted)-1))]
}
