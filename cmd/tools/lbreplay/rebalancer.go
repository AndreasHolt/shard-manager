package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"time"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/config"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/loadbalancer/plan"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store"
)

// solveRequest is one line of newline-delimited JSON sent to the solver process.
type solveRequest struct {
	Assignment   map[string][]string `json:"assignment"`
	Loads        map[string]float64  `json:"loads"`
	Frozen       []string            `json:"frozen"`
	MoveBudget   int                 `json:"move_budget"`
	BalanceBound float64             `json:"balance_upper_bound"`
	MoveWeight   float64             `json:"move_weight"`
	SolveTimeSec int                 `json:"solve_time_sec"`
}

type solveResponse struct {
	Assignment map[string]string `json:"assignment"`
	Error      string            `json:"error"`
}

// rebalancerStrategy plans moves by sending the namespace state to a
// long-running Python process that wraps Meta's Rebalancer solver.
type rebalancerStrategy struct {
	cfg          config.LoadBalancingGreedyConfig
	balanceBound float64
	moveWeight   float64
	cmd          *exec.Cmd
	stdin        io.WriteCloser
	stdout       *bufio.Reader
}

func newRebalancerStrategy(cfg config.LoadBalancingGreedyConfig, python, script string, balanceBound, moveWeight float64) (*rebalancerStrategy, error) {
	cmd := exec.Command(python, "-I", script)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start solver: %w", err)
	}
	return &rebalancerStrategy{
		cfg:          cfg,
		balanceBound: balanceBound,
		moveWeight:   moveWeight,
		cmd:          cmd,
		stdin:        stdin,
		stdout:       bufio.NewReaderSize(stdout, 1<<20),
	}, nil
}

func (r *rebalancerStrategy) Name() string { return "rebalancer" }

func (r *rebalancerStrategy) Plan(state *store.NamespaceState, assignments map[string][]string, now time.Time) ([]plan.Move, error) {
	totalShards := 0
	for _, shards := range assignments {
		totalShards += len(shards)
	}
	cooldown := r.cfg.PerShardCooldown(replayNamespace)
	req := solveRequest{
		Assignment:   assignments,
		Loads:        make(map[string]float64, totalShards),
		MoveBudget:   int(math.Ceil(r.cfg.MoveBudgetProportion(replayNamespace) * float64(totalShards))),
		BalanceBound: r.balanceBound,
		MoveWeight:   r.moveWeight,
		SolveTimeSec: 1,
	}
	for _, shards := range assignments {
		for _, shardID := range shards {
			stats := state.ShardStats[shardID]
			req.Loads[shardID] = stats.SmoothedLoad
			if !stats.LastMoveTime.IsZero() && now.Sub(stats.LastMoveTime) < cooldown {
				req.Frozen = append(req.Frozen, shardID)
			}
		}
	}
	if req.MoveBudget <= 0 {
		return nil, nil
	}

	payload, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if _, err := r.stdin.Write(append(payload, '\n')); err != nil {
		return nil, fmt.Errorf("write to solver: %w", err)
	}
	line, err := r.stdout.ReadBytes('\n')
	if err != nil {
		return nil, fmt.Errorf("read from solver: %w", err)
	}
	var resp solveResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return nil, fmt.Errorf("decode solver response: %w", err)
	}
	if resp.Error != "" {
		return nil, fmt.Errorf("solver: %s", resp.Error)
	}
	return diffAssignments(assignments, resp.Assignment), nil
}

func (r *rebalancerStrategy) Close() error {
	_ = r.stdin.Close()
	return r.cmd.Wait()
}

// diffAssignments returns one move per shard whose executor differs between
// the current assignment and the solver's target assignment.
func diffAssignments(current map[string][]string, target map[string]string) []plan.Move {
	var moves []plan.Move
	for executorID, shards := range current {
		for _, shardID := range shards {
			to, ok := target[shardID]
			if !ok || to == executorID {
				continue
			}
			moves = append(moves, plan.Move{ShardID: shardID, From: executorID, To: to})
		}
	}
	return moves
}
