// Command lbreplay replays a shard load CSV through a load-balancing strategy
// without running executors or a store, and reports imbalance and moves.
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/config"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "lbreplay:", err)
		os.Exit(1)
	}
}

func run() error {
	csvPath := flag.String("csv", "", "load CSV: a timestamp column, then one load column per shard")
	executors := flag.Int("executors", 10, "number of executors")
	maxRows := flag.Int("rows", 0, "replay only the first N rows (0 = all)")
	strategyName := flag.String("strategy", "greedy", "greedy or rebalancer")
	python := flag.String("python", "python3", "Python interpreter with the rebalancer package installed")
	solverScript := flag.String("solver", "cmd/tools/lbreplay/solver/rebalancer_solver.py", "Rebalancer solver script")
	outPath := flag.String("out", "", "optional per-tick CSV output")
	cooldown := flag.Duration("cooldown", time.Minute, "per-shard cooldown")
	budget := flag.Float64("move-budget", 0.01, "moves per pass as a proportion of shards")
	balanceBound := flag.Float64("balance-bound", 1.15, "rebalancer: executor load above this multiple of the mean is penalised")
	moveWeight := flag.Float64("move-weight", 0.01, "rebalancer: weight of the minimize-movement goal relative to balance")
	flag.Parse()

	if *csvPath == "" {
		return fmt.Errorf("-csv is required")
	}
	f, err := os.Open(*csvPath)
	if err != nil {
		return err
	}
	samples, err := parseLoadCSV(f)
	f.Close()
	if err != nil {
		return err
	}
	if *maxRows > 0 && *maxRows < len(samples) {
		samples = samples[:*maxRows]
	}
	if len(samples) == 0 {
		return fmt.Errorf("no rows in %s", *csvPath)
	}

	cfg := greedyConfig(*cooldown, *budget)
	var s strategy
	switch *strategyName {
	case "greedy":
		s = greedyStrategy{cfg: cfg}
	case "rebalancer":
		rs, err := newRebalancerStrategy(cfg, *python, *solverScript, *balanceBound, *moveWeight)
		if err != nil {
			return err
		}
		defer rs.Close()
		s = rs
	default:
		return fmt.Errorf("unknown strategy %q", *strategyName)
	}

	r := newReplay(cfg, len(samples[0].Loads), *executors)
	results := make([]tickResult, 0, len(samples))
	for _, sample := range samples {
		result, err := r.step(s, sample)
		if err != nil {
			return fmt.Errorf("%s: %w", sample.Time.Format(csvTimeLayout), err)
		}
		results = append(results, result)
	}

	printSummary(s.Name(), *executors, len(samples[0].Loads), results)
	if *outPath != "" {
		return writeTicks(*outPath, s.Name(), results)
	}
	return nil
}

func greedyConfig(cooldown time.Duration, budget float64) config.LoadBalancingGreedyConfig {
	return config.LoadBalancingGreedyConfig{
		PerShardCooldown:          func(string) time.Duration { return cooldown },
		LoadSmoothingTimeConstant: func(string) time.Duration { return time.Minute },
		MoveBudgetProportion:      func(string) float64 { return budget },
		HysteresisUpperBand:       func(string) float64 { return 1.15 },
		HysteresisLowerBand:       func(string) float64 { return 0.90 },
		SevereImbalanceRatio:      func(string) float64 { return 1.3 },
	}
}

func printSummary(name string, executors, shards int, results []tickResult) {
	ratios := make([]float64, len(results))
	smoothed := make([]float64, len(results))
	excess := make([]float64, len(results))
	moves, above := 0, 0
	var solve time.Duration
	for i, r := range results {
		ratios[i] = r.MaxOverMean
		smoothed[i] = r.SmoothedMaxOverMean
		excess[i] = r.MaxOverMean - r.Floor
		moves += r.Moves
		solve += r.SolveTime
		if r.MaxOverMean > r.Floor*1.15 {
			above++
		}
	}
	fmt.Printf("strategy=%s executors=%d shards=%d ticks=%d\n", name, executors, shards, len(results))
	fmt.Printf("  max/mean        p50=%.3f p95=%.3f max=%.3f\n", percentile(ratios, 0.5), percentile(ratios, 0.95), percentile(ratios, 1))
	fmt.Printf("  smoothed        p50=%.3f p95=%.3f\n", percentile(smoothed, 0.5), percentile(smoothed, 0.95))
	fmt.Printf("  above floor     p50=%.3f p95=%.3f\n", percentile(excess, 0.5), percentile(excess, 0.95))
	fmt.Printf("  ticks >15%% over floor: %d of %d\n", above, len(results))
	fmt.Printf("  moves total=%d per tick=%.2f\n", moves, float64(moves)/float64(len(results)))
	fmt.Printf("  plan time total=%s mean=%s\n", solve.Round(time.Millisecond), (solve / time.Duration(len(results))).Round(time.Microsecond))
}

func writeTicks(path, name string, results []tickResult) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	_ = w.Write([]string{"time", "strategy", "max_over_mean", "smoothed_max_over_mean", "floor", "moves", "plan_ms"})
	for _, r := range results {
		_ = w.Write([]string{
			r.Time.Format(csvTimeLayout),
			name,
			strconv.FormatFloat(r.MaxOverMean, 'f', 4, 64),
			strconv.FormatFloat(r.SmoothedMaxOverMean, 'f', 4, 64),
			strconv.FormatFloat(r.Floor, 'f', 4, 64),
			strconv.Itoa(r.Moves),
			strconv.FormatFloat(float64(r.SolveTime.Microseconds())/1000, 'f', 2, 64),
		})
	}
	w.Flush()
	if err := w.Error(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
