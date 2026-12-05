package integrationtest

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/invariant"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/testcluster"
)

const (
	// scheduleSeedsEnv lists the seeds to run, such as "17", "1-200" or "3,9,41". The test is skipped without it.
	scheduleSeedsEnv = "SCHEDULE_SEEDS"
	// scheduleDurationEnv is how much schedule time each seed runs for, such as "20s".
	scheduleDurationEnv = "SCHEDULE_DURATION"

	defaultScheduleDuration = 20 * time.Second

	maxAliveExecutors = 5
	maxActionGap      = 2 * time.Second
	minCut            = 300 * time.Millisecond
	maxCut            = 1500 * time.Millisecond
	minFlakyPeriod    = 500 * time.Millisecond
	maxFlakyPeriod    = 4 * time.Second
	// settleTime is a heartbeat timeout plus two process periods, so every move the end state needs is committed.
	settleTime = 7 * time.Second
	// reportedOverlaps is how many of the longest overlaps a failure report lists.
	reportedOverlaps = 5
)

// TestRandomSchedule runs a cluster through a random schedule of executor starts and kills, host drains,
// leader failovers and transient network faults, one subtest per seed, and checks that it ends with every
// shard on its owner and no invariant broken on the way.
func TestRandomSchedule(t *testing.T) {
	seedsSpec := os.Getenv(scheduleSeedsEnv)
	if seedsSpec == "" {
		t.Skipf("set %s, such as %s=1-200, to run random schedules", scheduleSeedsEnv, scheduleSeedsEnv)
	}
	seeds, err := parseSeeds(seedsSpec)
	require.NoError(t, err)
	duration := defaultScheduleDuration
	if value := os.Getenv(scheduleDurationEnv); value != "" {
		duration, err = time.ParseDuration(value)
		require.NoError(t, err)
	}

	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			runSchedule(t, seed, duration)
		})
	}
}

// parseSeeds parses a comma-separated list of seeds and inclusive ranges of seeds. Seed 0 is not allowed,
// because the cluster treats it as a request to pick a seed.
func parseSeeds(spec string) ([]int64, error) {
	var seeds []int64
	for _, part := range strings.Split(spec, ",") {
		first, last, isRange := strings.Cut(strings.TrimSpace(part), "-")
		from, err := strconv.ParseInt(first, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse seed %q: %w", part, err)
		}
		to := from
		if isRange {
			if to, err = strconv.ParseInt(last, 10, 64); err != nil {
				return nil, fmt.Errorf("parse seed range %q: %w", part, err)
			}
		}
		if from <= 0 || to < from {
			return nil, fmt.Errorf("invalid seeds %q: seeds are positive and ranges ascend", part)
		}
		for seed := from; seed <= to; seed++ {
			seeds = append(seeds, seed)
		}
	}
	return seeds, nil
}

// schedule picks every action from its own random source and its own record of the cluster,
// never from what the cluster does, so a seed always gives the same actions at the same schedule times.
type schedule struct {
	t       *testing.T
	cluster *testcluster.Cluster
	random  *rand.Rand

	// now is the schedule time: the sum of the waits so far, leaving out the time actions take.
	now       time.Duration
	wallStart time.Time
	log       []string

	executors      []*scheduledExecutor
	nextHost       int
	drainedHosts   []string
	runningServers int
}

type scheduledExecutor struct {
	hostname string
	executor *testcluster.Executor
	drained  bool
	// faultEnd is the schedule time at which the executor's fault heals. Zero means no fault.
	faultEnd time.Duration
}

func runSchedule(t *testing.T, seed int64, duration time.Duration) {
	s := &schedule{t: t, random: rand.New(rand.NewPCG(uint64(seed), 0)), wallStart: time.Now()}
	// Registered before the cluster, so it runs after the cluster's own checks and sees their failures.
	t.Cleanup(func() {
		if t.Failed() && s.cluster != nil {
			s.report(seed, duration)
		}
	})

	s.cluster = testcluster.New(t, testcluster.Options{ServerCount: 2, Seed: seed})
	s.runningServers = 2
	s.startExecutor()
	s.startExecutor()

	for s.now < duration {
		s.act()
		s.advance(time.Duration(s.random.Int64N(int64(maxActionGap))))
	}

	s.heal()
	s.cluster.Wait(t, settleTime)
	s.cluster.RequireShardsOnOwners(t)
}

// act does one action that is valid in the current schedule state.
func (s *schedule) act() {
	actions := []func(){s.faultExecutor}
	alive := len(s.executors)
	if alive < maxAliveExecutors {
		actions = append(actions, s.startExecutor)
	}
	if alive >= 2 {
		actions = append(actions, s.killExecutor)
	}
	if len(s.undrained()) >= 2 {
		actions = append(actions, s.drainHost)
	}
	if len(s.drainedHosts) > 0 {
		actions = append(actions, s.undrainHost)
	}
	if s.runningServers == 2 {
		actions = append(actions, s.stopLeader)
	} else {
		actions = append(actions, s.startServer)
	}
	actions[s.random.IntN(len(actions))]()
}

func (s *schedule) startExecutor() {
	s.nextHost++
	hostname := fmt.Sprintf("host-%d", s.nextHost)
	executor := s.cluster.StartExecutor(s.t, hostname)
	s.executors = append(s.executors, &scheduledExecutor{hostname: hostname, executor: executor})
	s.record("start executor on %s", hostname)
}

func (s *schedule) killExecutor() {
	index := s.random.IntN(len(s.executors))
	killed := s.executors[index]
	s.executors = slices.Delete(s.executors, index, index+1)
	killed.executor.Kill(s.t)
	s.record("kill executor on %s", killed.hostname)
}

func (s *schedule) drainHost() {
	candidates := s.undrained()
	drained := candidates[s.random.IntN(len(candidates))]
	drained.drained = true
	s.drainedHosts = append(s.drainedHosts, drained.hostname)
	s.cluster.DrainHost(s.t, drained.hostname)
	s.record("drain %s", drained.hostname)
}

func (s *schedule) undrainHost() {
	index := s.random.IntN(len(s.drainedHosts))
	hostname := s.drainedHosts[index]
	s.drainedHosts = slices.Delete(s.drainedHosts, index, index+1)
	for _, executor := range s.executors {
		if executor.hostname == hostname {
			executor.drained = false
		}
	}
	s.cluster.UndrainHost(s.t, hostname)
	s.record("undrain %s", hostname)
}

func (s *schedule) stopLeader() {
	stopped := s.cluster.WaitForLeader(s.t)
	leader := s.cluster.StopLeader(s.t)
	s.runningServers--
	s.record("stop the leader [server %d stopped, server %d leads]", stopped, leader)
}

func (s *schedule) startServer() {
	index := s.cluster.StartServer(s.t)
	s.runningServers++
	s.record("start a server [server %d]", index)
}

// faultExecutor gives one executor a transient fault, which heals itself well within the heartbeat timeout
// for a cut-off, and lets enough calls through to keep the executor alive for a flaky network.
func (s *schedule) faultExecutor() {
	target := s.executors[s.random.IntN(len(s.executors))]
	if s.random.IntN(2) == 0 {
		period := randomDuration(s.random, minCut, maxCut)
		target.executor.SetFaults(testcluster.FaultPolicy{DropRequest: 1})
		target.faultEnd = s.now + period
		s.record("cut off %s for %s", target.hostname, period)
		return
	}
	period := randomDuration(s.random, minFlakyPeriod, maxFlakyPeriod)
	target.executor.SetFaults(flakyNetwork)
	target.faultEnd = s.now + period
	s.record("flaky network on %s for %s", target.hostname, period)
}

// advance waits d of schedule time, and heals each fault at the schedule time it ends.
func (s *schedule) advance(d time.Duration) {
	end := s.now + d
	for {
		next := end
		for _, executor := range s.executors {
			if executor.faultEnd > 0 && executor.faultEnd < next {
				next = executor.faultEnd
			}
		}
		if next > s.now {
			s.cluster.Wait(s.t, next-s.now)
			s.now = next
		}
		for _, executor := range s.executors {
			if executor.faultEnd > 0 && executor.faultEnd <= s.now {
				s.healExecutor(executor)
			}
		}
		if s.now >= end {
			return
		}
	}
}

func (s *schedule) healExecutor(executor *scheduledExecutor) {
	executor.executor.SetFaults(testcluster.FaultPolicy{})
	executor.faultEnd = 0
	s.record("heal %s", executor.hostname)
}

// heal clears every fault and undrains every host, so the cluster can settle with every shard on its owner.
func (s *schedule) heal() {
	for _, executor := range s.executors {
		if executor.faultEnd > 0 {
			s.healExecutor(executor)
		}
	}
	for len(s.drainedHosts) > 0 {
		hostname := s.drainedHosts[0]
		s.drainedHosts = s.drainedHosts[1:]
		for _, executor := range s.executors {
			if executor.hostname == hostname {
				executor.drained = false
			}
		}
		s.cluster.UndrainHost(s.t, hostname)
		s.record("undrain %s", hostname)
	}
}

func (s *schedule) undrained() []*scheduledExecutor {
	var undrained []*scheduledExecutor
	for _, executor := range s.executors {
		if !executor.drained {
			undrained = append(undrained, executor)
		}
	}
	return undrained
}

func (s *schedule) record(format string, args ...any) {
	entry := fmt.Sprintf("%8s (wall %8s)  %s",
		s.now.Round(time.Millisecond), time.Since(s.wallStart).Round(time.Millisecond), fmt.Sprintf(format, args...))
	s.log = append(s.log, entry)
}

func (s *schedule) report(seed int64, duration time.Duration) {
	var report strings.Builder
	fmt.Fprintf(&report, "random schedule failed with seed %d\n", seed)
	fmt.Fprintf(&report, "rerun: ETCD=1 %s=%d %s=%s go test -race -run 'TestRandomSchedule/seed=%d$' ./service/sharddistributor/integrationtest/\n",
		scheduleSeedsEnv, seed, scheduleDurationEnv, duration, seed)
	report.WriteString("actions, at schedule time and wall time:\n")
	for _, entry := range s.log {
		fmt.Fprintf(&report, "  %s\n", entry)
	}

	history := s.cluster.History()
	overlaps, _ := invariant.Overlaps(history.Events, history.End)
	slices.SortStableFunc(overlaps, func(a, b invariant.Overlap) int { return cmp.Compare(b.Duration(), a.Duration()) })
	report.WriteString("longest overlaps, at wall time:\n")
	for _, overlap := range overlaps[:min(reportedOverlaps, len(overlaps))] {
		fmt.Fprintf(&report, "  shard %s on [%s] for %s from %s, open at end: %t\n",
			overlap.ShardID, strings.Join(overlap.ExecutorIDs, ", "), overlap.Duration().Round(time.Millisecond),
			overlap.Start.Sub(s.wallStart).Round(time.Millisecond), overlap.Open)
	}
	s.t.Log(report.String())
}

func randomDuration(random *rand.Rand, from, to time.Duration) time.Duration {
	return (from + time.Duration(random.Int64N(int64(to-from)))).Round(10 * time.Millisecond)
}
