// Package invariant checks a recorded run of the shard distributor against its correctness rules.
//
// The checks only read a history, so integration tests, simulations and canaries can all
// record what happened in their own way and share the same verdict.
//
// Ownership has two levels with different guarantees:
//   - In the store a shard is never assigned to more than one executor, in any committed revision.
//   - Running ownership is eventual: during a handover two executors may run the same shard,
//     but only for a bounded window, and once the system is quiet every shard runs on exactly
//     its stored owner.
package invariant

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// Rule names a rule a history can violate.
type Rule string

const (
	// RuleSingleOwnerInStore requires every committed revision to assign each shard to at most one executor.
	RuleSingleOwnerInStore Rule = "single-owner-in-store"
	// RuleOverlapWithinWindow requires every period in which a shard runs on several executors
	// to be no longer than the handover window.
	RuleOverlapWithinWindow Rule = "overlap-within-window"
	// RuleEventuallyRunning requires every expected shard to run on exactly its stored owner at the end of the history.
	RuleEventuallyRunning Rule = "eventually-running"
	// RuleWellFormedEvents requires an executor to start a shard only when it is not running it,
	// and to stop a shard only when it is.
	RuleWellFormedEvents Rule = "well-formed-events"
)

// Revision is the committed shard assignment of one namespace at one version of the store.
type Revision struct {
	// Revision identifies the store version. It is opaque, except that it increases with every commit.
	// Recorded revisions need not be consecutive, since a source may record only the commits that change the assignment.
	Revision int64
	// Assignments maps an executor ID to the IDs of the shards assigned to it.
	Assignments map[string][]string
}

// EventKind says whether an executor started or stopped running a shard.
type EventKind int

const (
	ShardStarted EventKind = iota + 1
	ShardStopped
)

func (k EventKind) String() string {
	switch k {
	case ShardStarted:
		return "started"
	case ShardStopped:
		return "stopped"
	default:
		return fmt.Sprintf("EventKind(%d)", int(k))
	}
}

// ShardEvent records that an executor started or stopped running a shard.
type ShardEvent struct {
	Time       time.Time
	Kind       EventKind
	ExecutorID string
	ShardID    string
}

// History is everything recorded during a run.
type History struct {
	// Revisions are the committed assignments, in commit order.
	Revisions []Revision
	// Events are the shard starts and stops reported by executors. Events with equal times keep their order.
	Events []ShardEvent
	// End is when recording stopped. Overlaps still open at End are measured up to it.
	End time.Time
}

// Config holds the parameters of the rules that need them.
type Config struct {
	// HandoverWindow is the longest a shard may run on more than one executor.
	HandoverWindow time.Duration
	// ExpectedShards must all run on their stored owner at the end of the history.
	// It should leave out drained shards. Leave it empty to skip RuleEventuallyRunning.
	ExpectedShards []string
}

// Violation is one breach of a rule.
type Violation struct {
	Rule        Rule
	ShardID     string
	ExecutorIDs []string
	// Revision is the store version of a RuleSingleOwnerInStore violation.
	Revision int64
	// Time is when the violation started, for violations found in the events.
	Time    time.Time
	Message string
}

func (v Violation) String() string {
	return fmt.Sprintf("%s: shard %q on executors [%s]: %s", v.Rule, v.ShardID, strings.Join(v.ExecutorIDs, ", "), v.Message)
}

// Overlap is a period in which a shard ran on more than one executor.
type Overlap struct {
	ShardID string
	// ExecutorIDs are all executors that ran the shard during the period, sorted.
	ExecutorIDs []string
	Start       time.Time
	End         time.Time
	// Open is true when the overlap had not ended by the end of the history.
	Open bool
}

// Duration is how long the shard ran on more than one executor.
func (o Overlap) Duration() time.Duration {
	return o.End.Sub(o.Start)
}

// Check applies every rule to the history.
func Check(history History, cfg Config) []Violation {
	violations := CheckSingleOwnerInStore(history.Revisions)

	overlaps, malformed := Overlaps(history.Events, history.End)
	violations = append(violations, malformed...)
	violations = append(violations, CheckOverlapWithinWindow(overlaps, cfg.HandoverWindow)...)

	if len(cfg.ExpectedShards) > 0 {
		var final Revision
		if len(history.Revisions) > 0 {
			final = history.Revisions[len(history.Revisions)-1]
		}
		violations = append(violations, CheckEventuallyRunning(final, cfg.ExpectedShards, history.Events)...)
	}
	return violations
}

// CheckSingleOwnerInStore reports every revision that assigns a shard to more than one executor.
func CheckSingleOwnerInStore(revisions []Revision) []Violation {
	var violations []Violation
	for _, revision := range revisions {
		owners := ownersByShard(revision)
		for _, shardID := range sortedKeys(owners) {
			executors := owners[shardID]
			if len(executors) < 2 {
				continue
			}
			violations = append(violations, Violation{
				Rule:        RuleSingleOwnerInStore,
				ShardID:     shardID,
				ExecutorIDs: executors,
				Revision:    revision.Revision,
				Message:     fmt.Sprintf("assigned to %d executors at revision %d", len(executors), revision.Revision),
			})
		}
	}
	return violations
}

// Overlaps replays the events and returns every period in which a shard ran on more than one
// executor, ordered by start time. Overlaps still open at end are closed at end.
// It also returns a RuleWellFormedEvents violation for each start of a shard the executor
// already runs and each stop of a shard it does not run; those events are otherwise ignored.
func Overlaps(events []ShardEvent, end time.Time) ([]Overlap, []Violation) {
	var (
		overlaps  []Overlap
		malformed []Violation
	)
	running := make(map[string]map[string]struct{})
	open := make(map[string]*Overlap)

	for _, event := range sortedEvents(events) {
		executors := running[event.ShardID]
		if executors == nil {
			executors = make(map[string]struct{})
			running[event.ShardID] = executors
		}
		_, isRunning := executors[event.ExecutorID]

		switch event.Kind {
		case ShardStarted:
			if isRunning {
				malformed = append(malformed, malformedEvent(event, "started a shard it already runs"))
				continue
			}
			executors[event.ExecutorID] = struct{}{}
			if overlap := open[event.ShardID]; overlap != nil {
				overlap.ExecutorIDs = appendSortedUnique(overlap.ExecutorIDs, event.ExecutorID)
			} else if len(executors) > 1 {
				open[event.ShardID] = &Overlap{ShardID: event.ShardID, ExecutorIDs: sortedKeys(executors), Start: event.Time}
			}
		case ShardStopped:
			if !isRunning {
				malformed = append(malformed, malformedEvent(event, "stopped a shard it does not run"))
				continue
			}
			delete(executors, event.ExecutorID)
			if overlap := open[event.ShardID]; overlap != nil && len(executors) < 2 {
				overlap.End = event.Time
				overlaps = append(overlaps, *overlap)
				delete(open, event.ShardID)
			}
		default:
			malformed = append(malformed, malformedEvent(event, fmt.Sprintf("unknown event kind %s", event.Kind)))
		}
	}

	for _, shardID := range sortedKeys(open) {
		overlap := open[shardID]
		overlap.End = end
		overlap.Open = true
		overlaps = append(overlaps, *overlap)
	}
	sort.SliceStable(overlaps, func(i, j int) bool { return overlaps[i].Start.Before(overlaps[j].Start) })
	return overlaps, malformed
}

// CheckOverlapWithinWindow reports every overlap that lasted longer than window.
func CheckOverlapWithinWindow(overlaps []Overlap, window time.Duration) []Violation {
	var violations []Violation
	for _, overlap := range overlaps {
		if overlap.Duration() <= window {
			continue
		}
		state := "lasted"
		if overlap.Open {
			state = "was still open after"
		}
		violations = append(violations, Violation{
			Rule:        RuleOverlapWithinWindow,
			ShardID:     overlap.ShardID,
			ExecutorIDs: overlap.ExecutorIDs,
			Time:        overlap.Start,
			Message:     fmt.Sprintf("ran on several executors, the overlap %s %s, longer than the %s handover window", state, overlap.Duration(), window),
		})
	}
	return violations
}

// CheckEventuallyRunning reports every expected shard that, after all events, is not running
// on exactly the executor the final revision assigns it to.
func CheckEventuallyRunning(final Revision, expectedShards []string, events []ShardEvent) []Violation {
	owners := ownersByShard(final)
	running := runningAtEnd(events)

	var violations []Violation
	for _, shardID := range sortedUnique(expectedShards) {
		runners := sortedKeys(running[shardID])
		stored := owners[shardID]

		var message string
		switch {
		case len(stored) != 1:
			message = fmt.Sprintf("has %d owners in the final revision %d, want 1", len(stored), final.Revision)
		case len(runners) == 0:
			message = fmt.Sprintf("is not running, its stored owner is %q", stored[0])
		case len(runners) > 1 || runners[0] != stored[0]:
			message = fmt.Sprintf("runs on the wrong executors, its stored owner is %q", stored[0])
		default:
			continue
		}
		violations = append(violations, Violation{
			Rule:        RuleEventuallyRunning,
			ShardID:     shardID,
			ExecutorIDs: runners,
			Revision:    final.Revision,
			Message:     message,
		})
	}
	return violations
}

// runningAtEnd returns, per shard, the executors running it after all events. Malformed events are ignored.
func runningAtEnd(events []ShardEvent) map[string]map[string]struct{} {
	running := make(map[string]map[string]struct{})
	for _, event := range sortedEvents(events) {
		executors := running[event.ShardID]
		if executors == nil {
			executors = make(map[string]struct{})
			running[event.ShardID] = executors
		}
		switch event.Kind {
		case ShardStarted:
			executors[event.ExecutorID] = struct{}{}
		case ShardStopped:
			delete(executors, event.ExecutorID)
		}
	}
	return running
}

// ownersByShard inverts a revision into the sorted, de-duplicated owners of each shard.
func ownersByShard(revision Revision) map[string][]string {
	owners := make(map[string][]string)
	for executorID, shardIDs := range revision.Assignments {
		for _, shardID := range shardIDs {
			owners[shardID] = appendSortedUnique(owners[shardID], executorID)
		}
	}
	return owners
}

func sortedEvents(events []ShardEvent) []ShardEvent {
	sorted := slices.Clone(events)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Time.Before(sorted[j].Time) })
	return sorted
}

func malformedEvent(event ShardEvent, message string) Violation {
	return Violation{
		Rule:        RuleWellFormedEvents,
		ShardID:     event.ShardID,
		ExecutorIDs: []string{event.ExecutorID},
		Time:        event.Time,
		Message:     message,
	}
}

func appendSortedUnique(sorted []string, value string) []string {
	index, found := slices.BinarySearch(sorted, value)
	if found {
		return sorted
	}
	return slices.Insert(sorted, index, value)
}

func sortedUnique(values []string) []string {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	return slices.Compact(sorted)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
