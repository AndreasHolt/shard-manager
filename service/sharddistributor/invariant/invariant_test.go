package invariant

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func at(seconds int) time.Time {
	return t0.Add(time.Duration(seconds) * time.Second)
}

func started(seconds int, executorID, shardID string) ShardEvent {
	return ShardEvent{Time: at(seconds), Kind: ShardStarted, ExecutorID: executorID, ShardID: shardID}
}

func stopped(seconds int, executorID, shardID string) ShardEvent {
	return ShardEvent{Time: at(seconds), Kind: ShardStopped, ExecutorID: executorID, ShardID: shardID}
}

func TestCheckSingleOwnerInStore(t *testing.T) {
	tests := []struct {
		name      string
		revisions []Revision
		want      []Violation
	}{
		{
			name: "every shard has one owner",
			revisions: []Revision{
				{Revision: 1, Assignments: map[string][]string{"a": {"0", "1"}, "b": {"2"}}},
				{Revision: 2, Assignments: map[string][]string{"a": {"0"}, "b": {"1", "2"}, "c": nil}},
			},
		},
		{
			name: "a shard with two owners in one revision",
			revisions: []Revision{
				{Revision: 1, Assignments: map[string][]string{"a": {"0"}, "b": {"1"}}},
				{Revision: 2, Assignments: map[string][]string{"a": {"0", "1"}, "b": {"1"}, "c": {"1"}}},
			},
			want: []Violation{{
				Rule:        RuleSingleOwnerInStore,
				ShardID:     "1",
				ExecutorIDs: []string{"a", "b", "c"},
				Revision:    2,
				Message:     "assigned to 3 executors at revision 2",
			}},
		},
		{
			name: "a shard listed twice for one executor is one owner",
			revisions: []Revision{
				{Revision: 1, Assignments: map[string][]string{"a": {"0", "0"}}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, CheckSingleOwnerInStore(tt.revisions))
		})
	}
}

func TestOverlaps(t *testing.T) {
	tests := []struct {
		name          string
		events        []ShardEvent
		end           time.Time
		wantOverlaps  []Overlap
		wantMalformed []Violation
	}{
		{
			name: "a clean handover has no overlap",
			events: []ShardEvent{
				started(0, "a", "0"),
				stopped(5, "a", "0"),
				started(5, "b", "0"),
			},
			end: at(10),
		},
		{
			name: "the new owner starts before the old one stops",
			events: []ShardEvent{
				started(0, "a", "0"),
				started(3, "b", "0"),
				stopped(5, "a", "0"),
			},
			end: at(10),
			wantOverlaps: []Overlap{
				{ShardID: "0", ExecutorIDs: []string{"a", "b"}, Start: at(3), End: at(5)},
			},
		},
		{
			name: "a third executor joins an overlap and it ends when one runner is left",
			events: []ShardEvent{
				started(0, "a", "0"),
				started(1, "b", "0"),
				started(2, "c", "0"),
				stopped(3, "a", "0"),
				stopped(4, "b", "0"),
			},
			end: at(10),
			wantOverlaps: []Overlap{
				{ShardID: "0", ExecutorIDs: []string{"a", "b", "c"}, Start: at(1), End: at(4)},
			},
		},
		{
			name: "an overlap still running at the end is open",
			events: []ShardEvent{
				started(0, "a", "0"),
				started(2, "b", "0"),
			},
			end: at(10),
			wantOverlaps: []Overlap{
				{ShardID: "0", ExecutorIDs: []string{"a", "b"}, Start: at(2), End: at(10), Open: true},
			},
		},
		{
			name: "events out of order are sorted by time",
			events: []ShardEvent{
				stopped(5, "a", "0"),
				started(3, "b", "0"),
				started(0, "a", "0"),
			},
			end: at(10),
			wantOverlaps: []Overlap{
				{ShardID: "0", ExecutorIDs: []string{"a", "b"}, Start: at(3), End: at(5)},
			},
		},
		{
			name: "overlaps of different shards are ordered by start",
			events: []ShardEvent{
				started(0, "a", "1"),
				started(0, "a", "0"),
				started(4, "b", "1"),
				started(2, "b", "0"),
			},
			end: at(10),
			wantOverlaps: []Overlap{
				{ShardID: "0", ExecutorIDs: []string{"a", "b"}, Start: at(2), End: at(10), Open: true},
				{ShardID: "1", ExecutorIDs: []string{"a", "b"}, Start: at(4), End: at(10), Open: true},
			},
		},
		{
			name: "starting a running shard and stopping a stopped one are malformed",
			events: []ShardEvent{
				started(0, "a", "0"),
				started(1, "a", "0"),
				stopped(2, "b", "0"),
			},
			end: at(10),
			wantMalformed: []Violation{
				{Rule: RuleWellFormedEvents, ShardID: "0", ExecutorIDs: []string{"a"}, Time: at(1), Message: "started a shard it already runs"},
				{Rule: RuleWellFormedEvents, ShardID: "0", ExecutorIDs: []string{"b"}, Time: at(2), Message: "stopped a shard it does not run"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			overlaps, malformed := Overlaps(tt.events, tt.end)
			assert.Equal(t, tt.wantOverlaps, overlaps)
			assert.Equal(t, tt.wantMalformed, malformed)
		})
	}
}

func TestCheckOverlapWithinWindow(t *testing.T) {
	overlaps := []Overlap{
		{ShardID: "0", ExecutorIDs: []string{"a", "b"}, Start: at(0), End: at(5)},
		{ShardID: "1", ExecutorIDs: []string{"a", "b"}, Start: at(0), End: at(6)},
		{ShardID: "2", ExecutorIDs: []string{"a", "b"}, Start: at(1), End: at(10), Open: true},
	}

	got := CheckOverlapWithinWindow(overlaps, 5*time.Second)

	assert.Equal(t, []Violation{
		{
			Rule:        RuleOverlapWithinWindow,
			ShardID:     "1",
			ExecutorIDs: []string{"a", "b"},
			Time:        at(0),
			Message:     "ran on several executors, the overlap lasted 6s, longer than the 5s handover window",
		},
		{
			Rule:        RuleOverlapWithinWindow,
			ShardID:     "2",
			ExecutorIDs: []string{"a", "b"},
			Time:        at(1),
			Message:     "ran on several executors, the overlap was still open after 9s, longer than the 5s handover window",
		},
	}, got)
}

func TestCheckEventuallyRunning(t *testing.T) {
	final := Revision{Revision: 7, Assignments: map[string][]string{
		"a": {"0", "1", "2"},
		"b": {"3", "4"},
		"c": {"4"},
	}}
	events := []ShardEvent{
		started(0, "a", "0"),
		started(0, "a", "1"),
		started(1, "b", "1"),
		started(0, "b", "2"),
		started(0, "b", "3"),
		stopped(2, "b", "3"),
	}

	tests := []struct {
		name     string
		expected []string
		want     []Violation
	}{
		{
			name:     "a shard running only on its owner passes",
			expected: []string{"0"},
		},
		{
			name:     "a shard also running on another executor",
			expected: []string{"1"},
			want: []Violation{{
				Rule: RuleEventuallyRunning, ShardID: "1", ExecutorIDs: []string{"a", "b"}, Revision: 7,
				Message: `runs on the wrong executors, its stored owner is "a"`,
			}},
		},
		{
			name:     "a shard running only on a former owner",
			expected: []string{"2"},
			want: []Violation{{
				Rule: RuleEventuallyRunning, ShardID: "2", ExecutorIDs: []string{"b"}, Revision: 7,
				Message: `runs on the wrong executors, its stored owner is "a"`,
			}},
		},
		{
			name:     "a stopped shard",
			expected: []string{"3"},
			want: []Violation{{
				Rule: RuleEventuallyRunning, ShardID: "3", ExecutorIDs: []string{}, Revision: 7,
				Message: `is not running, its stored owner is "b"`,
			}},
		},
		{
			name:     "a shard with two stored owners",
			expected: []string{"4"},
			want: []Violation{{
				Rule: RuleEventuallyRunning, ShardID: "4", ExecutorIDs: []string{}, Revision: 7,
				Message: "has 2 owners in the final revision 7, want 1",
			}},
		},
		{
			name:     "an unassigned shard, listed twice",
			expected: []string{"5", "5"},
			want: []Violation{{
				Rule: RuleEventuallyRunning, ShardID: "5", ExecutorIDs: []string{}, Revision: 7,
				Message: "has 0 owners in the final revision 7, want 1",
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, CheckEventuallyRunning(final, tt.expected, events))
		})
	}
}

func TestCheck(t *testing.T) {
	history := History{
		Revisions: []Revision{
			{Revision: 1, Assignments: map[string][]string{"a": {"0", "1"}}},
			{Revision: 2, Assignments: map[string][]string{"a": {"0", "1"}, "b": {"1"}}},
			{Revision: 3, Assignments: map[string][]string{"a": {"0"}, "b": {"1"}}},
		},
		Events: []ShardEvent{
			started(0, "a", "0"),
			started(0, "a", "1"),
			started(2, "b", "1"),
			stopped(4, "a", "1"),
			stopped(5, "b", "2"),
		},
		End: at(10),
	}

	tests := []struct {
		name      string
		cfg       Config
		wantRules []Rule
	}{
		{
			name:      "every rule runs",
			cfg:       Config{HandoverWindow: time.Second, ExpectedShards: []string{"0", "1"}},
			wantRules: []Rule{RuleSingleOwnerInStore, RuleWellFormedEvents, RuleOverlapWithinWindow},
		},
		{
			name:      "no expected shards skips the eventual rule and a wide window allows the overlap",
			cfg:       Config{HandoverWindow: 5 * time.Second},
			wantRules: []Rule{RuleSingleOwnerInStore, RuleWellFormedEvents},
		},
		{
			name:      "an expected shard that never ran",
			cfg:       Config{HandoverWindow: 5 * time.Second, ExpectedShards: []string{"0", "1", "2"}},
			wantRules: []Rule{RuleSingleOwnerInStore, RuleWellFormedEvents, RuleEventuallyRunning},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotRules []Rule
			for _, violation := range Check(history, tt.cfg) {
				gotRules = append(gotRules, violation.Rule)
			}
			assert.Equal(t, tt.wantRules, gotRules)
		})
	}
}

func TestCheckEmptyHistory(t *testing.T) {
	assert.Empty(t, Check(History{}, Config{HandoverWindow: time.Second}))

	violations := Check(History{}, Config{ExpectedShards: []string{"0"}})
	assert.Equal(t, []Rule{RuleEventuallyRunning}, []Rule{violations[0].Rule})
	assert.Len(t, violations, 1)
}

func TestViolationString(t *testing.T) {
	violation := Violation{Rule: RuleSingleOwnerInStore, ShardID: "1", ExecutorIDs: []string{"a", "b"}, Message: "assigned to 2 executors at revision 2"}
	assert.Equal(t, `single-owner-in-store: shard "1" on executors [a, b]: assigned to 2 executors at revision 2`, violation.String())
}
