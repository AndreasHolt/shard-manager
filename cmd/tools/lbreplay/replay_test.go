package main

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/loadbalancer/plan"
)

func TestParseLoadCSV(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    []loadSample
		wantErr string
	}{
		{
			name:  "two rows",
			input: "2026-03-08 14:00:00,1.5,0\n2026-03-08 14:00:10,2,3\n",
			want: []loadSample{
				{Time: time.Date(2026, 3, 8, 14, 0, 0, 0, time.UTC), Loads: []float64{1.5, 0}},
				{Time: time.Date(2026, 3, 8, 14, 0, 10, 0, time.UTC), Loads: []float64{2, 3}},
			},
		},
		{
			name:    "row with a different shard count",
			input:   "2026-03-08 14:00:00,1,2\n2026-03-08 14:00:10,1\n",
			wantErr: "wrong number of fields",
		},
		{
			name:    "bad load",
			input:   "2026-03-08 14:00:00,abc\n",
			wantErr: "column 2",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseLoadCSV(strings.NewReader(tt.input))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want it to contain %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(tt.want, got) {
				t.Errorf("samples = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestDiffAssignments(t *testing.T) {
	current := map[string][]string{"a": {"s1", "s2"}, "b": {"s3"}}
	tests := []struct {
		name   string
		target map[string]string
		want   []plan.Move
	}{
		{
			name:   "unchanged",
			target: map[string]string{"s1": "a", "s2": "a", "s3": "b"},
		},
		{
			name:   "swap",
			target: map[string]string{"s1": "b", "s2": "a", "s3": "a"},
			want:   []plan.Move{{ShardID: "s1", From: "a", To: "b"}, {ShardID: "s3", From: "b", To: "a"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := diffAssignments(current, tt.target)
			slices.SortFunc(got, func(x, y plan.Move) int { return strings.Compare(x.ShardID, y.ShardID) })
			if len(got) != len(tt.want) || (len(got) > 0 && !reflect.DeepEqual(tt.want, got)) {
				t.Errorf("moves = %+v, want %+v", got, tt.want)
			}
		})
	}
}
