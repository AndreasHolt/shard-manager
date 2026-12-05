package clientcommon

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDesignatedReplica(t *testing.T) {
	all := []string{"e1", "e2", "e3", "e4"}
	designated := DesignatedReplica("7", all)

	others := make([]string, 0, len(all))
	for _, executorID := range all {
		if executorID != designated {
			others = append(others, executorID)
		}
	}

	tests := []struct {
		name      string
		executors []string
		want      string
	}{
		{name: "no replicas", executors: nil, want: ""},
		{name: "one replica", executors: []string{"e2"}, want: "e2"},
		{name: "order does not matter", executors: []string{"e4", "e3", "e2", "e1"}, want: designated},
		{name: "losing another replica keeps the choice", executors: append([]string{designated}, others[1:]...), want: designated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, DesignatedReplica("7", tt.executors))
		})
	}
}

func TestDesignatedReplicaSpreadsOverExecutors(t *testing.T) {
	executors := []string{"e1", "e2", "e3", "e4"}
	counts := make(map[string]int)
	for shard := range 4000 {
		counts[DesignatedReplica(strconv.Itoa(shard), executors)]++
	}
	for _, executorID := range executors {
		assert.InDelta(t, 1000, counts[executorID], 150, executorID)
	}
}
