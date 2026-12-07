package testcluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/invariant"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store/etcd"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store/etcd/etcdclient"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store/etcd/etcdkeys"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store/etcd/executorstore/common"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/store/etcd/testhelper"
)

// etcdLeadershipTerm is etcd's minimum lease TTL, which is the shortest leadership term the etcd leader store accepts.
const etcdLeadershipTerm = 2 * time.Second

// newEtcdBackend returns a backend on a clean etcd prefix, whose revision source is already recording namespace.
func newEtcdBackend(t *testing.T, namespace string) storeBackend {
	t.Helper()

	storeCluster := testhelper.SetupStoreTestCluster(t)
	return storeBackend{
		config:         storeCluster.SDConfig,
		module:         etcd.Module,
		revisions:      startEtcdRevisionSource(t, storeCluster.Client, storeCluster.EtcdPrefix, namespace),
		leadershipTerm: etcdLeadershipTerm,
	}
}

// etcdRevisionSource records the namespace's shard assignment at every committed etcd revision that changes it.
// It reads etcd directly and decodes with the store's own parser, so it sees what was committed,
// independently of the code that wrote it.
type etcdRevisionSource struct {
	client     etcdclient.Client
	etcdPrefix string
	namespace  string
	keyPrefix  string

	cancel context.CancelFunc
	done   chan struct{}

	mu        sync.Mutex
	revisions []invariant.Revision
	// observed is the highest revision the watch has reported.
	observed int64
	err      error
}

// startEtcdRevisionSource starts watching from the current revision. It is stopped when the test ends.
func startEtcdRevisionSource(t *testing.T, client etcdclient.Client, etcdPrefix, namespace string) *etcdRevisionSource {
	t.Helper()

	keyPrefix := etcdkeys.BuildExecutorsPrefix(etcdPrefix, namespace)
	resp, err := client.Get(context.Background(), keyPrefix, clientv3.WithPrefix())
	require.NoError(t, err)

	kvs := make(map[string]*mvccpb.KeyValue, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		kvs[string(kv.Key)] = kv
	}

	ctx, cancel := context.WithCancel(context.Background())
	w := &etcdRevisionSource{
		client:     client,
		etcdPrefix: etcdPrefix,
		namespace:  namespace,
		keyPrefix:  keyPrefix,
		cancel:     cancel,
		done:       make(chan struct{}),
		observed:   resp.Header.Revision,
	}
	watchChan := client.Watch(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithRev(resp.Header.Revision+1))
	go w.run(ctx, watchChan, kvs)
	t.Cleanup(w.stop)

	return w
}

func (w *etcdRevisionSource) run(ctx context.Context, watchChan clientv3.WatchChan, kvs map[string]*mvccpb.KeyValue) {
	defer close(w.done)

	for resp := range watchChan {
		if err := resp.Err(); err != nil {
			if ctx.Err() == nil {
				w.fail(fmt.Errorf("watch: %w", err))
			}
			return
		}

		// Events are ordered by revision, and one transaction's events share a revision.
		for start := 0; start < len(resp.Events); {
			revision := resp.Events[start].Kv.ModRevision
			end := start
			assignmentChanged := false
			for ; end < len(resp.Events) && resp.Events[end].Kv.ModRevision == revision; end++ {
				event := resp.Events[end]
				key := string(event.Kv.Key)
				if event.Type == mvccpb.DELETE {
					delete(kvs, key)
				} else {
					kvs[key] = event.Kv
				}
				assignmentChanged = assignmentChanged || w.isAssignmentKey(key)
			}
			start = end

			if !assignmentChanged {
				continue
			}
			if err := w.recordRevision(revision, kvs); err != nil {
				w.fail(err)
				return
			}
		}

		w.mu.Lock()
		w.observed = max(w.observed, resp.Header.Revision)
		w.mu.Unlock()
	}
}

func (w *etcdRevisionSource) isAssignmentKey(key string) bool {
	_, keyType, err := etcdkeys.ParseExecutorKey(w.etcdPrefix, w.namespace, key)
	return err == nil && keyType == etcdkeys.ExecutorAssignedStateKey
}

func (w *etcdRevisionSource) recordRevision(revision int64, kvs map[string]*mvccpb.KeyValue) error {
	_, assignedStates, err := common.ParseExecutorAssignmentKVs(w.etcdPrefix, w.namespace, slices.Collect(maps.Values(kvs)))
	if err != nil {
		return fmt.Errorf("parse assignments at revision %d: %w", revision, err)
	}

	assignments := make(map[string][]string, len(assignedStates))
	for executorID, assignedState := range assignedStates {
		assignments[executorID] = slices.Sorted(maps.Keys(assignedState.AssignedShards))
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	w.revisions = append(w.revisions, invariant.Revision{Revision: revision, Assignments: assignments})
	return nil
}

func (w *etcdRevisionSource) fail(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.err = errors.Join(w.err, err)
}

// Revisions returns the recorded revisions.
func (w *etcdRevisionSource) Revisions() []invariant.Revision {
	_, revisions, _ := w.snapshot()
	return revisions
}

// Sync waits until the watch has seen every revision committed so far, and fails the test if the watch has hit an error.
func (w *etcdRevisionSource) Sync(t *testing.T) {
	t.Helper()

	resp, err := w.client.Get(context.Background(), w.keyPrefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	require.NoError(t, err)
	target := resp.Header.Revision

	WaitFor(t, func() error {
		observed, _, err := w.snapshot()
		if err != nil || observed >= target {
			return nil
		}
		// A watch only reports revisions that touch its keys, so ask etcd to report its progress.
		if err := w.client.RequestProgress(context.Background()); err != nil {
			return fmt.Errorf("request watch progress: %w", err)
		}
		return fmt.Errorf("assignment watch has seen revision %d, want %d", observed, target)
	})

	if _, _, err := w.snapshot(); err != nil {
		t.Errorf("record shard assignments: %v", err)
	}
}

// snapshot returns the highest observed revision, the recorded revisions and any watch error.
func (w *etcdRevisionSource) snapshot() (int64, []invariant.Revision, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.observed, slices.Clone(w.revisions), w.err
}

func (w *etcdRevisionSource) stop() {
	w.cancel()
	<-w.done
}
