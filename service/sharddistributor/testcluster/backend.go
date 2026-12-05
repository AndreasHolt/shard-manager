package testcluster

import (
	"testing"
	"time"

	"go.uber.org/fx"

	"github.com/cadence-workflow/shard-manager/service/sharddistributor/config"
	"github.com/cadence-workflow/shard-manager/service/sharddistributor/invariant"
)

// storeBackend is the storage a cluster runs on.
type storeBackend struct {
	// config has the store sections filled in. The cluster sets the rest.
	config config.ShardDistribution
	// module provides the store and the leader store.
	module fx.Option
	// revisions is already recording, so it sees every assignment the server commits.
	revisions revisionSource
	// leadershipTerm is the shortest leadership term the leader store accepts.
	leadershipTerm time.Duration
}

// revisionSource records every shard assignment the store commits for a namespace.
type revisionSource interface {
	// Revisions returns the assignments committed so far, in commit order.
	Revisions() []invariant.Revision
	// Sync blocks until every assignment committed before the call is in Revisions,
	// and fails the test if the source has hit an error.
	Sync(t *testing.T)
}
