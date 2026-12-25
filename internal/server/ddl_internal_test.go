package server

import (
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/testutil/ports"
	"github.com/CefasDb/cefasdb/internal/testutil/wait"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// leadOver has the log of a shard whose leader has lost the lead, and does not know that yet.
type leadOver struct {
	*replication.DB
	over atomic.Bool
}

func (l *leadOver) ReplicateInTerm(repr []byte, term uint64) error {
	if l.over.Load() {
		return replication.ErrNotLeader
	}
	return l.DB.ReplicateInTerm(repr, term)
}

// TestNoteAfterTheLead: only what is in the log of a shard counts as noted there. If a leader finds out with its note that its
// lead is over, then the next one has to write it, and the change of the catalog has to wait for that.
func TestNoteAfterTheLead(t *testing.T) {
	t.Parallel()
	addr := ports.Free(t)
	mgr, err := cluster.Open(t.Context(), cluster.Config{
		Root: t.TempDir(), Shards: 2, SelfID: "n1", MuxAddr: addr, Peers: map[string]string{"n1": addr}, Bootstrap: true,
		HeartbeatMS: 200, ElectionMS: 200, LeaderLeaseMS: 200, CommitMS: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	shard0, _ := mgr.Shard(0)
	shard1, _ := mgr.Shard(1)
	log := &leadOver{DB: shard1.Raft}
	shard1.Storage.AttachReplicator(log)
	wait.Eventually(t, func() bool { return shard0.Raft.IsLeader() && shard1.Raft.IsLeader() }, 20*time.Second, 5*time.Millisecond)
	cat, err := catalog.New(shard0.Storage)
	if err != nil {
		t.Fatal(err)
	}
	c := &core{db: shard0.Storage, cat: cat}
	c.attachManager(mgr)

	for i, over := range []bool{false, true, false} {
		if i < 2 {
			if err := cat.Create(types.TableDescriptor{Name: []string{"first", "second"}[i], KeySchema: types.KeySchema{PK: "id"}}); err != nil {
				t.Fatal(err)
			}
		}
		log.over.Store(over)
		want := []uint32{0, 1}
		if over {
			want = []uint32{0}
		}
		noted, err := c.knows(t.Context(), cat.Clock())
		if slices.Sort(noted); err != nil || !slices.Equal(noted, want) {
			t.Errorf("%d: the shards %v have the note (%v), want %v", i, noted, err, want)
		}
	}
}
