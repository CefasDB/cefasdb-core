package replication_test

import (
	"errors"
	"testing"
	"time"

	craft "github.com/CefasDb/cefasdb/internal/replication"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/wait"
)

// TestReplicateInTerm writes keys that are only right in one term.
func TestReplicateInTerm(t *testing.T) {
	// The lead moves only when the test says so: with the usual 50 ms a node loses it by chance on a slow computer.
	nodes := startClusterWith(t, pebble.Options{}, func(cfg *craft.Config, _ *pebble.DB) {
		cfg.HeartbeatMS, cfg.ElectionMS, cfg.LeaderLeaseMS = 1000, 1000, 500
	})
	defer func() {
		for _, n := range nodes {
			n.close()
		}
	}()
	first := waitLeader(t, nodes)
	follower := (first + 1) % len(nodes)
	term := nodes[first].raft.Term()
	if err := nodes[first].storage.SetInTerm([]byte("cefas/data/a"), []byte("1"), term); err != nil {
		t.Fatal(err)
	}
	if err := nodes[first].storage.SetInTerm([]byte("cefas/data/a"), []byte("2"), term-1); !errors.Is(err, craft.ErrTermChanged) {
		t.Fatalf("a write for the term before: error %v", err)
	}
	if err := nodes[follower].storage.SetInTerm([]byte("cefas/data/a"), []byte("3"), term); !errors.Is(err, craft.ErrNotLeader) {
		t.Fatalf("a write on a follower: error %v", err)
	}

	// The lead goes away and comes back.
	for _, to := range []int{follower, first} {
		wait.Eventually(t, func() bool {
			now := waitLeader(t, nodes)
			if now != to {
				_ = nodes[now].raft.TransferLeadership(nodes[to].id, nodes[to].bind, time.Second)
			}
			return nodes[to].raft.IsLeader()
		}, 10*time.Second, 20*time.Millisecond, "the lead does not move")
	}
	if err := nodes[first].storage.SetInTerm([]byte("cefas/data/a"), []byte("4"), term); !errors.Is(err, craft.ErrTermChanged) {
		t.Fatalf("a write for the first term: error %v", err)
	}
	if err := nodes[first].storage.SetInTerm([]byte("cefas/data/b"), []byte("5"), nodes[first].raft.Term()); err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		wait.Eventually(t, func() bool {
			_, err := n.storage.Get([]byte("cefas/data/b"))
			return err == nil
		}, 10*time.Second, 10*time.Millisecond, "no value on %s", n.id)
		if v, err := n.storage.Get([]byte("cefas/data/a")); err != nil || string(v) != "1" {
			t.Errorf("%s has %q, error %v, want the value of the first write", n.id, v, err)
		}
	}
}

// TestReplicateInTermWithoutRaft: with one node there is no term.
func TestReplicateInTermWithoutRaft(t *testing.T) {
	db, err := pebble.Open(pebble.Options{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.SetInTerm([]byte("cefas/data/a"), []byte("1"), 7); err != nil {
		t.Fatal(err)
	}
	if v, err := db.Get([]byte("cefas/data/a")); err != nil || string(v) != "1" {
		t.Fatalf("value %q, error %v", v, err)
	}
}
