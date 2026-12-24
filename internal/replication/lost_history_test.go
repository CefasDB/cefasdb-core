package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// The cases here are those that TestSimulation finds only once in many thousand histories: a
// crash took the last entries from most voters, and what one of them still has contradicts
// what the group does next.

// leaderWith returns a node with entries of a term, which are not those of another one.
func leaderWith(t *testing.T, to, term uint64) *replica {
	t.Helper()
	r := newReplica(t)
	r.start()
	r.writes(1, to, term, 1000)
	r.commit(to)
	return r
}

func (r *replica) wantRowsOf(other *replica) {
	r.t.Helper()
	if got, want := testContents(r.t, r.store), testContents(r.t, other.store); !maps.Equal(got, want) || r.loading {
		r.t.Errorf("the store has %v, and refuses reads: %v; want %v", got, r.loading, want)
	}
}

func (r *replica) lastIndex() uint64 {
	r.t.Helper()
	last, err := r.logs.LastIndex()
	if err != nil {
		r.t.Fatal(err)
	}
	return last
}

// wantBase fails if Raft would begin with another snapshot, or panic because the log lacks an
// entry after it.
func (r *replica) wantBase(index, term uint64) {
	r.t.Helper()
	base := r.fsm.history.base()
	if base.Index != index || base.Term != term {
		r.t.Errorf("Raft begins with the snapshot {%d %d}, want {%d %d}", base.Index, base.Term, index, term)
	}
	for i := base.Index + 1; i <= r.lastIndex(); i++ {
		if err := r.logs.GetLog(i, new(hraft.Log)); err != nil {
			r.t.Errorf("entry %d: %v", i, err)
		}
	}
}

func (r *replica) wantComplete(want bool) {
	r.t.Helper()
	if got, err := r.fsm.history.complete(); err != nil || got != want {
		r.t.Errorf("a new node could begin with what this one has: %v (%v), want %v", got, err, want)
	}
}

// failingLogs is a log that does not get rid of its entries.
type failingLogs struct{ *logStore }

func (failingLogs) discard(func(*pebbledb.Batch) error) error { return errors.New("a crash") }

// TestSnapshotReplacesTheLog: the leader sends a snapshot, and the log of this node ends before
// that, but with lost entries of a later term.
func TestSnapshotReplacesTheLog(t *testing.T) {
	lostEntries := func(t *testing.T) *replica {
		r := newReplica(t)
		r.start()
		r.writes(1, 4, 3, 0)
		r.commit(4)
		r.snapshot(4, 3)
		return r
	}

	t.Run("it goes on", func(t *testing.T) {
		leader, r := leaderWith(t, 27, 2), lostEntries(t)
		if err := r.gets(leader, 27, 2); err != nil {
			t.Fatal(err)
		}
		for _, again := range []bool{false, true} {
			if again && !r.start() {
				t.Error("the store has the snapshot of the leader")
			}
			r.settle(27)
			if got, want := testContents(t, r.store), testContents(t, leader.store); !maps.Equal(got, want) || !r.loading {
				t.Errorf("the store has %v, and refuses reads: %v; want %v", got, r.loading, want)
			}
			r.wantComplete(true)
			if last := r.lastIndex(); last != 0 {
				t.Errorf("the log still ends with entry %d", last)
			}
		}
		r.wantBase(27, 2)

		leader.noop(28, 5)
		r.noop(28, 5)
		r.settle(28) // so what a reader saw in term 3 is lost for good
		r.wantRowsOf(leader)
		r.wantSettled(true)
		for _, node := range []*replica{leader, r} {
			node.writes(29, 30, 5, 1000)
			node.passed = 28
			node.commit(30)
		}
		r.wantRowsOf(leader)
		r.start()
		r.wantBase(27, 2)
		r.settle(30)
		r.wantRowsOf(leader)
		if _, err := r.fsm.Snapshot(); err == nil {
			t.Error("a snapshot before Raft has passed on what the store has")
		}
		r.commit(30)
		r.wantDoubt(false)
	})
	t.Run("the store was in doubt", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 3, 0)
		r.commit(10)
		if err := r.logs.DeleteRange(8, 10); err != nil {
			t.Fatal(err)
		}
		r.wantSettled(false)
		leader := leaderWith(t, 20, 4)
		if err := r.gets(leader, 20, 4); err != nil {
			t.Fatal(err)
		}
		r.wantSettled(true) // there is nothing to compare it with any more
		r.wantRowsOf(leader)
	})
	t.Run("the snapshot is of a later term", func(t *testing.T) {
		leader, r := leaderWith(t, 27, 4), lostEntries(t)
		if err := r.gets(leader, 27, 4); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
		r.wantSettled(true)
	})
	t.Run("a crash comes before the log is gone", func(t *testing.T) {
		leader, r := leaderWith(t, 27, 2), lostEntries(t)
		had := testContents(t, r.store)
		r.fsm.history.logs = failingLogs{r.logs}
		if err := r.gets(leader, 27, 2); err == nil {
			t.Error("no error")
		}
		if !r.loading {
			t.Error("a reader sees rows that the next start does not know")
		}
		r.start() // as if the snapshot had never come
		r.wantBase(4, 3)
		if !r.loading {
			t.Error("a reader sees the rows of the leader, and then those from before again")
		}
		r.settle(4)
		if got := testContents(t, r.store); !maps.Equal(got, had) || r.loading {
			t.Errorf("the store has %v, and refuses reads: %v; want %v", got, r.loading, had)
		}
		if err := r.gets(leader, 27, 2); err != nil {
			t.Fatal(err)
		}
		for _, node := range []*replica{leader, r} {
			node.writes(28, 28, 5, 1000)
			node.commit(28)
		}
		r.wantRowsOf(leader)
	})
	t.Run("then another leader has other entries", func(t *testing.T) {
		// The others have lost the snapshot since. The new leader finds nothing in common with this
		// node, so it sends all.
		r, last := lostEntries(t), leaderWith(t, 30, 6)
		if err := r.gets(leaderWith(t, 27, 4), 27, 4); err != nil {
			t.Fatal(err)
		}
		r.wantSettled(true)
		logs := r.raftLogs(true)
		for _, part := range [][2]uint64{{1, 10}, {11, 25}, {26, 30}} {
			var entries []*hraft.Log
			for i := part[0]; i <= part[1]; i++ {
				var entry hraft.Log
				if err := last.logs.GetLog(i, &entry); err != nil {
					t.Fatal(err)
				}
				entries = append(entries, &entry)
			}
			if err := logs.StoreLogs(entries); err != nil {
				t.Fatal(err)
			}
			r.wantSettled(false)
			r.settle(27)
		}
		r.commit(30) // Raft passes on only those after the snapshot
		r.wantRowsOf(last)
		r.wantSettled(true)
		if err := logs.StoreLogs([]*hraft.Log{r.command(31, 6, 31)}); err != nil {
			t.Fatal(err)
		}
		r.wantSettled(true)
	})
	t.Run("the log is of use only after it", func(t *testing.T) {
		leader, r := leaderWith(t, 27, 5), lostEntries(t)
		if err := r.fsm.history.beginsAt(40); err != nil {
			t.Fatal(err)
		}
		if err := r.gets(leader, 27, 5); err != nil {
			t.Fatal(err)
		}
		r.wantComplete(true)
		r.start()
		r.wantBase(27, 5)
		r.wantRowsOf(leader)
	})
	t.Run("the leader sends it to a new node", func(t *testing.T) {
		leader, r := leaderWith(t, 27, 2), newReplica(t)
		r.start()
		r.fsm.history.logs = failingLogs{r.logs} // there is nothing to take away
		if err := r.gets(leader, 27, 2); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
	})
}

// raftLogs is what Raft uses as the log, on a follower or on a leader.
func (r *replica) raftLogs(follows bool) raftLogs {
	return raftLogs{r.logs, r.fsm, func() bool { return follows }}
}

// entries returns some entries of the log.
func (r *replica) entries(from, to uint64) (entries []*hraft.Log) {
	r.t.Helper()
	for i := from; i <= to; i++ {
		var entry hraft.Log
		if err := r.logs.GetLog(i, &entry); err != nil {
			r.t.Fatal(err)
		}
		entries = append(entries, &entry)
	}
	return entries
}

// TestLogStrays: the log goes on after a snapshot of the leader, but with lost entries. Raft
// remembers where it ends.
func TestLogStrays(t *testing.T) {
	strays := func(t *testing.T) (leader, r *replica) {
		leader, r = leaderWith(t, 30, 5), newReplica(t)
		r.start()
		r.writes(1, 36, 4, 0)
		r.commit(36)
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		r.settle(36)
		r.wantRowsOf(leader)
		r.wantSettled(true)
		if !r.fsm.asksForRows() || r.fsm.needsRows() {
			t.Errorf("the node asks the leader for help: %v, and needs rows: %v", r.fsm.asksForRows(), r.fsm.needsRows())
		}
		if err := r.persists(); err == nil {
			t.Error("a snapshot after an entry that the log does not have")
		}
		if err := r.logs.DeleteRange(1, 20); err != nil || len(r.snaps.metas) != 1 {
			t.Fatal(err)
		} else if first, err := r.logs.FirstIndex(); err != nil || first != 1 {
			t.Errorf("the log begins with entry %d (%v), want 1: no other snapshot has these", first, err)
		}
		return leader, r
	}

	t.Run("the leader sends the next entries", func(t *testing.T) {
		leader, r := strays(t)
		leader.writes(31, 33, 5, 1000)
		leader.commit(33)
		logs := r.raftLogs(true)
		for index, term := range map[uint64]uint64{29: 4, 30: 5, 31: 4} { // Raft compares these with the entries of the leader
			var entry hraft.Log
			if err := logs.GetLog(index, &entry); err != nil || placeOf(&entry) != (place{index, term}) {
				t.Errorf("Raft finds %v (%v), want entry %d of term %d", placeOf(&entry), err, index, term)
			}
		}
		// It can hear that the leader is at entry 33 before it gets the entries.
		if err, _ := r.fsm.Apply(r.entries(31, 31)[0]).(error); !errors.Is(err, errStrays) {
			t.Errorf("a lost entry: %v", err)
		}
		r.passed, r.label = 31, place{31, 4}
		if err := r.persists(); err == nil {
			t.Error("a snapshot after an entry of the log that strays")
		}
		r.wantRowsOf(leaderWith(t, 30, 5))

		if err := logs.DeleteRange(31, 36); err != nil {
			t.Fatal(err)
		}
		if last := r.lastIndex(); last != 0 {
			t.Errorf("the log still ends with entry %d", last)
		}
		if err := logs.StoreLogs(leader.entries(31, 33)); err != nil {
			t.Fatal(err)
		}
		r.settle(31)
		r.commit(33)
		r.wantRowsOf(leader)
		r.wantSettled(true)
		if r.fsm.asksForRows() {
			t.Error("the node still asks the leader for help")
		}
		r.start()
		r.wantBase(30, 5)
		r.commit(33)
		r.wantRowsOf(leader)
	})
	t.Run("the log ends where the snapshot does", func(t *testing.T) {
		leader, r := leaderWith(t, 30, 5), newReplica(t)
		r.start()
		r.writes(1, 30, 4, 0)
		r.commit(30)
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		if !r.fsm.asksForRows() {
			t.Error("Raft cannot go on, and the node does not ask for help")
		}
		// Raft compares what the next leader sends with the end of the log, not with that of the
		// snapshot. So if it takes that, the log is right, and the snapshot has lost writes.
		next := newReplica(t)
		next.start()
		next.writes(1, 30, 4, 0)
		next.writes(31, 33, 6, 500)
		next.commit(33)
		if err := r.raftLogs(true).StoreLogs(next.entries(31, 33)); err != nil {
			t.Fatal(err)
		}
		r.commit(33)
		r.wantRowsOf(next)
		r.wantSettled(true)
		if r.fsm.asksForRows() {
			t.Error("the node still asks the leader for help")
		}
		r.start()
		r.wantBase(0, 0)
		r.commit(33)
		r.wantRowsOf(next)
	})
	t.Run("the node has a snapshot with lost writes", func(t *testing.T) {
		leader, r := newReplica(t), newReplica(t)
		for _, x := range []*replica{leader, r} {
			x.start()
			x.writes(1, 26, 4, 0)
		}
		leader.writes(27, 33, 5, 1000)
		leader.commit(30)
		r.writes(27, 30, 4, 0)
		r.commit(29)
		r.snapshot(29, 4)
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		logs := r.raftLogs(true)
		if err := logs.DeleteRange(1, 20); err != nil { // Raft does that after each snapshot
			t.Fatal(err)
		} else if first, err := r.logs.FirstIndex(); err != nil || first != 1 {
			t.Errorf("the log begins with entry %d (%v), want 1: this log cannot tell which snapshot is right", first, err)
		}
		// The last entry of the log is not that of the snapshot, so the leader goes back to the last common one.
		if err := errors.Join(logs.DeleteRange(27, 30), logs.StoreLogs(leader.entries(27, 33))); err != nil {
			t.Fatal(err)
		}
		leader.commit(33)
		r.settle(33)
		r.wantRowsOf(leader)
		r.wantSettled(true)
		r.wantComplete(true)
		r.start()
		r.wantBase(30, 5)
		r.commit(33)
		r.wantRowsOf(leader)
		r.wantComplete(true)
	})
	t.Run("the leader replaces them", func(t *testing.T) {
		leader, r := strays(t)
		leader.writes(31, 33, 5, 1000)
		leader.commit(33)
		logs := r.raftLogs(true)
		if err := errors.Join(logs.DeleteRange(20, 36), logs.StoreLogs(leader.entries(20, 33))); err != nil {
			t.Fatal(err)
		}
		r.settle(33)
		r.wantRowsOf(leader)
		r.wantSettled(true)
		if r.fsm.asksForRows() {
			t.Error("the node still asks the leader for help")
		}
	})
	t.Run("another leader does not have what the snapshot has", func(t *testing.T) {
		_, r := strays(t)
		next := newReplica(t)
		next.start()
		next.writes(1, 19, 4, 0)
		next.writes(20, 33, 6, 500)
		next.commit(33)
		logs := r.raftLogs(true)
		if err := errors.Join(logs.DeleteRange(20, 36), logs.StoreLogs(next.entries(20, 33))); err != nil {
			t.Fatal(err)
		}
		r.settle(33)
		r.wantRowsOf(next)
		r.wantSettled(true)
	})
	t.Run("the leader sends a later snapshot", func(t *testing.T) {
		leader, r := strays(t)
		leader.writes(31, 37, 5, 1000)
		leader.commit(37)
		if err := r.gets(leader, 37, 5); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
		if last := r.lastIndex(); last != 0 || r.fsm.asksForRows() {
			t.Errorf("the log ends with entry %d, and the node still asks for help: %v", last, r.fsm.asksForRows())
		}
	})
	t.Run("they were not lost after all", func(t *testing.T) {
		_, r := strays(t)
		logs := r.raftLogs(false) // this node leads now
		var entry hraft.Log
		if err := logs.GetLog(30, &entry); err != nil || entry.Term != 4 {
			t.Errorf("the leader finds an entry of term %d (%v), want 4", entry.Term, err)
		}
		if err := logs.StoreLogs([]*hraft.Log{r.command(37, 6, 37)}); err != nil {
			t.Fatal(err)
		}
		r.wantSettled(false)
		r.batches, r.passed = 0, 36
		r.commit(37)
		r.want(37, nil, 1, 37)
		r.wantSettled(true)
	})
	t.Run("the store had writes of a later term", func(t *testing.T) {
		leader, r := leaderWith(t, 30, 5), newReplica(t)
		r.start()
		r.writes(1, 34, 4, 0)
		r.writes(35, 36, 6, 0)
		r.commit(36)
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		r.settle(30)
		if got := testContents(t, r.store); !maps.Equal(got, testContents(t, leader.store)) || !r.loading || r.fsm.needsRows() {
			t.Errorf("the store has %v, refuses reads: %v, and needs rows: %v", got, r.loading, r.fsm.needsRows())
		}
		leader.writes(31, 33, 7, 1000)
		leader.commit(33)
		logs := r.raftLogs(true)
		if err := errors.Join(logs.DeleteRange(31, 36), logs.StoreLogs(leader.entries(31, 33))); err != nil {
			t.Fatal(err)
		}
		r.commit(33)
		r.wantRowsOf(leader)
	})
	t.Run("a start", func(t *testing.T) {
		leader, r := strays(t)
		r.start()
		if got := testContents(t, r.store); !r.loading && !maps.Equal(got, testContents(t, leader.store)) {
			t.Errorf("a reader saw the rows of the leader, and now %v", got)
		}
	})
}

// TestRaftWasFurther: DB.settleLoop asks Raft how far it is, and then compares the store with the
// log. In between, Raft can go on, and the log can lose its end. What Raft has passed on by then does
// not come again, and some of it can still wait for the store.
func TestRaftWasFurther(t *testing.T) {
	const asked = 4 // what Raft said before
	store := func(r *replica, entries []*hraft.Log) {
		t.Helper()
		logs := r.raftLogs(true)
		if last := r.lastIndex(); last >= entries[0].Index {
			if err := logs.DeleteRange(entries[0].Index, last); err != nil {
				t.Fatal(err)
			}
		}
		if err := logs.StoreLogs(entries); err != nil {
			t.Fatal(err)
		}
	}
	// other has the entries of the leader: those up to common as this node, then others.
	other := func(r *replica, common, to uint64) *replica {
		leader := newReplica(t)
		leader.start()
		if err := leader.logs.StoreLogs(r.entries(1, common)); err != nil {
			t.Fatal(err)
		}
		leader.writes(common+1, to, 7, 500)
		leader.commit(to)
		return leader
	}
	// goesOn checks the rows once Raft has passed on the rest of the entries.
	goesOn := func(r, leader *replica) {
		t.Helper()
		r.settle(asked)
		r.commit(r.lastIndex())
		r.wantRowsOf(leader)
		r.wantSettled(true)
	}

	t.Run("the log loses entries that wait", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(5)
		r.settle(5)
		waiting, leader := r.entries(6, 10), other(r, 7, 15)
		r.passed = 10
		store(r, leader.entries(8, 9))
		r.settle(asked)
		r.wantSettled(false)
		for _, e := range waiting {
			r.fsm.Apply(e)
		}
		store(r, leader.entries(10, 15))
		goesOn(r, leader)
	})
	t.Run("the snapshot of the leader is broken", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(10)
		r.settle(10)
		leader := leaderWith(t, 20, 2)
		meta := leader.snapshot(20, 2)
		raw := leader.snaps.raw[meta.ID]
		if err := r.fsm.Restore(openSnapshot{io.NopCloser(bytes.NewReader(raw[:len(raw)/2])), meta}); err == nil {
			t.Fatal("no error")
		}
		r.settle(asked)
		r.writes(11, 12, 1, 0)
		want := newReplica(t)
		want.start()
		want.writes(1, 12, 1, 0)
		want.commit(12)
		goesOn(r, want)
	})
	t.Run("another leader does not have what the snapshot has", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 4, 1, 0)
		r.commit(4)
		r.settle(4)
		leader := other(r, 2, 15)
		if err := r.gets(leaderWith(t, 10, 2), 10, 2); err != nil {
			t.Fatal(err)
		}
		store(r, leader.entries(1, 7))
		r.settle(asked)
		r.wantSettled(false)
		store(r, leader.entries(8, 15))
		goesOn(r, leader)
	})
	t.Run("the log strays, and entries of it wait", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 16, 4, 0)
		r.commit(16)
		r.settle(16)
		leader := leaderWith(t, 10, 5)
		if err := r.gets(leader, 10, 5); err != nil {
			t.Fatal(err)
		}
		waiting := r.entries(11, 13) // Raft takes them for those of the leader
		r.passed = 13
		leader.writes(11, 15, 5, 1000)
		leader.commit(15)
		store(r, leader.entries(11, 12))
		r.settle(asked)
		r.wantSettled(false)
		for _, e := range waiting {
			r.fsm.Apply(e)
		}
		store(r, leader.entries(13, 15))
		goesOn(r, leader)
	})
}

// TestMembersOfTheGroup: Raft takes the members of the group from its last snapshot, and from the
// entries after that. But a snapshot of the leader can be older than a change that the log has
// already. And a crash can take a change from the others that this node has seen as certain.
func TestMembersOfTheGroup(t *testing.T) {
	change := func(index, term uint64, voters ...hraft.ServerID) *hraft.Log {
		return &hraft.Log{Index: index, Term: term, Type: hraft.LogConfiguration, Data: hraft.EncodeConfiguration(configurationOf(voters...))}
	}
	store := func(r *replica, entry *hraft.Log) {
		t.Helper()
		if err := r.logs.StoreLog(entry); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("the snapshot is older than a change", func(t *testing.T) {
		leader, r := leaderWith(t, 30, 5), newReplica(t)
		r.start()
		for _, x := range []*replica{leader, r} {
			if x == r {
				x.writes(1, 30, 5, 1000)
			}
			x.writes(31, 31, 5, 1000)
			store(x, change(32, 5, "n1", "n2", "n3"))
			x.writes(33, 34, 5, 1000)
		}
		r.commit(20)
		before := testContents(t, r.store)
		if err := r.gets(leader, 30, 5); err == nil {
			t.Error("Raft would forget entry 32")
		}
		r.wantSaid("asks for a later snapshot")
		if got := testContents(t, r.store); !maps.Equal(got, before) || r.loading || !r.fsm.asksForRows() {
			t.Errorf("the store has %v, refuses reads: %v, and asks for rows: %v; want %v", got, r.loading, r.fsm.asksForRows(), before)
		}
		leader.commit(34)
		if err := r.gets(leader, 34, 5); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
		if r.fsm.asksForRows() {
			t.Error("it still asks for rows")
		}
	})
	t.Run("the log has a change that is lost", func(t *testing.T) {
		leader, r := leaderWith(t, 30, 5), newReplica(t)
		r.start()
		r.writes(1, 31, 4, 0)
		store(r, change(32, 4, "n1", "n2", "n3"))
		r.commit(32)
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		if r.fsm.strays() == nil {
			t.Error("the log does not stray")
		}
	})
	t.Run("Raft begins with a snapshot", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		store(r, change(2, 8, "n1"))
		r.writes(3, 4, 8, 0)
		store(r, change(5, 8, "n1", "n2"))
		r.writes(6, 7, 8, 0)
		store(r, change(8, 8, "n1", "n2", "n3"))
		r.writes(9, 10, 8, 0)
		for _, c := range []struct {
			name     string
			snapshot place
			members  uint64 // the entry that says who they are, as the snapshot knows
			want     uint64
		}{
			{"the log has its last entry", place{9, 8}, 8, 8},
			{"the log ends before it, and it knows a later change", place{15, 8}, 12, 12},
			{"the log ends before it, but has a change that it does not know", place{15, 8}, 5, 8},
			{"it has lost writes", place{15, 5}, 3, 8},
			{"it has a lost change", place{15, 5}, 12, 8},
			{"it has lost writes, and Raft gets the last change from the log", place{6, 5}, 3, 5},
			{"it has lost writes, and is older than the changes", place{1, 5}, 1, 1},
		} {
			known := &hraft.SnapshotMeta{ID: c.name, Index: c.snapshot.index, Term: c.snapshot.term, Configuration: configurationOf("old"), ConfigurationIndex: c.members}
			r.snaps.metas = []*hraft.SnapshotMeta{known}
			if err := r.fsm.history.begins(); err != nil {
				t.Fatal(err)
			}
			got := r.fsm.history.base()
			voters := map[uint64][]hraft.ServerID{5: {"n1", "n2"}, 8: {"n1", "n2", "n3"}}[c.want]
			if voters == nil || c.want == c.members {
				voters = []hraft.ServerID{"old"}
			}
			if got.ID != c.name || got.ConfigurationIndex != c.want || !(members{Configuration: got.Configuration}).are(configurationOf(voters...)) {
				t.Errorf("%s: Raft begins with the snapshot %q and the members %v of entry %d, want %v of entry %d", c.name, got.ID, got.Configuration.Servers, got.ConfigurationIndex, voters, c.want)
			}
			if known.ConfigurationIndex != c.members {
				t.Errorf("%s: the store of the snapshots now has other members", c.name)
			}
		}
	})
	t.Run("a crash took the last change from the others", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 4, 1, 0)
		store(r, change(5, 1, "n1", "n2"))
		r.writes(6, 10, 1, 0)
		r.commit(10)
		goesBy := func(when string, index uint64, want bool, voters ...hraft.ServerID) {
			t.Helper()
			err := r.persistsWith(members{configurationOf(voters...), index})
			if (err == nil) != want || err != nil && !errors.Is(err, errMisled) {
				t.Errorf("%s: a snapshot with the members %v of entry %d: %v", when, voters, index, err)
			}
			if r.fsm.misled.Load() != !want || r.fsm.asksForRows() != !want || r.fsm.mustNotLead() != !want {
				t.Errorf("%s: Raft goes by the members %v of entry %d, and the node asks for rows: %v", when, voters, index, r.fsm.asksForRows())
			}
			r.fsm.misled.Store(false)
		}
		goesBy("nothing is known", 0, true)
		goesBy("the log says so", 5, true, "n1", "n2")
		goesBy("the log says so in another order", 5, true, "n2", "n1")
		goesBy("the log says something else", 5, false, "n1", "n2", "n3")
		goesBy("the log says nothing", 6, false, "n1", "n2")
		snapshot := r.snapshot(8, 1)
		snapshot.Configuration, snapshot.ConfigurationIndex = configurationOf("n1", "n2"), 5
		r.fsm.history.latest.Store(&place{8, 1})
		if err := r.logs.DeleteRange(1, 8); err != nil {
			t.Fatal(err)
		}
		goesBy("the snapshot says so", 5, true, "n1", "n2")
		goesBy("the snapshot says something else", 5, false, "n1", "n2", "n3")
		goesBy("the snapshot says that it was later", 4, false, "n1", "n2")
		r.snaps.metas = nil
		goesBy("nobody knows", 4, true, "n1")

		// It says so once, until it has the members of the leader.
		r.snaps.metas = []*hraft.SnapshotMeta{snapshot}
		wrong := members{configurationOf("n1", "n2", "n3"), 5}
		r.said.Reset()
		for _, want := range []string{"crash took the last change of the members", ""} {
			if err := r.persistsWith(wrong); !errors.Is(err, errMisled) {
				t.Errorf("a snapshot with members that are lost: %v", err)
			}
			r.wantSaid(want)
			r.said.Reset()
		}
		leader := leaderWith(t, 20, 2)
		if err := r.gets(leader, 20, 2); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
		if r.fsm.asksForRows() {
			t.Error("it has the members of the leader, and still asks for rows")
		}
	})
}

// TestOutdatedSnapshot: it takes long to write a snapshot, and meanwhile the log can lose the
// last entry that it has.
func TestOutdatedSnapshot(t *testing.T) {
	loseEnd := func(r *replica) {
		if err := r.logs.DeleteRange(8, 12); err != nil {
			t.Fatal(err)
		}
	}
	installed := func(r *replica) {
		if err := r.gets(leaderWith(t, 20, 2), 20, 2); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name     string
		change   func(*replica)
		closing  bool
		outdated bool
	}{
		{name: "nothing happens", change: func(*replica) {}},
		{name: "the log loses entries after it", change: func(r *replica) {
			if err := r.logs.DeleteRange(11, 12); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "the log loses entries of it", change: loseEnd, outdated: true},
		{name: "the leader sends one", change: installed, outdated: true},
		{name: "the log loses entries of it in the last moment", change: loseEnd, closing: true, outdated: true},
		{name: "the leader sends one in the last moment", change: installed, closing: true, outdated: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newReplica(t)
			r.start()
			r.writes(1, 12, 1, 0)
			r.commit(10)
			latest := *r.fsm.history.latest.Load()
			snapshot, err := r.fsm.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.Release()
			sink := &testSink{r: r, end: place{10, 1}}
			if c.closing {
				sink.onClose = func() { c.change(r) }
			} else {
				c.change(r)
			}
			err = snapshot.Persist(endingSink{sink, sink.end, members{}})
			if got := errors.Is(err, errOutdated); got != c.outdated || !got && err != nil {
				t.Errorf("Persist: %v", err)
			}
			if sink.canceled != (c.outdated && !c.closing) {
				t.Errorf("canceled: %v", sink.canceled)
			}
			if !c.outdated {
				latest = sink.end
			} else if c.name == "the leader sends one" || c.name == "the leader sends one in the last moment" {
				latest = place{20, 2}
			}
			if got := *r.fsm.history.latest.Load(); got != latest {
				t.Errorf("the last snapshot ends with %v, want %v", got, latest)
			}
			if !c.closing {
				return
			}
			for range 2 {
				if usable, err := r.fsm.history.usable(*sink.meta); err != nil || usable {
					t.Errorf("the node would begin again with the snapshot: %v (%v)", usable, err)
				}
				r.start()
			}
		})
	}
}

type testSink struct {
	bytes.Buffer
	r        *replica
	end      place
	meta     *hraft.SnapshotMeta
	canceled bool
	onClose  func()
}

func (s *testSink) ID() string { return s.meta.ID }

func (s *testSink) Cancel() error {
	s.canceled = true
	return nil
}

func (s *testSink) Close() error {
	s.meta = &hraft.SnapshotMeta{ID: "mine", Index: s.end.index, Term: s.end.term}
	s.r.snaps.add(s.meta, s.Bytes())
	if s.onClose != nil {
		s.onClose()
	}
	return nil
}

// TestSnapshotAfterOtherEntries: the log lost entries that Raft had passed on. It does not pass on
// those that took their place, and would use the old last one for a snapshot, until it has
// passed on something else.
func TestSnapshotAfterOtherEntries(t *testing.T) {
	for _, barrier := range []bool{true, false} {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(4)
		r.snapshot(4, 1)
		r.commit(10)
		if err := r.logs.DeleteRange(7, 10); err != nil {
			t.Fatal(err)
		}
		r.writes(7, 9, 2, 100)
		r.noop(10, 2)
		r.settle(10)
		r.wantSettled(true)
		if err := r.persists(); !errors.Is(err, errOutdated) {
			t.Errorf("a snapshot that would end with a lost entry: %v", err)
		}
		if r.fsm.isAfter(*r.snaps.metas[0]) {
			t.Error("nobody lets Raft pass on something else")
		}
		if barrier {
			if err := r.logs.StoreLog(&hraft.Log{Index: 11, Term: 2, Type: hraft.LogBarrier}); err != nil {
				t.Fatal(err)
			}
		} else if err := r.logs.StoreLog(&hraft.Log{Index: 11, Term: 2, Type: hraft.LogCommand}); err != nil {
			t.Fatal(err)
		}
		r.commit(11)
		if err := r.persists(); err != nil {
			t.Errorf("barrier %v: %v", barrier, err)
		}
		if got := r.fsm.isAfter(*r.snaps.metas[0]); got == barrier {
			t.Errorf("barrier %v: a snapshot is after the old one: %v", barrier, got) // of a barrier, the store knows nothing
		}
	}
}

// TestBeginningOfTheLog: Raft takes the beginning of the log away once there is a snapshot. But
// then nobody can tell any more whether the snapshot has lost writes.
func TestBeginningOfTheLog(t *testing.T) {
	// The snapshot of entry 9 has lost writes.
	lostSnapshot := func(t *testing.T) *replica {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(9)
		r.snapshot(9, 1)
		r.commit(10)
		r.crash(6)
		r.start()
		r.writes(7, 12, 2, 100)
		r.settle(12)
		r.commit(12)
		return r
	}
	first := func(r *replica) uint64 {
		r.t.Helper()
		first, err := r.logs.FirstIndex()
		if err != nil {
			r.t.Fatal(err)
		}
		return first
	}

	t.Run("it stays until there is a better one", func(t *testing.T) {
		r := lostSnapshot(t)
		if err := r.logs.DeleteRange(1, 9); err != nil {
			t.Fatal(err)
		}
		if got := first(r); got != 1 {
			t.Errorf("the log begins with entry %d, and nothing leads there", got)
		}
		want := testContents(t, r.store)
		r.snapshot(12, 2)
		if err := r.logs.DeleteRange(1, 9); err != nil {
			t.Fatal(err)
		}
		if got := first(r); got != 10 {
			t.Errorf("the log begins with entry %d, want 10", got)
		}

		// Now nothing but the list of lost snapshots says what the one of entry 9 is.
		for range 2 {
			for _, snapshot := range r.snaps.metas {
				if usable, err := r.fsm.history.usable(*snapshot); err != nil || usable != (snapshot.Index == 12) {
					t.Errorf("the snapshot of entry %d is of use: %v (%v)", snapshot.Index, usable, err)
				}
			}
			r.start()
			r.wantBase(12, 2)
		}
		if err := r.logs.DeleteRange(1, 10); err != nil {
			t.Fatal(err)
		}
		r.snaps.metas = slices.DeleteFunc(r.snaps.metas, func(m *hraft.SnapshotMeta) bool { return m.Index == 12 })
		r.store = openMemPebble(t)
		r.start()
		r.settle(12)
		r.wantNeedsRows()
		if got := testContents(t, r.store); maps.Equal(got, want) || !r.loading {
			t.Errorf("the store has %v, and refuses reads: %v", got, r.loading)
		}
	})
	t.Run("the snapshot does not reach that far", func(t *testing.T) {
		r := lostSnapshot(t)
		r.snapshot(12, 2)
		if err := r.logs.DeleteRange(1, 5); err != nil {
			t.Fatal(err)
		}
		if got := first(r); got != 6 {
			t.Errorf("the log begins with entry %d, want 6", got)
		}
		r.writes(13, 15, 2, 100)
		r.commit(15)
		if err := r.logs.DeleteRange(6, 14); err != nil {
			t.Fatal(err)
		}
		if got := first(r); got != 6 {
			t.Errorf("the log begins with entry %d, but no snapshot has 13 and 14", got)
		}
	})
	t.Run("the newest snapshot by term is not right", func(t *testing.T) {
		leader := leaderWith(t, 27, 2)
		for _, noted := range []bool{true, false} { // an earlier version did not
			r := newReplica(t)
			r.start()
			r.writes(1, 4, 3, 0)
			r.commit(4)
			r.snapshot(4, 3)
			if err := r.gets(leader, 27, 2); err != nil {
				t.Fatal(err)
			}
			if !noted {
				r.writes(1, 4, 3, 0)
				if err := r.fsm.history.stable.pebble.Delete(stableKey(lostSnapshotsKey), nil); err != nil {
					t.Fatal(err)
				}
			}
			r.writes(28, 30, 5, 1000)
			r.commit(30)
			want := testContents(t, r.store)
			r.start()
			r.wantBase(27, 2)
			r.commit(30)
			if got := testContents(t, r.store); !maps.Equal(got, want) || r.loading {
				t.Errorf("noted %v: the store has %v, and refuses reads: %v; want %v", noted, got, r.loading, want)
			}
		}
	})
	t.Run("two snapshots end with the same entry", func(t *testing.T) {
		leader, r := leaderWith(t, 9, 2), newReplica(t)
		r.start()
		r.writes(1, 9, 3, 0)
		r.commit(9)
		r.snapshot(9, 3)
		r.crash(6)
		r.start()
		if err := r.gets(leader, 9, 2); err != nil {
			t.Fatal(err)
		}
		r.writes(10, 12, 5, 0)
		r.commit(12)
		if err := r.logs.DeleteRange(11, 12); err != nil { // the store must begin again
			t.Fatal(err)
		}
		leader.writes(10, 10, 5, 0)
		for _, node := range []*replica{leader, r} {
			node.writes(11, 13, 6, 1000)
			node.passed = 9
			node.commit(13)
		}
		r.wantSaid("begins again")
		r.wantRowsOf(leader)
		r.start()
		r.wantBase(9, 2)
	})
	t.Run("the log does not know the last write of the store any more", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 23, 3, 0)
		r.commit(23)
		leader := leaderWith(t, 23, 6)
		leader.noop(24, 6)
		meta := leader.snapshot(24, 6)
		r.snaps.add(meta, leader.snaps.raw[meta.ID])
		if err := r.log.DeleteRange(logKeyPrefix, logKeyPrefixEnd, nil); err != nil {
			t.Fatal(err)
		}
		r.noop(24, 6)
		if r.start() {
			t.Error("the store goes on, but all its writes are lost")
		}
		r.wantBase(24, 6)
		r.wantRowsOf(leader)
	})
}

// TestGapInTheLog: after a crash, a snapshot can be newer than the log. If the node leads then, Raft
// goes on after the snapshot.
func TestGapInTheLog(t *testing.T) {
	t.Run("the store was before it", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(10)
		had := testContents(t, r.store)
		r.snapshot(10, 1)
		r.crash(6)
		r.start()
		r.writes(7, 7, 2, 100) // from another leader, so 8 to 10 seem to be lost
		r.settle(10)
		if got := testContents(t, r.store); got["only/107"] != 107 || got["only/10"] != 0 {
			t.Errorf("the store has %v", got)
		}
		r.writes(11, 12, 3, 200)
		r.settle(10)
		r.wantSettled(false) // nothing of the new term is certain
		r.commit(12)
		r.batches = 0
		r.want(0, had, 11, 12)
		r.wantDoubt(false)
		if !r.start() {
			t.Error("the store does not go on")
		}
		r.wantBase(10, 1)
		r.wantComplete(true)
	})
	t.Run("no snapshot ends there", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 5, 1, 0)
		r.writes(9, 12, 1, 0)
		r.wantComplete(false)
	})
	t.Run("the store lacks what comes before the log", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 20, 1, 0)
		r.commit(10)
		if err := r.log.DeleteRange(logKey(1), logKey(12), nil); err != nil {
			t.Fatal(err)
		}
		r.snaps.add(&hraft.SnapshotMeta{ID: "lost", Index: 14, Term: 3}, nil)
		r.start()
		r.wantBase(14, 3)
		r.settle(20)
		r.wantNeedsRows()
	})
	t.Run("the leader sends a snapshot that ends there", func(t *testing.T) {
		leader, r := leaderWith(t, 14, 4), newReplica(t)
		r.start()
		r.writes(1, 6, 3, 0)
		r.commit(6)
		r.writes(10, 12, 3, 0)
		had := testContents(t, r.store)
		for _, index := range []uint64{5, 8} {
			if _, err := (offeredSnapshots{r.snaps, r.fsm}).Create(1, index, 4, hraft.Configuration{}, 0, nil); !errors.Is(err, errNoWayOn) {
				t.Errorf("a snapshot of entry %d: %v", index, err)
			}
			if !r.fsm.asksForRows() {
				t.Error("the node does not ask for a later one")
			}
			r.wantSaid("asks for a later snapshot")
			r.said.Reset()
			r.fsm.stuck.Store(false)
			// The log can have changed while the snapshot was on its way.
			if err := r.gets(leader, index, 4); !errors.Is(err, errNoWayOn) {
				t.Errorf("a snapshot of entry %d: %v", index, err)
			}
			if got := testContents(t, r.store); !maps.Equal(got, had) || r.loading {
				t.Errorf("the store has %v, and refuses reads: %v; want %v", got, r.loading, had)
			}
			r.wantSettled(true)
		}
		for _, index := range []uint64{9, 12, 14} { // nothing is missing after these
			if _, err := (offeredSnapshots{r.snaps, r.fsm}).Create(1, index, 4, hraft.Configuration{}, 0, nil); err != nil {
				t.Errorf("a snapshot of entry %d: %v", index, err)
			}
		}
		if err := r.gets(leader, 14, 4); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
		if last := r.lastIndex(); last != 0 {
			t.Errorf("the log still ends with entry %d", last)
		}
	})
}

// TestSnapshotsToBeginWith: Raft needs one from which the log goes on, or it panics.
func TestSnapshotsToBeginWith(t *testing.T) {
	r := newReplica(t)
	r.start()
	r.writes(1, 50, 5, 0)
	for _, c := range []struct {
		name  string
		first uint64  // of the log
		snaps []place // those of a later term have lost writes
		want  place
	}{
		{"the newest that is right", 1, []place{{5, 7}, {30, 6}, {40, 5}, {20, 5}}, place{40, 5}},
		{"the log ends before it", 1, []place{{60, 5}, {40, 5}}, place{60, 5}},
		{"the log begins after others", 31, []place{{5, 7}, {30, 6}, {40, 5}, {20, 5}}, place{40, 5}},
		{"none is right, but the log is whole", 1, []place{{5, 7}, {30, 6}}, place{}},
		{"none is right, but the log goes on from one", 10, []place{{5, 7}, {30, 6}}, place{30, 6}},
		{"the log does not go on from the one that is right", 25, []place{{5, 7}, {30, 6}, {20, 5}}, place{30, 6}},
	} {
		if err := r.logs.pebble.DeleteRange(logKey(1), logKey(c.first), nil); err != nil {
			t.Fatal(err)
		}
		r.snaps.metas = nil
		for i, snapshot := range c.snaps {
			r.snaps.metas = append(r.snaps.metas, &hraft.SnapshotMeta{ID: fmt.Sprint(i), Index: snapshot.index, Term: snapshot.term})
		}
		if err := r.fsm.history.begins(); err != nil {
			t.Fatal(err)
		}
		if got := r.fsm.history.base(); (place{got.Index, got.Term}) != c.want {
			t.Errorf("%s: Raft begins with the snapshot {%d %d}, want %v", c.name, got.Index, got.Term, c.want)
		}
		r.writes(1, c.first-1, 5, 0)
	}
}

// TestRaftIsStuck: a follower cannot take the entries of the leader.
func TestRaftIsStuck(t *testing.T) {
	r := newReplica(t)
	r.start()
	r.writes(4, 6, 1, 0)
	r.writes(9, 10, 1, 0)
	logs := r.raftLogs(true)
	for index, stuck := range map[uint64]bool{0: true, 3: true, 4: false, 6: false, 7: true, 8: true, 9: false, 10: false, 11: false, 20: false} {
		r.fsm.stuck.Store(false)
		_ = logs.GetLog(index, new(hraft.Log))
		if got := r.fsm.asksForRows(); got != stuck {
			t.Errorf("Raft looks for entry %d of 4 to 6, 9 and 10, and the node asks for a snapshot: %v", index, got)
		}
		r.fsm.stuck.Store(false)
		if _ = r.raftLogs(false).GetLog(index, new(hraft.Log)); r.fsm.asksForRows() {
			t.Errorf("a leader that looks for entry %d asks for a snapshot", index)
		}
	}
	r.fsm.stuck.Store(true)
	if err := logs.StoreLogs([]*hraft.Log{r.command(11, 1, 11)}); err != nil || r.fsm.asksForRows() {
		t.Errorf("Raft goes on (%v), and the node asks for a snapshot: %v", err, r.fsm.asksForRows())
	}

	// The library deletes a new snapshot at once if it has three that seem to be later ones.
	r.snapshot(10, 1)
	seen := offeredSnapshots{r.snaps, r.fsm}
	if _, _, err := seen.Open("1-10"); err != nil || r.fsm.asksForRows() {
		t.Errorf("the snapshot is there (%v), and the node asks for another one: %v", err, r.fsm.asksForRows())
	}
	if _, _, err := seen.Open("1-9"); err == nil || !r.fsm.asksForRows() {
		t.Errorf("the snapshot is gone (%v), and the node asks for another one: %v", err, r.fsm.asksForRows())
	}
	if err := r.gets(leaderWith(t, 20, 2), 20, 2); err != nil || r.fsm.asksForRows() {
		t.Errorf("the node has a snapshot now (%v), and asks for another one: %v", err, r.fsm.asksForRows())
	}
	// Now the log is empty. If the leader goes back to before the snapshot, it can have others that lost it.
	for index, stuck := range map[uint64]bool{1: true, 5: true, 19: true, 20: false, 21: false} {
		r.fsm.stuck.Store(false)
		_ = logs.GetLog(index, new(hraft.Log))
		if got := r.fsm.asksForRows(); got != stuck {
			t.Errorf("Raft looks for entry %d, has only a snapshot up to 20, and asks for another one: %v", index, got)
		}
	}
}

// TestEntryBeforeTheLog: the log begins after the last snapshot. A leader that goes on from there asks
// a follower for the last entry of that. Raft asks only the log.
func TestEntryBeforeTheLog(t *testing.T) {
	r := newReplica(t)
	r.start()
	r.writes(1, 10, 1, 0)
	r.commit(3)
	r.snapshot(3, 1)
	r.commit(6)
	r.snapshot(6, 1)
	if err := r.log.DeleteRange(logKeyPrefix, logKey(7), nil); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.wantBase(6, 1)
	logs := r.raftLogs(true)
	var entry hraft.Log
	if err := logs.GetLog(6, &entry); err != nil || placeOf(&entry) != (place{6, 1}) || forStore(&entry) || r.fsm.asksForRows() {
		t.Errorf("Raft finds %v (%v), want the last entry of the snapshot; the node asks for another one: %v", placeOf(&entry), err, r.fsm.asksForRows())
	}
	if err := r.raftLogs(false).GetLog(6, &entry); !errors.Is(err, hraft.ErrLogNotFound) {
		t.Errorf("a leader that goes back to entry 6 must send its snapshot: %v", err)
	}

	leader := newReplica(t)
	leader.start()
	leader.writes(1, 6, 1, 0)
	leader.writes(7, 12, 2, 1000)
	leader.commit(12)
	if err := errors.Join(logs.DeleteRange(7, 10), logs.StoreLogs(leader.entries(7, 12))); err != nil {
		t.Fatal(err)
	}
	r.commit(12)
	r.wantRowsOf(leader)
	r.wantSettled(true)

	r.fsm.stuck.Store(false)
	if err := logs.GetLog(3, &entry); !errors.Is(err, hraft.ErrLogNotFound) || !r.fsm.asksForRows() {
		t.Errorf("Raft finds entry 3 (%v), after which the log has a gap; the node asks for a later snapshot: %v", err, r.fsm.asksForRows())
	}
}

// TestNextLeaders: a leader that needs rows asks who has better ones. It can give the lead only to a
// follower that gets the entries which it lacks, as Raft sends them.
func TestNextLeaders(t *testing.T) {
	servers := configurationOf("n5", "n6", "reader", "n1", "n2", "n3", "n4", "n7", "n8").Servers
	ask := func(what string, r *replica, said map[hraft.ServerID]heard, wantBetter, wantNeedy, wantSilent []hraft.ServerID) {
		t.Helper()
		better, needy, silent, err := r.fsm.history.nextLeaders(servers, "n1", 3, func(id hraft.ServerID) heard { return said[id] })
		if err != nil {
			t.Fatal(err)
		}
		ids := func(servers []hraft.Server) (ids []hraft.ServerID) {
			for _, s := range servers {
				ids = append(ids, s.ID)
			}
			return ids
		}
		for _, c := range []struct {
			kind      string
			got, want []hraft.ServerID
		}{{"better", ids(better), wantBetter}, {"needy", ids(needy), wantNeedy}, {"silent", silent, wantSilent}} {
			if !slices.Equal(c.got, c.want) {
				t.Errorf("%s: %s: %v, want %v", what, c.kind, c.got, c.want)
			}
		}
	}
	r := newReplica(t)
	r.start()
	r.writes(11, 20, 1, 0)
	ask("the log begins later", r, map[hraft.ServerID]heard{
		"n1":     {term: 3, lastLog: 20}, // this node
		"n2":     {term: 3, lastLog: 20, needsRows: true},
		"n3":     {term: 2, lastLog: 20},
		"n4":     {term: 3, lastLog: 10}, // Raft would have to know the entry before 11
		"n5":     {term: 3, lastLog: 11},
		"n7":     {term: 3, lastLog: 15},
		"n8":     {term: 3, lastLog: 9, needsRows: true},
		"reader": {term: 3, lastLog: 20},
	}, []hraft.ServerID{"n7", "n5"}, []hraft.ServerID{"n2"}, []hraft.ServerID{"n3", "n6"}) // the first after this node comes first

	all := func(said heard) map[hraft.ServerID]heard {
		m := map[hraft.ServerID]heard{}
		for _, s := range servers {
			m[s.ID] = heard{term: 3} // nothing
		}
		m["n2"] = said
		return m
	}
	n2 := []hraft.ServerID{"n2"}
	ask("a longer log", r, all(heard{term: 3, lastLog: 30}), n2, nil, nil)
	ask("other entries at the end", r, all(heard{term: 3, lastLog: 30, refused: 20}), n2, nil, nil)
	ask("only the first entry is left to try", r, all(heard{term: 3, lastLog: 20, refused: 12}), n2, nil, nil)
	ask("other entries all along", r, all(heard{term: 3, lastLog: 20, refused: 11}), nil, nil, nil)
	ask("the same, but it needs rows", r, all(heard{term: 3, lastLog: 20, refused: 11, needsRows: true}), nil, nil, nil)
	if err := r.log.Delete(logKey(15), nil); err != nil {
		t.Fatal(err)
	}
	ask("before a gap", r, all(heard{term: 3, lastLog: 14}), nil, nil, nil)
	ask("after a gap", r, all(heard{term: 3, lastLog: 16}), n2, nil, nil)

	r.writes(15, 15, 1, 0)
	r.fsm.history.latest.Store(&place{10, 1})
	ask("Raft knows the last entry of its snapshot", r, all(heard{term: 3, lastLog: 10}), n2, nil, nil)
	r.fsm.history.latest.Store(nil)
	r.snapshot(9, 1)
	ask("a snapshot from too long before that", r, all(heard{term: 3, lastLog: 10}), nil, nil, nil)
	r.snapshot(14, 1)
	ask("a snapshot for everybody", r, all(heard{term: 3, refused: 1}), []hraft.ServerID{"n2", "n3", "n4", "n7", "n8", "n5", "n6"}, nil, nil)

	r = newReplica(t)
	r.start()
	r.writes(1, 20, 1, 0)
	ask("the whole log", r, all(heard{term: 3, refused: 1}), []hraft.ServerID{"n2", "n3", "n4", "n7", "n8", "n5", "n6"}, nil, nil)
}

// TestIsAfter: a snapshot of this node takes the place of another one only if it is the later one,
// and has all rows.
func TestIsAfter(t *testing.T) {
	r := newReplica(t)
	r.start()
	r.writes(1, 10, 2, 0)
	want := func(when string, index, term uint64, want bool) {
		t.Helper()
		if got := r.fsm.isAfter(hraft.SnapshotMeta{Index: index, Term: term}); got != want {
			t.Errorf("%s: a new snapshot would be better than {%d %d}: %v", when, index, term, got)
		}
	}
	want("nothing yet", 0, 0, false)
	r.commit(8)
	want("entry 8", 0, 0, true)
	want("entry 8", 7, 2, true)
	want("entry 8", 8, 2, false)
	want("entry 8", 9, 1, true)
	want("entry 8", 3, 3, false)
	if err := r.fsm.history.beginsAt(9); err != nil {
		t.Fatal(err)
	}
	want("the store has rows from elsewhere", 7, 2, false)
	r.commit(9)
	want("the store has rows from elsewhere, and entry 9", 7, 2, true)
	r.fsm.lost(9)
	want("in doubt", 7, 2, false)
	r.settle(9)
	want("settled again", 7, 2, true)
	r.start()
	r.commit(3)
	want("the store has more than Raft knows", 0, 0, false)
	r.commit(10)
	want("Raft knows as much", 7, 2, true)
}

// TestNewBase: the last snapshot has writes that are lost. A new one must end with a later entry:
// the store of the snapshots keeps only three, and it would drop an earlier one at once.
func TestNewBase(t *testing.T) {
	r := newReplica(t)
	r.start()
	r.writes(1, 10, 2, 0)
	r.commit(10)
	if err := r.fsm.history.beginsAt(5); err != nil {
		t.Fatal(err)
	}
	r.snapshot(10, 3)
	calls, no := "", errors.New("no")
	does := func(name string, what func(), err error) func() error {
		return func() error {
			calls += name
			what()
			return err
		}
	}
	takes := func() { r.snapshot(r.label.index, r.label.term) }
	for _, c := range []struct {
		name              string
		command, snapshot func() error
		calls             string
		works             bool
		first             uint64 // of the log
	}{
		{"no command has come", does("c", func() {}, nil), does("s", takes, nil), "c", false, 1},
		{"the leader cannot write", does("c", func() {}, no), does("s", takes, nil), "c", false, 1},
		{"Raft takes no snapshot", does("c", func() { r.writes(11, 11, 4, 0); r.commit(11) }, nil), does("s", func() {}, no), "cs", false, 1},
		{"a command has come", does("c", func() {}, nil), does("s", takes, nil), "cs", true, 6},
		{"there is one already", does("c", func() {}, no), does("s", takes, no), "", true, 6},
	} {
		calls = ""
		if err := r.fsm.newBase(c.command, c.snapshot); (err == nil) != c.works || calls != c.calls {
			t.Errorf("%s: %v after the calls %q, want %q", c.name, err, calls, c.calls)
		}
		if got, err := r.logs.FirstIndex(); err != nil || got != c.first {
			t.Errorf("%s: the log begins with entry %d (%v), want %d", c.name, got, err, c.first)
		}
	}
}

// TestTrim: the store had rows before the log, so the beginning of that is of no use.
func TestTrim(t *testing.T) {
	r := newReplica(t)
	r.start()
	r.writes(1, 10, 1, 0)
	trim := func(when string, works bool, first uint64) {
		t.Helper()
		if err := r.fsm.history.trim(); (err == nil) != works {
			t.Errorf("%s: %v", when, err)
		}
		if got, err := r.logs.FirstIndex(); err != nil || got != first {
			t.Errorf("%s: the log begins with entry %d (%v), want %d", when, got, err, first)
		}
	}
	trim("all is of use", true, 1)
	r.wantComplete(true)
	if err := r.fsm.history.beginsAt(10); err != nil {
		t.Fatal(err)
	}
	r.wantComplete(false)
	r.commit(10)
	r.snapshot(10, 1)
	r.wantComplete(false) // a new node would get the entries from the first one on
	trim("nothing after it", false, 1)
	r.writes(11, 12, 1, 0)
	trim("entries after it", true, 11)
	trim("once more", true, 11)
	r.fsm.history.latest.Store(&place{10, 1})
	r.wantComplete(true)
}

// TestLeaderCorrectsRaft: the last snapshot of the leader has lost writes, and Raft would tell the
// followers that the next entries come after it.
func TestLeaderCorrectsRaft(t *testing.T) {
	r := newReplica(t)
	r.start()
	h := r.fsm.history
	request := func(index, term uint64) *hraft.AppendEntriesRequest {
		return &hraft.AppendEntriesRequest{Term: 9, PrevLogEntry: index, PrevLogTerm: term, LeaderCommitIndex: 5, Entries: []*hraft.Log{{Index: index + 1, Term: 9}}}
	}
	same := func(when string, req *hraft.AppendEntriesRequest) {
		t.Helper()
		if got := h.corrects(req); got != req {
			t.Errorf("%s: %+v becomes %+v", when, req, got)
		}
	}
	same("no snapshot", request(0, 0))
	r.writes(1, 10, 3, 0)
	r.commit(10)
	h.latest.Store(&place{10, 3})
	same("the snapshot is right", request(10, 3))
	if err := r.logs.DeleteRange(8, 10); err != nil {
		t.Fatal(err)
	}
	same("the log ends before it", request(10, 3))
	r.writes(8, 12, 8, 100)
	same("another entry", request(9, 8))
	same("the right term", request(10, 8))
	req := request(10, 3)
	if got := h.corrects(req); got.PrevLogEntry != 10 || got.PrevLogTerm != 8 || got.Term != 9 || got.LeaderCommitIndex != 5 || len(got.Entries) != 1 {
		t.Errorf("a snapshot with lost writes: the follower gets %+v", got)
	}
	if req.PrevLogTerm != 3 {
		t.Error("the request of Raft has changed")
	}
}

// TestOfferedSnapshots: the leader cannot send what comes after a snapshot if Raft does not know
// the last entry of that.
func TestOfferedSnapshots(t *testing.T) {
	leader, r := leaderWith(t, 20, 2), newReplica(t)
	r.start()
	if err := r.gets(leader, 20, 2); err != nil {
		t.Fatal(err)
	}
	want := func(indexes ...uint64) {
		t.Helper()
		offered, err := offeredSnapshots{r.snaps, r.fsm}.List()
		if err != nil {
			t.Fatal(err)
		}
		var got []uint64
		for _, snapshot := range offered {
			got = append(got, snapshot.Index)
		}
		if !slices.Equal(got, indexes) {
			t.Errorf("the snapshots %v are offered, want %v", got, indexes)
		}
		r.wantComplete(len(indexes) > 0)
	}
	want(20)
	r.writes(21, 30, 3, 0)
	r.commit(30)
	want(20) // the latest
	persist := func(index, term uint64) {
		t.Helper()
		snapshot, err := r.fsm.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snapshot.Release()
		if err := snapshot.Persist(endingSink{&testSink{r: r, end: place{index, term}}, place{index, term}, members{}}); err != nil {
			t.Fatal(err)
		}
	}
	persist(30, 3)
	want(30) // not from 20: the log does not have that entry
	if err := r.logs.DeleteRange(25, 30); err != nil {
		t.Fatal(err)
	}
	r.writes(25, 31, 4, 0)
	r.settle(31)
	r.wantSettled(true)
	want() // the one of entry 30 has lost writes
	r.commit(31)
	persist(31, 4)
	want(31)
}

// TestFirstStartAfterAnUpgrade: the store has no mark. What it can have must be on the disk before
// the log changes: after another crash nobody could tell.
func TestFirstStartAfterAnUpgrade(t *testing.T) {
	for _, c := range []struct {
		again  bool
		passed uint64 // before that
	}{{false, 0}, {true, 0}, {true, 3}} {
		again := c.again
		t.Run(fmt.Sprintf("another crash %v after %d entries", again, c.passed), func(t *testing.T) {
			store := openCrashing(t, nil)
			r := &replica{t: t, store: store.DB, log: openMemPebble(t), snaps: &testSnapshots{raw: map[string][]byte{}}}
			r.start()
			r.writes(1, 10, 1, 0)
			r.commit(6)
			if err := r.store.Delete(storage.AppliedKey, pebbledb.Sync); err != nil {
				t.Fatal(err)
			}
			if r.start() {
				t.Error("the store does not know what it has")
			}
			if m, err := readMark(r.store); err != nil || !m.mixed || !m.lacks || m.was != (place{10, 1}) {
				t.Errorf("the mark %+v (%v) does not say that the store can have writes up to entry 10", m, err)
			}
			r.commit(c.passed)
			if again {
				batches := store.close(t)
				r.store = openCrashing(t, batches).DB
				r.crash(5)
				r.start()
			} else {
				r.crash(5)
				r.fsm.lost(0)
			}
			r.writes(6, 9, 2, 100)
			for i := uint64(5); i <= 9; i++ {
				r.settle(i)
				r.commit(i)
				if got := testContents(t, r.store); !r.loading && got["only/6"] != 0 {
					t.Errorf("with entry %d a reader sees %v", i, got)
				}
			}
			r.wantSettled(true)
			r.want(r.batches, nil, 1, 9)
		})
	}
}

// TestHalfOfASnapshotAfterAnUpgrade: an earlier version crashed while it loaded a snapshot, which has
// rows that the log does not have. The first start of this version loads that again, and crashes, too.
func TestHalfOfASnapshotAfterAnUpgrade(t *testing.T) {
	before := []byte(testRows + "before")
	store := openCrashing(t, nil)
	r := &replica{t: t, store: store.DB, log: openMemPebble(t), snaps: &testSnapshots{raw: map[string][]byte{}}}
	if err := r.store.Set(before, binary.BigEndian.AppendUint64(nil, 7), nil); err != nil {
		t.Fatal(err)
	}
	r.start()
	r.noop(1, 1)
	r.noop(2, 1)
	r.snapshot(2, 1)
	r.writes(3, 5, 1, 0)
	r.commit(5)
	want := testContents(t, r.store)
	if err := errors.Join(r.store.Delete(before, nil), r.store.Delete(storage.AppliedKey, pebbledb.Sync)); err != nil {
		t.Fatal(err)
	}
	for _, crashes := range []bool{true, false} {
		written := store.close(t)
		store = openCrashing(t, written)
		r.store = store.DB
		if r.start() {
			t.Error("the store goes on with a part of the snapshot")
		}
		if crashes { // and only the mark is on the disk, which says that the store lacks rows
			written = store.close(t)[:len(written)+1]
			store = openCrashing(t, written)
			continue
		}
		r.commit(5)
		if got := testContents(t, r.store); !maps.Equal(got, want) || r.loading {
			t.Errorf("the store has %v, and refuses reads: %v; want %v", got, r.loading, want)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestKeepRows: no voter has what leads to all rows.
func TestKeepRows(t *testing.T) {
	// The snapshot of entry 2 does not lead on to the log, and that of entry 9 has lost writes.
	helpless := func(t *testing.T, first uint64) *replica {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(9)
		r.snapshot(9, 1)
		r.commit(10)
		if err := r.log.DeleteRange(logKeyPrefix, logKey(first), nil); err != nil {
			t.Fatal(err)
		}
		r.crash(6)
		r.start()
		r.writes(max(7, first), 12, 2, 100)
		r.settle(12)
		r.wantNeedsRows()
		return r
	}

	t.Run("the leader keeps its own", func(t *testing.T) {
		r := helpless(t, 5)
		if err := r.fsm.keepRows(3, 12); err == nil || errors.Is(err, errHalf) || !r.loading {
			t.Errorf("nothing of term 3 is certain yet: %v (refuses reads: %v)", err, r.loading)
		}
		r.batches = 0
		if err := r.fsm.keepRows(2, 12); err != nil {
			t.Fatal(err)
		}
		r.wantSaid("no voter has better rows")
		got := testContents(t, r.store)
		for i, want := range map[uint64]uint64{9: 109, 10: 110, 11: 111, 12: 112} {
			if key := fmt.Sprintf("row/%d", i%4); got[key] != want {
				t.Errorf("%s is %d, want %d", key, got[key], want)
			}
		}
		if got["only/4"] != 4 || r.loading {
			t.Errorf("the store has %v, and refuses reads: %v", got, r.loading)
		}
		if err := r.fsm.keepRows(2, 12); err != nil || r.fsm.needsRows() {
			t.Errorf("once more: %v (needs rows: %v)", err, r.fsm.needsRows())
		}
		r.settle(12)
		r.wantSettled(true)
		r.wantComplete(false) // the log does not have all that the store has
		r.commit(12)
		r.writes(13, 13, 2, 100)
		r.commit(13)
		r.snapshot(13, 2)
		r.wantComplete(true)
		want := testContents(t, r.store)
		r.start()
		r.wantBase(13, 2)
		if got := testContents(t, r.store); !maps.Equal(got, want) || r.loading {
			t.Errorf("after a start the store has %v, and refuses reads: %v; want %v", got, r.loading, want)
		}
	})
	t.Run("the only snapshot is damaged", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(7)
		damaged := r.snapshot(7, 1)
		r.commit(10)
		if err := r.logs.DeleteRange(1, 4); err != nil {
			t.Fatal(err)
		}
		r.crash(9)
		r.start()
		r.snaps.raw[damaged.ID] = nil
		r.writes(10, 12, 2, 100)
		r.settle(12)
		r.wantNeedsRows()
		if err := r.fsm.keepRows(2, 12); err != nil {
			t.Fatal(err)
		}
		r.wantComplete(false) // a new node would get the damaged one
	})
	t.Run("a hole between its rows and the log", func(t *testing.T) {
		r := helpless(t, 5)
		if err := r.log.DeleteRange(logKeyPrefix, logKey(12), nil); err != nil {
			t.Fatal(err)
		}
		if err := r.fsm.keepRows(2, 12); !errors.Is(err, errHalf) || !r.loading {
			t.Errorf("entry 11 is nowhere: %v (refuses reads: %v)", err, r.loading)
		}
	})
	t.Run("only a part of a snapshot", func(t *testing.T) {
		r := helpless(t, 5)
		leader := leaderWith(t, 9, 1)
		meta := leader.snapshot(9, 1)
		raw := leader.snaps.raw[meta.ID]
		r.snaps.add(meta, raw)
		source := openSnapshot{io.NopCloser(bytes.NewReader(raw[:len(raw)/2])), meta}
		if err := r.fsm.Restore(source); err == nil {
			t.Error("no error")
		}
		r.settle(12)
		r.wantNeedsRows()
		if err := r.fsm.keepRows(2, 12); !errors.Is(err, errHalf) || !r.loading {
			t.Errorf("the store has the half of a snapshot: %v (refuses reads: %v)", err, r.loading)
		}
	})
}

// TestRowsGiven: a follower with new rows gets only the entries after these.
func TestRowsGiven(t *testing.T) {
	entries := func(from, to uint64) (all []*hraft.Log) {
		for i := from; i <= to; i++ {
			all = append(all, &hraft.Log{Index: i, Term: 3})
		}
		return all
	}
	request := func(term, from, to uint64) *hraft.AppendEntriesRequest {
		return &hraft.AppendEntriesRequest{Term: term, PrevLogEntry: from - 1, PrevLogTerm: 1, Entries: entries(from, to), LeaderCommitIndex: 9}
	}
	var given rowsGiven
	check := func(name string, req *hraft.AppendEntriesRequest, prev place, first, last uint64) *hraft.AppendEntriesRequest {
		t.Helper()
		sent := *req
		got := given.after("n2", req)
		want := entries(first, last)
		if first == 0 {
			want = nil
		}
		if (place{got.PrevLogEntry, got.PrevLogTerm}) != prev || got.Term != req.Term || got.LeaderCommitIndex != req.LeaderCommitIndex ||
			!slices.EqualFunc(got.Entries, want, func(a, b *hraft.Log) bool { return a.Index == b.Index }) {
			t.Errorf("%s: %+v, want entries %d to %d after %v", name, got, first, last, prev)
		}
		if req.PrevLogEntry != sent.PrevLogEntry || len(req.Entries) != len(sent.Entries) {
			t.Errorf("%s: the request of Raft has changed: %+v", name, req)
		}
		return got
	}
	check("no rows", request(4, 5, 9), place{4, 1}, 5, 9)
	given.note("n2", rowsAt{4, place{20, 3}})
	check("all entries before", request(4, 5, 9), place{20, 3}, 0, 0)
	check("some", request(4, 15, 24), place{20, 3}, 21, 24)
	check("the next one", request(4, 21, 24), place{20, 1}, 21, 24)
	check("later ones", request(4, 30, 31), place{29, 1}, 30, 31)
	check("another term", request(5, 15, 24), place{14, 1}, 15, 24)
	if beat := (&hraft.AppendEntriesRequest{Term: 4}); given.after("n2", beat) != beat {
		t.Error("a heartbeat has no entries")
	}
	if req := request(4, 5, 9); given.after("n3", req) != req {
		t.Error("another node did not get the rows")
	}

	given.refused("n2", check("some", request(4, 30, 31), place{29, 1}, 30, 31))
	refused := check("still", request(4, 15, 24), place{20, 3}, 21, 24)
	given.refused("n2", refused) // it has a new disk
	check("no rows any more", request(4, 15, 24), place{14, 1}, 15, 24)
}

// TestRowsPause: a follower that asks again and again does not get rows all the time.
func TestRowsPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sent rowsSent
		request := func() rowsRequest { return rowsRequest{from: "n2", sent: time.Now()} }
		if !sent.begin(request()) || sent.begin(request()) {
			t.Error("a follower gets rows at once, and only once at a time")
		}
		if !sent.begin(rowsRequest{from: "n3", sent: time.Now()}) {
			t.Error("another follower does not wait for that")
		}
		time.Sleep(time.Minute)
		during := request()
		time.Sleep(time.Second)
		failed := errors.New("no connection")
		if !sent.end("n2", failed) {
			t.Error("the operator does not hear of it")
		}
		if sent.begin(during) {
			t.Error("the follower asked before it got the rows")
		}
		for pause := rowsPauseMin; pause < 2*rowsPauseMax; pause *= 2 {
			wait := min(pause, rowsPauseMax)
			time.Sleep(wait - time.Millisecond)
			if sent.begin(request()) {
				t.Errorf("the follower gets rows again before %v", wait)
			}
			time.Sleep(time.Millisecond)
			if !sent.begin(request()) {
				t.Errorf("the follower gets no rows after %v", wait)
			}
			if sent.end("n2", failed) {
				t.Error("the operator hears the same all the time")
			}
		}
		time.Sleep(3 * rowsPauseMax)
		if !sent.begin(request()) || !sent.end("n2", nil) {
			t.Error("the operator does not hear that it went well")
		}
		time.Sleep(rowsPauseMin)
		if !sent.begin(request()) {
			t.Error("after a long time, the pauses are long from the start")
		}
		for range 3 { // that costs nothing, and the follower waits
			sent.end("n2", fmt.Errorf("%w: up to 20", errLongerLog))
			time.Sleep(2 * rowsPauseMin)
			if !sent.begin(request()) {
				t.Error("the pause gets longer although nothing was sent")
			}
		}
		if sent.end("n2", errNoNeed) {
			t.Error("the operator hears that nothing was necessary")
		}
	})
}
