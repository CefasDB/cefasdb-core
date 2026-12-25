package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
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

func (failingLogs) discard(uint64, func(*pebbledb.Batch) error) error { return errors.New("a crash") }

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
	return raftLogs{r.logs, r.fsm, func(state hraft.RaftState) bool { return follows == (state != hraft.Leader) }}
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

// takes does what Raft does on a follower with entries of the leader, once it knows that both have the one
// before these.
func (r *replica) takes(entries ...*hraft.Log) {
	r.t.Helper()
	if !r.sent(place{}, entries...) {
		r.t.Fatalf("Raft refuses the entries from %v on", placeOf(entries[0]))
	}
}

// TestLogIsGone: the leader sends a snapshot, and the log of this node goes on after that, but with lost
// entries. So it goes. But Raft remembers where it ended, and asks for entries that are not there any more.
func TestLogIsGone(t *testing.T) {
	// The log of the node ended with entry 36, or another one, and the snapshot of the leader ends with entry 30.
	gone := func(t *testing.T, last, certain uint64) (leader, r *replica) {
		t.Helper()
		leader, r = leaderWith(t, 30, 5), newReplica(t)
		r.start()
		r.writes(1, last, 4, 0)
		r.commit(certain)
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		r.settle(certain)
		r.wantRowsOf(leader)
		r.wantSettled(certain <= 30) // otherwise Raft does not pass on what comes next, but only what comes after that
		if end := r.lastIndex(); end != 0 || r.fsm.history.remembered() != last || r.fsm.needsRows() {
			t.Errorf("the log ends with entry %d, Raft remembers entry %d, and the store needs rows: %v", end, r.fsm.history.remembered(), r.fsm.needsRows())
		}
		return leader, r
	}
	wantStays := func(r *replica, rows map[string]uint64, asks bool) {
		t.Helper()
		if got, last := testContents(t, r.store), r.lastIndex(); !maps.Equal(got, rows) || r.loading || last != 0 || r.asks() != asks {
			t.Errorf("the store has %v, and refuses reads: %v; the log ends with entry %d; the node asks for a snapshot: %v", got, r.loading, last, r.asks())
		}
	}

	for _, certain := range []uint64{20, 36} {
		t.Run(fmt.Sprintf("the leader sends the next entries, %d were certain", certain), func(t *testing.T) {
			leader, r := gone(t, 36, certain)
			rows := testContents(t, r.store)
			leader.writes(31, 37, 5, 1000)
			leader.commit(33)
			for index, term := range map[uint64]uint64{30: 5, 31: 0, 35: 0, 36: 0} { // Raft compares these with the entries of the leader
				var entry hraft.Log
				if err := r.raftLogs(true).GetLog(index, &entry); err != nil || placeOf(&entry) != (place{index, term}) || forStore(&entry) {
					t.Errorf("Raft finds %v (%v), want entry %d of term %d", placeOf(&entry), err, index, term)
				}
			}
			if err := r.raftLogs(true).GetLog(37, new(hraft.Log)); !errors.Is(err, hraft.ErrLogNotFound) {
				t.Errorf("Raft finds an entry after the end of the log: %v", err)
			}
			if err := r.raftLogs(true).DeleteRange(1, 26); err != nil { // Raft does that after each snapshot
				t.Fatal(err)
			}
			r.wantSettled(certain <= 30)
			if r.sent(place{32, 5}, leader.entries(33, 33)...) {
				t.Error("Raft goes on after an entry that is not there")
			}
			wantStays(r, rows, false)
			if certain < 33 {
				r.passed = 33 // Raft can hear that these are certain before it gets them
			}
			if !r.sent(place{30, 5}, leader.entries(31, 33)...) {
				t.Fatal("Raft does not go on after the snapshot")
			}
			if r.fsm.history.gone.Load() != 0 || r.asks() {
				t.Errorf("the log ended with entry %d, and the node asks for a snapshot: %v", r.fsm.history.gone.Load(), r.asks())
			}
			r.wantSettled(false)
			r.settle(certain)
			r.wantRowsOf(leader)
			r.wantSettled(certain < 33)
			leader.commit(37)
			if !r.sent(place{33, 5}, leader.entries(34, 37)...) {
				t.Fatal("Raft does not go on")
			}
			r.commit(37)
			r.wantRowsOf(leader)
			r.wantDoubt(false)
			r.wantComplete(true)
			r.start()
			r.wantBase(30, 5)
			r.commit(37)
			r.wantRowsOf(leader)
		})
	}
	t.Run("a start", func(t *testing.T) {
		leader, r := gone(t, 36, 36)
		r.start()
		r.wantBase(30, 5)
		r.wantRowsOf(leader)
		r.wantComplete(true)
		if got := r.fsm.history.gone.Load(); got != 0 {
			t.Errorf("Raft remembers entry %d", got)
		}
		leader.writes(31, 33, 5, 1000)
		leader.commit(33)
		if !r.sent(place{30, 5}, leader.entries(31, 33)...) {
			t.Error("Raft does not go on after the snapshot")
		}
		r.commit(33)
		r.wantRowsOf(leader)
		r.wantDoubt(false)
	})
	t.Run("a crash comes before it is gone", func(t *testing.T) {
		leader, r, old := leaderWith(t, 30, 5), newReplica(t), newReplica(t)
		for _, x := range []*replica{old, r} {
			x.start()
			x.writes(1, 36, 4, 0)
			x.commit(36)
		}
		r.fsm.history.logs = failingLogs{r.logs}
		if err := r.gets(leader, 30, 5); err == nil || !r.loading || r.fsm.history.gone.Load() != 0 {
			t.Errorf("the log could not go (%v), and the store refuses reads: %v", err, r.loading)
		}
		r.start() // as if the snapshot had never come
		r.wantBase(0, 0)
		r.commit(36)
		if got := testContents(t, r.store); !maps.Equal(got, testContents(t, old.store)) {
			t.Errorf("the store has %v", got)
		}
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		r.settle(36)
		r.wantRowsOf(leader)
	})
	t.Run("it began long after the snapshot", func(t *testing.T) {
		leader, r := leaderWith(t, 30, 5), newReplica(t)
		r.start()
		r.writes(1, 60, 4, 0)
		r.commit(50)
		r.snapshot(50, 4)
		if err := r.logs.DeleteRange(1, 40); err != nil {
			t.Fatal(err)
		}
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
		if last := r.lastIndex(); last != 0 || r.asks() {
			t.Errorf("the log still ends with entry %d, and the node asks for another snapshot: %v", last, r.asks())
		}
		r.start()
		r.wantBase(30, 5)
		r.wantRowsOf(leader)
	})
	// Raft compares the entry before the next ones with the last one of the log, and not with that of the snapshot.
	for _, start := range []bool{false, true} {
		t.Run(fmt.Sprintf("it ended where the snapshot does, with a start: %v", start), func(t *testing.T) {
			leader, r := gone(t, 30, 30)
			r.wantSaid("") // it does so once it asks
			if !r.asks() {
				t.Error("the node does not ask for a later one")
			}
			r.wantSaid("asks for a later snapshot. A restart can help, too")
			r.said.Reset()
			rows := testContents(t, r.store)
			if err := r.gets(leaderWith(t, 30, 5), 30, 5); err != nil {
				t.Fatal(err)
			}
			r.wantSaid("")
			leader.writes(31, 35, 5, 1000)
			leader.commit(33)
			if r.sent(place{30, 5}, leader.entries(31, 33)...) != false {
				t.Error("Raft goes on, so the test does not do what Raft does")
			}
			wantStays(r, rows, true)
			from := place{30, 5}
			if start {
				r.start()
			} else if from = (place{33, 5}); r.gets(leader, from.index, from.term) != nil {
				t.Error("the node does not take the later snapshot")
			}
			leader.commit(35)
			if r.asks() || !r.sent(from, leader.entries(from.index+1, 35)...) {
				t.Errorf("Raft does not go on, and the node asks for a snapshot: %v", r.asks())
			}
			r.commit(35)
			r.wantRowsOf(leader)
			r.wantSettled(true)
		})
	}
	// A crash has taken from the others what the snapshot has, but the next leader has the end of this log.
	for _, last := range []uint64{30, 31, 36} {
		t.Run(fmt.Sprintf("the next leader has its end, entry %d", last), func(t *testing.T) {
			_, r := gone(t, last, 20)
			r.fsm.isNotStuck()
			r.said.Reset()
			rows, next := testContents(t, r.store), newReplica(t)
			next.start()
			next.writes(1, last, 4, 0)
			next.writes(last+1, last+5, 6, 500)
			next.commit(last + 3)
			if !r.sent(place{last, 4}) { // Raft cannot know better
				t.Error("Raft refuses a request without entries")
			}
			wantStays(r, rows, false)
			if r.sent(place{last, 4}, next.entries(last+1, last+2)...) {
				t.Error("Raft goes on after an entry that is gone")
			}
			wantStays(r, rows, true)
			r.wantSaid("asks for a later snapshot")
			if err := r.gets(next, last+3, 6); err != nil {
				t.Fatal(err)
			}
			next.commit(last + 5)
			if r.asks() || !r.sent(place{last + 3, 6}, next.entries(last+4, last+5)...) {
				t.Errorf("Raft does not go on, and the node asks for a snapshot: %v", r.asks())
			}
			r.commit(last + 5)
			r.wantRowsOf(next)
			r.wantSettled(true)
		})
	}
	t.Run("this node was asked to lead, and gets entries as a candidate", func(t *testing.T) {
		leader, r := gone(t, 36, 20)
		leader.writes(31, 33, 5, 1000)
		leader.commit(33)
		logs := raftLogs{r.logs, r.fsm, func(state hraft.RaftState) bool { return state == hraft.Candidate }}
		var entry hraft.Log
		for index, term := range map[uint64]uint64{30: 5, 31: 0} {
			if err := logs.GetLog(index, &entry); err != nil || placeOf(&entry) != (place{index, term}) {
				t.Errorf("Raft finds %v (%v), want entry %d of term %d", placeOf(&entry), err, index, term)
			}
		}
		if err := errors.Join(logs.DeleteRange(31, 36), logs.StoreLogs(leader.entries(31, 33))); err != nil {
			t.Fatal(err)
		}
		r.commit(33)
		r.wantRowsOf(leader)
	})
	t.Run("the next leader goes back to before the snapshot", func(t *testing.T) {
		_, r := gone(t, 36, 36)
		next := newReplica(t)
		next.start()
		next.writes(1, 28, 4, 0)
		next.writes(29, 38, 6, 500)
		next.commit(38)
		for _, before := range []uint64{35, 30, 29} {
			if r.asks() || r.sent(placeOf(next.entries(before, before)[0]), next.entries(before+1, 38)...) {
				t.Errorf("the leader has other entries up to %d. The node asks for a snapshot: %v", before, r.asks())
			}
		}
		if !r.asks() {
			t.Error("the leader must have sent a snapshot, and the node does not ask for another one")
		}
		if err := r.gets(next, 38, 6); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(next)
		r.wantSettled(true)
	})
	t.Run("this node leads", func(t *testing.T) {
		leader, r := gone(t, 36, 36)
		logs := r.raftLogs(false)
		for _, index := range []uint64{29, 30, 31, 36} {
			if err := logs.GetLog(index, new(hraft.Log)); !errors.Is(err, hraft.ErrLogNotFound) || r.asks() {
				t.Errorf("the leader would send entry %d (%v), or asks for a snapshot: %v", index, err, r.asks())
			}
		}
		first := &hraft.Log{Index: 37, Term: 6, Type: hraft.LogNoop, AppendedAt: time.Unix(1, 2)} // Raft goes on after what it remembers
		if err := logs.StoreLogs([]*hraft.Log{first}); err != nil {
			t.Fatal(err)
		}
		for _, entry := range r.entries(31, 36) {
			if entry.Term != 6 || forStore(entry) || !entry.AppendedAt.Equal(first.AppendedAt) {
				t.Errorf("the log has %+v", entry)
			}
		}
		if begins, err := r.logs.FirstIndex(); err != nil || begins != 31 || r.fsm.history.gone.Load() != 0 {
			t.Errorf("the log begins with entry %d (%v), and Raft remembers entry %d", begins, err, r.fsm.history.gone.Load())
		}
		for _, node := range []*replica{leader, r} {
			if node == leader {
				node.noop(31, 6)
				for i := uint64(32); i <= 37; i++ {
					node.noop(i, 6)
				}
			}
			node.writes(38, 39, 6, 1000)
			node.commit(39)
		}
		r.wantRowsOf(leader)
		r.wantDoubt(false)
		r.wantComplete(true)
		r.start()
		r.wantBase(30, 5)
		r.commit(39)
		r.wantRowsOf(leader)
	})
	t.Run("the leader sends a later snapshot", func(t *testing.T) {
		leader, r := gone(t, 36, 36)
		leader.writes(31, 39, 5, 1000)
		leader.commit(37)
		if err := r.gets(leader, 37, 5); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
		r.wantSettled(true)
		if got := r.fsm.history.remembered(); got != 0 || r.asks() {
			t.Errorf("Raft goes by entry %d of the log, and not by the snapshot; the node asks for another one: %v", got, r.asks())
		}
		leader.commit(39)
		if !r.sent(place{37, 5}, leader.entries(38, 39)...) {
			t.Error("Raft does not go on")
		}
		r.commit(39)
		r.wantRowsOf(leader)
	})
	t.Run("another leader sends one that ends earlier", func(t *testing.T) {
		_, r := gone(t, 36, 20)
		if err := r.gets(leaderWith(t, 38, 6), 38, 6); err != nil || r.fsm.history.remembered() != 0 {
			t.Errorf("Raft goes by entry %d of the log (%v), and not by the snapshot", r.fsm.history.remembered(), err)
		}
		next := leaderWith(t, 25, 7)
		if err := r.gets(next, 25, 7); err != nil || r.fsm.history.remembered() != 36 {
			t.Errorf("Raft goes by entry %d of the log (%v), want 36", r.fsm.history.remembered(), err)
		}
		r.wantRowsOf(next)
		next.writes(26, 28, 7, 1000)
		next.commit(28)
		if !r.sent(place{25, 7}, next.entries(26, 28)...) {
			t.Error("Raft does not go on")
		}
		r.settle(28)
		r.commit(28)
		r.wantRowsOf(next)
	})
	t.Run("the node has written more in a later term", func(t *testing.T) {
		leader, r := leaderWith(t, 30, 5), newReplica(t)
		r.start()
		r.writes(1, 34, 4, 0)
		r.writes(35, 36, 6, 0)
		r.commit(35)
		r.snapshot(35, 6)
		r.commit(36)
		if err := r.gets(leader, 30, 5); err != nil {
			t.Fatal(err)
		}
		r.settle(36)
		if got := testContents(t, r.store); !maps.Equal(got, testContents(t, leader.store)) || !r.loading || r.fsm.needsRows() {
			t.Errorf("the store has %v, refuses reads: %v, and needs rows: %v", got, r.loading, r.fsm.needsRows())
		}
		leader.writes(31, 33, 7, 1000)
		leader.commit(33)
		for _, start := range []bool{false, true} {
			if start {
				r.start()
				r.wantBase(30, 5) // and not with its own one, which is of a later term
				r.commit(33)
			} else if !r.sent(place{30, 5}, leader.entries(31, 33)...) {
				t.Error("Raft does not go on")
			}
			r.settle(33)
			r.wantRowsOf(leader)
		}
	})
}

// TestLogOfAnotherHistory: the last entry of the leader's snapshot would be right before the log. If
// that has lost entries, they do not come after it, but only what this node noted about the entry before them
// can tell. Often their terms do, too: they never go down.
func TestLogOfAnotherHistory(t *testing.T) {
	for _, c := range []struct {
		name  string
		after uint64 // the term of the entries after the snapshot
		noted bool   // an earlier version did not
		began string // how the log came to begin there
	}{
		{"they are of an earlier term", 4, true, "compacted"},
		{"they are of an earlier term, which nobody noted", 4, false, "compacted"},
		{"they are of a later term", 6, true, "compacted"},
		{"they are of a later term, and the node has started since", 6, true, "started"},
		{"they are of a later term, and the node was new", 6, true, "new"},
	} {
		// old is a node with the lost entries, and some more.
		old := func(t *testing.T, more uint64) *replica {
			r := newReplica(t)
			r.start()
			r.writes(1, 30, 4, 0)
			r.writes(31, 36, c.after, 0)
			r.writes(37, 36+more, 8, 0)
			r.commit(36 + more)
			return r
		}
		// The log begins with entry 31.
		begins := func(t *testing.T) (leader, r *replica) {
			leader, r = leaderWith(t, 30, 5), newReplica(t)
			r.start()
			if c.began == "new" {
				before := newReplica(t)
				before.start()
				before.writes(1, 30, 4, 0)
				before.commit(30)
				if err := r.gets(before, 30, 4); err != nil {
					t.Fatal(err)
				}
			} else {
				r.writes(1, 30, 4, 0)
			}
			r.writes(31, 36, c.after, 0)
			r.commit(33)
			r.snapshot(33, c.after)
			r.commit(36)
			if c.began != "new" {
				if err := r.logs.DeleteRange(1, 30); err != nil {
					t.Fatal(err)
				}
			}
			if !c.noted {
				if err := r.log.Delete(stableKey(logBeforeKey), nil); err != nil {
					t.Fatal(err)
				}
			}
			if !c.noted || c.began == "started" {
				r.start()
				r.commit(36)
			}
			if err := r.gets(leader, 30, 5); err != nil {
				t.Fatal(err)
			}
			r.settle(36)
			if last := r.lastIndex(); last != 0 || r.fsm.history.remembered() != 36 {
				t.Errorf("the log ends with entry %d, and Raft remembers entry %d", last, r.fsm.history.remembered())
			}
			return leader, r
		}
		for _, start := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, and a start comes next: %v", c.name, start), func(t *testing.T) {
				leader, r := begins(t)
				if start {
					r.start()
					r.wantBase(30, 5)
				}
				if got := testContents(t, r.store); !maps.Equal(got, testContents(t, leader.store)) || r.loading != (c.after > 5) {
					t.Errorf("the store has %v, and refuses reads: %v; want only the rows of the leader", got, r.loading)
				}
				leader.writes(31, 37, 7, 1000)
				leader.commit(37)
				if !r.sent(place{30, 5}, leader.entries(31, 37)...) {
					t.Error("Raft does not go on after the snapshot")
				}
				r.commit(37)
				r.settle(37)
				r.wantRowsOf(leader)
				r.wantSettled(true)
				r.start()
				r.wantBase(30, 5)
				r.commit(37)
				r.wantRowsOf(leader)
			})
		}
		t.Run(c.name+", and were not lost after all", func(t *testing.T) {
			_, r := begins(t)
			next := old(t, 2)
			for _, before := range []uint64{35, 31, 30, 29} { // the leader goes back like this
				if r.asks() || r.sent(placeOf(next.entries(before, before)[0]), next.entries(before+1, 38)...) {
					t.Errorf("Raft goes on after entry %d, or the node asks for a snapshot: %v", before, r.asks())
				}
			}
			if !r.asks() {
				t.Error("the leader has other entries than the snapshot, and the node does not ask for another one")
			}
			if err := r.gets(next, 38, 8); err != nil {
				t.Fatal(err)
			}
			r.wantRowsOf(next)
			r.wantSettled(true)
		})
	}
	t.Run("they come after it", func(t *testing.T) {
		leader, r := leaderWith(t, 30, 4), newReplica(t)
		r.start()
		if err := r.gets(leader, 30, 4); err != nil {
			t.Fatal(err)
		}
		for _, node := range []*replica{leader, r} {
			node.writes(31, 36, 4, 1000)
			node.commit(36)
		}
		if err := r.gets(leader, 30, 4); err != nil {
			t.Fatal(err)
		}
		r.settle(36)
		r.wantRowsOf(leader)
		r.wantSettled(true)
		if r.asks() {
			t.Error("the node asks the leader for help")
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
		if last := r.raftEnd().index; last >= entries[0].Index {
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
	t.Run("the log is gone, and Raft goes on nevertheless", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 16, 4, 0)
		r.commit(16)
		r.settle(16)
		leader := leaderWith(t, 10, 5)
		if err := r.gets(leader, 10, 5); err != nil {
			t.Fatal(err)
		}
		for r.passed < 13 { // it takes them for those of the leader
			r.passed++
			var entry hraft.Log
			if err := r.raftLogs(true).GetLog(r.passed, &entry); err != nil || forStore(&entry) {
				t.Errorf("Raft finds %v (%v)", placeOf(&entry), err)
			}
			r.fsm.Apply(&entry)
		}
		leader.writes(11, 15, 5, 1000)
		leader.commit(15)
		store(r, leader.entries(11, 12))
		r.settle(asked)
		r.wantSettled(false)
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
		if got := testContents(t, r.store); !maps.Equal(got, before) || r.loading || !r.asks() {
			t.Errorf("the store has %v, refuses reads: %v, and asks for rows: %v; want %v", got, r.loading, r.asks(), before)
		}
		r.wantSaid("asks for a later snapshot")
		leader.commit(34)
		if err := r.gets(leader, 34, 5); err != nil {
			t.Fatal(err)
		}
		r.wantRowsOf(leader)
		if r.asks() {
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
		if last := r.lastIndex(); last != 0 {
			t.Errorf("the log still ends with entry %d", last)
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
			{"the log ends before it, perhaps with entries that are lost", place{15, 9}, 5, 5}, // they go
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
			by := members{configurationOf(voters...), index}
			got, err := r.persistsWith(by)
			if right := (members{configurationOf("n1", "n2"), 5}); err != nil {
				t.Errorf("%s: a snapshot with the members %v of entry %d: %v", when, voters, index, err)
			} else if want && !(got.index == index && got.are(by.Configuration)) || !want && !(got.index == right.index && got.are(right.Configuration)) {
				t.Errorf("%s: a snapshot has the members %v of entry %d", when, got.Servers, got.index)
			}
			if r.fsm.misled.Load() != !want || r.asks() != !want || r.fsm.mustNotLead() != !want {
				t.Errorf("%s: Raft goes by the members %v of entry %d, and the node asks for rows: %v", when, voters, index, r.asks())
			}
			r.fsm.misled.Store(false)
		}
		goesBy("nothing is known", 0, true)
		goesBy("the log says so", 5, true, "n1", "n2")
		goesBy("the log says so in another order", 5, true, "n2", "n1")
		goesBy("the log says something else", 5, false, "n1", "n2", "n3")
		goesBy("the log says nothing", 6, false, "n1", "n2", "n3")
		snapshot := r.snapshot(8, 1)
		snapshot.Configuration, snapshot.ConfigurationIndex = configurationOf("n1", "n2"), 5
		r.fsm.history.latest.Store(&place{8, 1})
		if err := r.logs.DeleteRange(1, 8); err != nil {
			t.Fatal(err)
		}
		goesBy("the snapshot says so", 5, true, "n1", "n2")
		goesBy("the snapshot says something else", 5, false, "n1", "n2", "n3")
		goesBy("the snapshot says that it was later", 4, false, "n1")
		r.snaps.metas = nil
		goesBy("nobody knows", 4, true, "n1")

		// It says so once, until it has the members of the leader.
		r.snaps.metas = []*hraft.SnapshotMeta{snapshot}
		wrong := members{configurationOf("n1", "n2", "n3"), 5}
		r.said.Reset()
		for _, want := range []string{"crash took the last change of the members", ""} {
			if _, err := r.persistsWith(wrong); err != nil {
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
		if r.asks() {
			t.Error("it has the members of the leader, and still asks for rows")
		}
	})
	t.Run("Raft does not notice that a change is certain", func(t *testing.T) {
		leader, r := newReplica(t), newReplica(t)
		for _, x := range []*replica{leader, r} {
			x.start()
			store(x, change(1, 1, "n1"))
		}
		r.writes(2, 3, 1, 0)
		store(r, change(4, 1, "n1", "n9"))
		r.writes(5, 10, 1, 0)
		r.commit(10)
		leader.writes(2, 4, 3, 1000)
		store(leader, change(5, 3, "n1", "n2"))
		leader.writes(6, 6, 3, 1000)
		store(leader, change(7, 3, "n1", "n2", "n3"))
		leader.writes(8, 12, 3, 1000)
		leader.commit(12)
		if !r.sent(place{1, 1}, leader.entries(2, 12)...) {
			t.Fatal("Raft refuses the entries of the leader")
		}
		r.commit(12)
		r.settle(12)
		r.wantRowsOf(leader)
		known := map[uint64][]hraft.ServerID{3: {"n1", "n2", "n3"}, 4: {"n1", "n9"}, 5: {"n1", "n2"}, 7: {"n1", "n2", "n3"}, 13: {"n1", "n3"}, 15: {"n1"}}
		r.said.Reset()
		snapshot := func(when string, certain, now uint64) {
			t.Helper()
			got, err := r.persistsWith(members{configurationOf(known[certain]...), certain}, known[now]...)
			if err != nil || got.index != 7 || !got.are(configurationOf(known[7]...)) {
				t.Errorf("%s: a snapshot has the members %v of entry %d (%v), want %v", when, got.Servers, got.index, err, known[7])
			}
			if r.fsm.mustNotLead() {
				t.Errorf("%s: it does not want to lead", when)
			}
			r.wantSaid("")
		}
		snapshots := func(where string) {
			t.Helper()
			snapshot("the last change is in "+where, 5, 7)
			snapshot("the last change is in "+where+", and the one before is lost", 4, 7)
			snapshot("the last change is in "+where+", and Raft goes by a lost one with the same members", 3, 3)
		}
		snapshots("the log")
		meta := r.snapshot(9, 3)
		meta.Configuration, meta.ConfigurationIndex = configurationOf(known[7]...), 7
		r.fsm.history.latest.Store(&place{9, 3})
		if err := r.logs.DeleteRange(1, 9); err != nil {
			t.Fatal(err)
		}
		snapshots("the last snapshot")
		store(r, change(13, 3, known[13]...))
		snapshot("the next one is not certain", 7, 13)
		snapshot("the next one is not certain, and Raft has missed the last one", 5, 13)
		r.writes(14, 14, 3, 1000)
		store(r, change(15, 3, known[15]...))
		snapshot("another one is just coming", 7, 13)
	})
	t.Run("nothing says who they were at the end of the snapshot", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 14, 3, 0)
		store(r, change(15, 3, "n1", "n2"))
		r.commit(12)
		if err := r.logs.pebble.DeleteRange(logKey(1), logKey(10), nil); err != nil {
			t.Fatal(err)
		}
		if got, err := r.persistsWith(members{configurationOf("n1", "n9"), 11}, "n1", "n2"); !errors.Is(err, errMisled) {
			t.Errorf("a snapshot of entry 12 has the members %v of entry %d (%v)", got.Servers, got.index, err)
		}
	})
	t.Run("a snapshot of the leader comes at the same time", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 24, 3, 0)
		store(r, change(25, 3, "n1", "n2"))
		r.writes(26, 30, 3, 0)
		r.commit(30)
		snapshot, err := r.fsm.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snapshot.Release()
		label := r.label
		if err := r.logs.DeleteRange(20, 30); err != nil { // with the change
			t.Fatal(err)
		}
		// The members of the leader have replaced those that Raft gave to the snapshot of this node.
		if err := r.gets(leaderWith(t, 27, 4), 27, 4); err != nil {
			t.Fatal(err)
		}
		r.said.Reset()
		r.members = configurationOf("n1", "n2") // Raft takes the new ones from the snapshot only after the store
		err = snapshot.Persist(&endingSink{new(droppedSink), label, members{r.members, 25}, func(members) (hraft.SnapshotSink, error) { return new(droppedSink), nil }, r.fsm.history.sync})
		if !errors.Is(err, errOutdated) {
			t.Errorf("Persist: %v", err)
		}
		if r.asks() || r.fsm.mustNotLead() {
			t.Error("it has the members of the leader, and asks for a snapshot")
		}
		r.wantSaid("")
	})
	t.Run("the store gets the snapshot of the leader, but Raft does not", func(t *testing.T) {
		// This node has a change that the others lost, and an earlier version made its store.
		leader, r := newReplica(t), newReplica(t)
		for _, x := range []*replica{leader, r} {
			x.start()
			store(x, change(1, 1, "n1", "n2"))
			x.writes(2, 5, 1, 0)
		}
		store(r, change(6, 2, "n1", "n2", "n3"))
		r.writes(7, 7, 2, 0)
		r.commit(7)
		if err := r.fsm.history.beginsAt(1); err != nil {
			t.Fatal(err)
		}
		leader.writes(6, 10, 3, 1000)
		leader.commit(7)
		if !r.sent(place{5, 1}, leader.entries(6, 8)...) {
			t.Fatal("Raft refuses the entries of the leader")
		}
		r.settle(7)
		r.wantNeedsRows()

		meta := leader.snapshot(7, 3)
		meta.Configuration, meta.ConfigurationIndex = configurationOf("n1", "n2"), 1
		r.snaps.add(meta, leader.snaps.raw[meta.ID])
		_, source, err := r.fsm.history.snaps.Open(meta.ID)
		if err != nil {
			t.Fatal(err)
		}
		half := openSnapshot{io.NopCloser(io.LimitReader(source, 20)), meta}
		if err := r.fsm.Restore(half); err == nil {
			t.Fatal("the store takes a part of the snapshot")
		}
		r.settle(7) // now it takes it all, from the same file
		r.wantRowsOf(leader)
		if !r.sent(place{8, 3}, leader.entries(9, 10)...) {
			t.Fatal("Raft refuses the next entries")
		}
		leader.commit(10)
		r.commit(10)
		r.wantRowsOf(leader)
		if err := r.fsm.trim(); err != nil {
			t.Fatal(err)
		}
		if first, err := r.logs.FirstIndex(); err != nil || first != 8 {
			t.Fatalf("the log begins with entry %d (%v), want 8", first, err)
		}
		// Raft still goes by the change that is lost.
		got, err := r.persistsWith(members{configurationOf("n1", "n2", "n3"), 6})
		if err != nil {
			t.Fatal(err)
		}
		if got.index != 1 || !got.are(configurationOf("n1", "n2")) {
			t.Errorf("the next snapshot has the members %v of entry %d", got.Servers, got.index)
		}
		if !r.asks() || !r.fsm.mustNotLead() {
			t.Error("Raft goes by a change that is lost, and nobody hears of it")
		}
	})
	t.Run("the log has entries from long before the snapshot", func(t *testing.T) {
		// An earlier version left them there when it got the snapshot of the leader, which knows a later change.
		r := newReplica(t)
		r.start()
		store(r, change(1, 8, "n1"))
		r.writes(2, 4, 8, 0)
		r.writes(21, 22, 8, 0)
		meta := r.snapshot(20, 8)
		meta.Configuration, meta.ConfigurationIndex = configurationOf("n1", "n2", "n3"), 15
		if err := r.fsm.history.begins(); err != nil {
			t.Fatal(err)
		}
		if got := r.fsm.history.base(); got.ID != meta.ID || got.ConfigurationIndex != 15 || !(members{Configuration: got.Configuration}).are(meta.Configuration) {
			t.Errorf("Raft begins with the snapshot %q and the members %v of entry %d", got.ID, got.Configuration.Servers, got.ConfigurationIndex)
		}
	})
	t.Run("those after an entry", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(5, 5, 1, 0)
		store(r, change(6, 1, "n1", "n2"))
		r.writes(7, 8, 1, 0)
		store(r, change(9, 1, "n1", "n2", "n3"))
		r.writes(10, 12, 1, 0)
		for index, at := range map[uint64]uint64{4: 2, 7: 6} { // the snapshots, and the entries that say who they are
			meta := r.snapshot(index, 1)
			meta.Configuration, meta.ConfigurationIndex = configurationOf(hraft.ServerID(fmt.Sprint("n", at))), at
		}
		r.fsm.history.latest.Store(&place{4, 1})
		r.snapshot(3, 2) // it has writes that are lost
		for index, want := range map[uint64]members{
			4:  {configurationOf("n2"), 2},
			5:  {configurationOf("n2"), 2},
			6:  {configurationOf("n1", "n2"), 6},
			8:  {configurationOf("n1", "n2"), 6},
			9:  {configurationOf("n1", "n2", "n3"), 9},
			12: {configurationOf("n1", "n2", "n3"), 9},
			20: {configurationOf("n1", "n2", "n3"), 9},
		} {
			if got, err := r.fsm.history.membersAt(index); err != nil || got.index != want.index || !got.are(want.Configuration) {
				t.Errorf("after entry %d the members are %v of entry %d (%v), want %v of entry %d", index, got.Servers, got.index, err, want.Servers, want.index)
			}
		}
		if got, err := r.fsm.history.membersAt(3); !errors.Is(err, errMisled) {
			t.Errorf("nothing says who the members were after entry 3, and yet they are %v (%v)", got.Servers, err)
		}
	})
}

// TestSnapshotWithOtherMembers: Raft has begun a snapshot with members of the group that are wrong. The one that
// takes its place has the right ones, and nothing is left of the first.
func TestSnapshotWithOtherMembers(t *testing.T) {
	old, right := members{configurationOf("n1", "n2"), 5}, members{configurationOf("n1", "n2", "n3"), 3}
	begin := func(t *testing.T) (string, *hraft.FileSnapshotStore, *endingSink) {
		t.Helper()
		dir := t.TempDir()
		files, err := hraft.NewFileSnapshotStore(dir, 3, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		r := newReplica(t)
		r.start()
		_, trans := hraft.NewInmemTransport("n1")
		sink, err := offeredSnapshots{files, r.fsm}.Create(hraft.SnapshotVersionMax, 10, 2, old.Configuration, old.index, trans)
		if err != nil {
			t.Fatal(err)
		}
		return dir, files, sink.(*endingSink)
	}
	for _, c := range []struct {
		name  string
		with  members
		stays bool
	}{
		{"the same", old, true},
		{"the same in another order", members{configurationOf("n2", "n1"), 5}, true},
		{"the same of another entry", members{old.Configuration, 4}, false},
		{"others of the same entry", members{right.Configuration, 5}, false},
		{"others", right, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir, files, sink := begin(t)
			first := sink.SnapshotSink
			if err := sink.with(c.with); err != nil {
				t.Fatal(err)
			}
			if stays := sink.SnapshotSink == first; stays != c.stays {
				t.Errorf("the snapshot is still the first one: %v", stays)
			}
			if _, err := sink.Write([]byte("rows")); err != nil {
				t.Fatal(err)
			}
			if err := sink.Close(); err != nil {
				t.Fatal(err)
			}
			all, err := files.List()
			if err != nil || len(all) != 1 {
				t.Fatalf("the snapshots are %v (%v)", all, err)
			}
			if got := (members{all[0].Configuration, all[0].ConfigurationIndex}); all[0].Index != 10 || all[0].Term != 2 || got.index != c.with.index || !got.are(c.with.Configuration) {
				t.Errorf("the snapshot {%d %d} has the members %v of entry %d", all[0].Index, all[0].Term, got.Servers, got.index)
			}
			if left, err := filepath.Glob(filepath.Join(dir, "snapshots", "*")); err != nil || len(left) != 1 {
				t.Errorf("these files are there: %v (%v)", left, err)
			}
		})
	}
	t.Run("the disk is full", func(t *testing.T) {
		_, files, sink := begin(t)
		full := errors.New("full")
		sink.create = func(members) (hraft.SnapshotSink, error) { return nil, full }
		if err := sink.with(right); !errors.Is(err, full) {
			t.Errorf("with: %v", err)
		}
		if err := sink.Cancel(); err != nil { // Persist does so
			t.Error(err)
		}
		if all, err := files.List(); err != nil || len(all) != 0 {
			t.Errorf("the snapshots are %v (%v)", all, err)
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
			err = snapshot.Persist(&endingSink{SnapshotSink: sink, end: sink.end, sync: r.fsm.history.sync})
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
	t.Run("the lost one ends long before", func(t *testing.T) {
		r := lostSnapshot(t)
		r.snapshot(12, 2)
		if err := r.logs.DeleteRange(1, 11); err != nil {
			t.Fatal(err)
		}
		if got := first(r); got != 12 {
			t.Errorf("the log begins with entry %d, want 12", got)
		}
		for range 2 { // the entry right before the log says nothing about it
			for _, snapshot := range r.snaps.metas {
				if usable, err := r.fsm.history.usable(*snapshot); err != nil || usable != (snapshot.Index == 12) {
					t.Errorf("the snapshot of entry %d is of use: %v (%v)", snapshot.Index, usable, err)
				}
			}
			r.start()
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

// TestEntriesBeforeASnapshot: the log ends before a snapshot, or has a gap there. Raft goes on after the snapshot, and
// never looks at the entries before that again. But when the node leads, a new follower would get them.
func TestEntriesBeforeASnapshot(t *testing.T) {
	// The leader of term 4 has the entries 1 to 12, and this node a snapshot of entry 10. Its log ends with
	// entry 6, and those from 4 on are of another term.
	nodes := func(t *testing.T, term uint64) (leader, r *replica) {
		t.Helper()
		leader, r = newReplica(t), newReplica(t)
		for _, x := range []*replica{leader, r} {
			x.start()
			x.writes(1, 3, 1, 0)
			x.writes(4, 10, 4, 1000)
			x.commit(5)
			x.snapshot(5, 4)
			x.commit(10)
		}
		r.snapshot(10, 4)
		leader.writes(11, 12, 4, 1000)
		r.crash(3)
		r.writes(4, 6, term, 0)
		return leader, r
	}
	wantLog := func(t *testing.T, r *replica, want ...uint64) {
		t.Helper()
		var got []uint64
		for i := uint64(1); i <= 20; i++ {
			if found, err := r.fsm.history.get(i, new(hraft.Log)); err != nil {
				t.Fatal(err)
			} else if found {
				got = append(got, i)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("the log has the entries %v, want %v", got, want)
		}
	}

	t.Run("a crash brings back what the log once had", func(t *testing.T) {
		for _, empty := range []bool{false, true} {
			leader, r := nodes(t, 2)
			if empty {
				r.store = openMemPebble(t)
			}
			for range 2 {
				if goesOn := r.start(); goesOn == empty {
					t.Errorf("the store goes on: %v", goesOn)
				}
				empty = false
				wantLog(t, r)
				r.wantBase(10, 4)
				r.wantComplete(true)
				if usable, err := r.fsm.history.usable(hraft.SnapshotMeta{ID: "4-5", Index: 5, Term: 4}); err != nil || usable {
					t.Errorf("nothing says any more whether the older snapshot has lost writes, but it is of use (%v)", err)
				}
			}
			if !r.sent(place{10, 4}, leader.entries(11, 12)...) {
				t.Fatal("Raft refuses what comes after its snapshot")
			}
			leader.commit(12)
			r.commit(12)
			r.wantRowsOf(leader)
			r.wantDoubt(false)
			wantLog(t, r, 11, 12)
		}
	})
	t.Run("they lead to the snapshot", func(t *testing.T) {
		leader, r := nodes(t, 4)
		r.start()
		wantLog(t, r, 1, 2, 3, 4, 5, 6)
		r.wantBase(10, 4)
		if usable, err := r.fsm.history.usable(hraft.SnapshotMeta{ID: "4-5", Index: 5, Term: 4}); err != nil || !usable {
			t.Errorf("the older snapshot is of no use (%v)", err)
		}
		if !r.sent(place{10, 4}, leader.entries(11, 12)...) {
			t.Fatal("Raft refuses what comes after its snapshot")
		}
		wantLog(t, r, 1, 2, 3, 4, 5, 6, 11, 12)
		r.wantSaid("")
	})
	t.Run("the snapshot has lost writes", func(t *testing.T) {
		_, r := nodes(t, 5)
		r.start()
		wantLog(t, r, 1, 2, 3, 4, 5, 6)
		r.wantBase(0, 0)
	})
	t.Run("the log goes on after the snapshot", func(t *testing.T) {
		for term, want := range map[uint64][]uint64{2: {11, 12}, 4: {1, 2, 3, 4, 5, 6, 11, 12}} {
			leader, r := nodes(t, term)
			r.writes(11, 12, 4, 1000) // an earlier version had such logs
			r.start()
			wantLog(t, r, want...)
			r.wantBase(10, 4)
			r.wantComplete(true)
			leader.commit(12)
			r.commit(12)
			r.wantRowsOf(leader)
		}
	})
	t.Run("the log has other entries there", func(t *testing.T) {
		_, r := nodes(t, 2)
		r.writes(7, 11, 2, 0) // so the snapshot is not from this log
		r.start()
		wantLog(t, r, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)
		r.wantBase(0, 0)
	})
	// between returns a node that has got other entries from a leader of a term, which failed before it sent them all.
	between := func(t *testing.T, term uint64) (leader, r *replica) {
		t.Helper()
		leader, r = nodes(t, 4)
		r.writes(7, 10, 4, 1000)
		r.start()
		r.commit(10)
		wantLog(t, r, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
		failed := leaderWith(t, 6, term)
		if !r.sent(place{3, 1}, failed.entries(4, 6)...) {
			t.Fatal("Raft refuses the entries of the leader that fails")
		}
		wantLog(t, r, 1, 2, 3, 4, 5, 6)
		return leader, r
	}
	t.Run("the next leader has what the snapshot has", func(t *testing.T) {
		for _, settles := range []bool{false, true} {
			leader, r := between(t, 2)
			if settles {
				r.settle(10)
				r.wantSettled(false)
			}
			if !r.sent(place{10, 4}, leader.entries(11, 12)...) {
				t.Fatal("Raft refuses what comes after its snapshot")
			}
			wantLog(t, r, 11, 12)
			leader.commit(12)
			r.commit(12)
			r.wantRowsOf(leader)
			r.wantDoubt(false)
			r.wantComplete(true)
			if r.asks() {
				t.Error("the node asks for a snapshot")
			}
		}
	})
	t.Run("the next leader comes while the store begins again", func(t *testing.T) {
		for at, comes := 1, true; comes; at++ { // with this many reads of the log before
			leader, r := between(t, 5) // that is a later one, so the snapshot seems to have lost writes
			leader.noop(13, 6)
			logs := &changingLogs{logStore: r.logs, then: map[int]func(){}}
			r.fsm.history.logs, comes = logs, false
			logs.then[at] = func() {
				comes = true
				if !r.sent(place{10, 4}, leader.entries(11, 13)...) {
					t.Fatal("Raft refuses what comes after its snapshot")
				}
			}
			for range 6 {
				_ = r.fsm.settleAt(10) // an entry can be gone just now
			}
			if !comes {
				if !strings.Contains(r.said.String(), "begins again") {
					t.Errorf("the store did not begin again: %q", r.said.String())
				}
				break
			}
			wantLog(t, r, 11, 12, 13)
			leader.commit(13)
			r.commit(13)
			r.settle(13)
			r.wantRowsOf(leader)
			r.wantSettled(true)
			if r.asks() {
				t.Errorf("after %d reads the node asks for a snapshot: %q", at, r.said.String())
			}
		}
	})
	t.Run("the next leader has the other entries", func(t *testing.T) {
		_, r := between(t, 2)
		r.start()
		wantLog(t, r) // nobody could tell that from a crash
		next := leaderWith(t, 6, 2)
		next.writes(7, 9, 5, 1000)
		if r.sent(place{6, 2}, next.entries(7, 9)...) {
			t.Error("Raft goes on from entries that are not there")
		}
		if !r.asks() {
			t.Error("the node does not ask for a snapshot")
		}
		next.commit(9)
		if err := r.gets(next, 9, 5); err != nil {
			t.Fatal(err)
		}
		next.writes(10, 12, 5, 1000)
		if !r.sent(place{9, 5}, next.entries(10, 12)...) {
			t.Fatal("Raft refuses what comes after the snapshot")
		}
		next.commit(12)
		r.commit(12)
		r.wantRowsOf(next)
	})
	t.Run("this node leads next", func(t *testing.T) {
		leader, r := between(t, 2)
		had := testContents(t, r.store)
		if err := r.raftLogs(false).StoreLogs([]*hraft.Log{{Index: 11, Term: 5, Type: hraft.LogNoop}}); err != nil {
			t.Fatal(err)
		}
		wantLog(t, r, 11)
		r.writes(12, 12, 5, 2000)
		r.settle(10)
		r.commit(12)
		leader.crash(10)
		leader.noop(11, 5)
		leader.writes(12, 12, 5, 2000)
		leader.commit(12)
		r.wantRowsOf(leader)
		r.wantDoubt(false)
		if got := testContents(t, r.store); got["only/1010"] != had["only/1010"] {
			t.Errorf("the store has %v", got)
		}
	})
	t.Run("the leader sent the snapshot, and a crash came before it replaced the log", func(t *testing.T) {
		for _, hasRows := range []bool{true, false} { // or the crash took these from the store
			leader, r := leaderWith(t, 10, 4), newReplica(t)
			r.start()
			r.writes(1, 6, 2, 0)
			r.commit(3)
			before := copyOf(t, r.store)
			r.fsm.history.logs = failingLogs{r.logs}
			if err := r.gets(leader, 10, 4); err == nil {
				t.Fatal("the log is still there")
			}
			if !hasRows {
				r.store = before
			}
			if goesOn := r.start(); goesOn != hasRows {
				t.Errorf("the store has the rows: %v, and goes on: %v", hasRows, goesOn)
			}
			wantLog(t, r)
			r.wantBase(10, 4)
			r.wantComplete(true)
			leader.writes(11, 12, 4, 1000)
			if !r.sent(place{10, 4}, leader.entries(11, 12)...) {
				t.Fatal("Raft refuses what comes after the snapshot")
			}
			leader.commit(12)
			r.commit(12)
			r.wantRowsOf(leader)
			r.wantDoubt(false)
		}
	})
	t.Run("they stay if the disk fails", func(t *testing.T) {
		_, r := nodes(t, 2)
		logs, stable := newRaftStores(r.log, false)
		history, err := openHistory(failingLogs{logs}, stable, snapshotStore{r.snaps}, r.store)
		if err != nil {
			t.Fatal(err)
		}
		r.fsm.history = history
		if _, err := r.fsm.resume("n1"); err == nil {
			t.Error("the node starts, and can send what does not lead to its snapshot")
		}
		wantLog(t, r, 1, 2, 3, 4, 5, 6)
	})
}

// TestSnapshotWaitsForTheLog: a crash must not bring back entries that the log had before those that lead to a
// snapshot. The snapshot itself always waits for the disk.
func TestSnapshotWaitsForTheLog(t *testing.T) {
	disk := vfs.NewStrictMem()
	open := func(t *testing.T) *pebbledb.DB {
		t.Helper()
		db, err := pebbledb.Open("log", &pebbledb.Options{FS: disk})
		if err == nil {
			err = syncStoreDir(disk, "")
		}
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	r := newReplica(t)
	r.log = open(t)
	defer func() { _ = r.log.Close() }()
	r.start()
	r.writes(1, 10, 1, 0)
	r.commit(6)
	if err := r.log.LogData(nil, pebbledb.Sync); err != nil {
		t.Fatal(err)
	}
	if err := r.logs.DeleteRange(7, 10); err != nil {
		t.Fatal(err)
	}
	r.writes(7, 9, 2, 100)
	r.commit(9)
	persist := func(sink *testSink, sync func() error) error {
		t.Helper()
		snapshot, err := r.fsm.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snapshot.Release()
		return snapshot.Persist(&endingSink{SnapshotSink: sink, end: sink.end, sync: sync})
	}

	failing, broken := &testSink{r: r, end: place{9, 2}}, errors.New("the disk is broken")
	if err := persist(failing, func() error { return broken }); !errors.Is(err, broken) || !failing.canceled || len(r.snaps.metas) > 0 {
		t.Errorf("the log is not on the disk, but there are the snapshots %v (%v)", r.snaps.metas, err)
	}

	sink := &testSink{r: r, end: place{9, 2}, onClose: func() { disk.SetIgnoreSyncs(true) }} // the crash
	if err := persist(sink, r.fsm.history.sync); err != nil {
		t.Fatal(err)
	}
	if err := r.log.Close(); err != nil {
		t.Fatal(err)
	}
	disk.ResetToSyncedState()
	disk.SetIgnoreSyncs(false)
	r.log = open(t)
	r.start()
	r.wantBase(9, 2)
	for i := uint64(7); i <= 10; i++ {
		var entry hraft.Log
		if found, err := r.fsm.history.get(i, &entry); err != nil || found != (i < 10) || found && entry.Term != 2 {
			t.Errorf("entry %d of the log: %v, of term %d (%v)", i, found, entry.Term, err)
		}
	}
	r.wantSettled(true)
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
		if got := testContents(t, r.store); got["only/107"] != 107 || r.loading {
			t.Errorf("the store has %v, and refuses reads: %v", got, r.loading)
		}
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
	t.Run("the store ends there", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(10)
		had := testContents(t, r.store)
		r.snapshot(10, 1)
		r.crash(6)
		if !r.start() {
			t.Error("the store does not go on")
		}
		r.writes(11, 12, 2, 200)
		r.batches = 0
		r.settle(12)
		r.want(2, had, 11, 12) // and nothing from before the gap again
		r.wantSettled(true)
	})
	t.Run("the log goes on from another entry than the store", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(10)
		if err := errors.Join(r.log.DeleteRange(logKeyPrefix, logKey(11), nil), r.fsm.history.beginsAfter(place{10, 2}, r.log)); err != nil {
			t.Fatal(err)
		}
		r.writes(11, 12, 3, 200)
		r.fsm.lost(10)
		r.settle(12)
		r.wantNeedsRows()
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
	// gap returns a node whose log has the entries 1 to 6 and 10 to 12.
	gap := func(t *testing.T) *replica {
		r := newReplica(t)
		r.start()
		r.writes(1, 6, 3, 0)
		r.commit(6)
		r.writes(10, 12, 3, 0)
		return r
	}
	t.Run("the leader sends a snapshot that ends there", func(t *testing.T) {
		leader, r := newReplica(t), gap(t)
		leader.start()
		leader.writes(1, 14, 3, 0)
		had := testContents(t, r.store)
		for _, index := range []uint64{5, 8} {
			if _, err := (offeredSnapshots{r.snaps, r.fsm}).Create(1, index, 3, hraft.Configuration{}, 0, nil); !errors.Is(err, errNoWayOn) {
				t.Errorf("a snapshot of entry %d: %v", index, err)
			}
			if !r.asks() {
				t.Error("the node does not ask for a later one")
			}
			r.wantSaid("asks for a later snapshot")
			r.fsm.isNotStuck()
			// The log can have changed while the snapshot was on its way.
			leader.commit(index)
			if err := r.gets(leader, index, 3); !errors.Is(err, errNoWayOn) {
				t.Errorf("a snapshot of entry %d: %v", index, err)
			}
			if got := testContents(t, r.store); !maps.Equal(got, had) || r.loading || r.lastIndex() != 12 {
				t.Errorf("the store has %v, and refuses reads: %v; the log ends with entry %d; want %v", got, r.loading, r.lastIndex(), had)
			}
			r.wantSettled(true)
		}
		for _, index := range []uint64{9, 12, 14} { // nothing is missing after these
			if _, err := (offeredSnapshots{r.snaps, r.fsm}).Create(1, index, 3, hraft.Configuration{}, 0, nil); err != nil {
				t.Errorf("a snapshot of entry %d: %v", index, err)
			}
		}
		leader.commit(9)
		if err := r.gets(leader, 9, 3); err != nil || r.lastIndex() != 12 || r.asks() {
			t.Errorf("the log goes on from the snapshot, but ends with entry %d (%v), and the node asks for another one: %v", r.lastIndex(), err, r.asks())
		}
		leader.commit(14)
		if !r.sent(place{12, 3}, leader.entries(13, 14)...) {
			t.Error("Raft does not go on")
		}
		r.commit(14)
		r.wantRowsOf(leader)
	})
	t.Run("the leader sends a snapshot, and has other entries", func(t *testing.T) {
		for _, index := range []uint64{5, 6, 7, 8, 9, 10, 12, 14} {
			leader, r := leaderWith(t, index, 4), gap(t)
			if _, err := (offeredSnapshots{r.snaps, r.fsm}).Create(1, index, 4, hraft.Configuration{}, 0, nil); err != nil {
				t.Errorf("a snapshot of entry %d: %v", index, err)
			}
			if err := r.gets(leader, index, 4); err != nil {
				t.Fatalf("a snapshot of entry %d: %v", index, err)
			}
			if last := r.lastIndex(); last != 0 {
				t.Errorf("a snapshot of entry %d: the log still ends with entry %d", index, last)
			}
			leader.writes(index+1, index+3, 4, 1000)
			leader.commit(index + 3)
			if index == 12 {
				r.start() // Raft remembers that the log ended there, and not which entry it was
			}
			if !r.sent(place{index, 4}, leader.entries(index+1, index+3)...) {
				t.Errorf("Raft does not go on after entry %d", index)
			}
			r.commit(index + 3)
			r.wantRowsOf(leader)
			r.wantSettled(true)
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
		goes  bool // the log does
		lost  int  // so many are known to have lost writes
	}{
		{"the newest that is right", 1, []place{{5, 7}, {30, 6}, {40, 5}, {20, 5}}, place{40, 5}, false, 0},
		{"the log ends before it", 1, []place{{60, 5}, {40, 5}}, place{60, 5}, false, 0},
		{"the log begins after others", 31, []place{{5, 7}, {30, 6}, {40, 5}, {20, 5}}, place{40, 5}, false, 0},
		{"none is right, but the log is whole", 1, []place{{5, 7}, {30, 6}}, place{}, false, 0},
		{"none is right, but the log goes on from one", 10, []place{{5, 7}, {30, 6}}, place{30, 6}, false, 0},
		{"the log does not go on from the one that is right", 25, []place{{5, 7}, {30, 6}, {20, 5}}, place{30, 6}, false, 0},
		{"the leader has replaced the log", 25, []place{{15, 7}, {15, 7}, {12, 7}}, place{15, 7}, true, 0},
		{"the leader has replaced the log, after others had lost writes", 25, []place{{15, 7}, {12, 6}, {12, 6}}, place{12, 6}, true, 1},
		{"nothing leads to the log, but it can be right", 25, []place{{15, 5}, {12, 5}}, place{15, 5}, false, 0},
		{"nothing leads to the log but what has lost writes", 25, []place{{15, 7}}, place{15, 7}, false, 1},
	} {
		if err := r.logs.pebble.DeleteRange(logKey(1), logKey(c.first), nil); err != nil {
			t.Fatal(err)
		}
		r.snaps.metas = nil
		for i, snapshot := range c.snaps {
			r.snaps.metas = append(r.snaps.metas, &hraft.SnapshotMeta{ID: fmt.Sprint(i), Index: snapshot.index, Term: snapshot.term})
		}
		lost := []string{"0", "1", "2"}[:c.lost]
		r.fsm.history.lost.Store(&lost)
		r.fsm.history.least.Store(20)
		if err := r.fsm.history.begins(); err != nil {
			t.Fatal(err)
		}
		if got := r.fsm.history.base(); (place{got.Index, got.Term}) != c.want {
			t.Errorf("%s: Raft begins with the snapshot {%d %d}, want %v", c.name, got.Index, got.Term, c.want)
		}
		last, err := r.logs.LastIndex()
		if err != nil || (last == 0) != c.goes {
			t.Errorf("%s: the log goes up to %d (%v)", c.name, last, err)
		}
		if c.goes { // the store can take the rows of the snapshot, and the next start finds the same
			usable, err1 := r.fsm.history.usable(r.fsm.history.base())
			raw, err2 := r.fsm.history.stable.Get(logIDKey)
			if err := errors.Join(err1, err2); err != nil || !usable || binary.BigEndian.Uint64(raw[len(logID{}):]) != c.want.index {
				t.Errorf("%s: the snapshot is usable: %v; the node keeps %x (%v)", c.name, usable, raw, err)
			}
			if before := r.fsm.history.before.Load(); before == nil || *before != c.want {
				t.Errorf("%s: the log goes on after %v", c.name, before)
			}
		}
		r.fsm.history.before.Store(nil)
		r.writes(1, 50, 5, 0)
	}
}

// TestSnapshotThatDoesNotLoad: a node needs the rows of the leader, and gets them. But they do not come
// into the store, for instance because the disk is full. For Raft, there was no snapshot then. It
// goes on to pass on entries of the log, and panics if one is missing.
func TestSnapshotThatDoesNotLoad(t *testing.T) {
	leader, r := leaderWith(t, 12, 2), newReplica(t)
	r.start()
	r.writes(1, 10, 1, 0)
	r.commit(10)
	if err := r.fsm.history.beginsAt(1); err != nil { // as if an earlier version had made the store
		t.Fatal(err)
	}
	r.crash(6)
	r.start()
	r.writes(7, 14, 2, 100)
	r.settle(9)
	r.wantNeedsRows()
	r.passed = 9

	raw := leader.snapshot(12, 2)
	leader.snaps.raw[raw.ID] = leader.snaps.raw[raw.ID][:20]
	r.snaps.add(raw, leader.snaps.raw[raw.ID])
	_, source, err := r.fsm.history.snaps.Open(raw.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.fsm.Restore(source); err == nil {
		t.Error("the store takes a part of a snapshot")
	}
	if err := r.fsm.newBase(func() error { return nil }, func() error { return errors.New("no snapshot now") }); err == nil {
		t.Error("the log has a new beginning")
	}
	if all, err := r.logs.hasAll(r.passed+1, 14); err != nil || !all {
		t.Errorf("the log lacks entries that Raft has not passed on yet (%v)", err)
	}
	if !r.loading {
		t.Error("the store answers reads with a part of the rows")
	}
	if err := r.gets(leader, 12, 2); err != nil {
		t.Fatal(err)
	}
	r.wantRowsOf(leader)
	r.commit(14)
	r.wantDoubt(false)
}

// TestCertainEntriesMeanwhile: the store is in doubt, and the leader sends a snapshot. Raft takes more for
// certain in the meantime, but does not pass that on after the snapshot. So what is certain counts as
// soon as nobody else has the store any more, not as it was before.
func TestCertainEntriesMeanwhile(t *testing.T) {
	r := newReplica(t)
	r.start()
	r.writes(1, 10, 3, 0)
	r.commit(10)
	r.fsm.lost(10)
	r.fsm.committed = func() uint64 {
		if r.fsm.mu.TryLock() {
			r.fsm.mu.Unlock()
			t.Error("this can be outdated")
		}
		return 24
	}
	for range 2 {
		if err := r.fsm.settleNow(); err != nil {
			t.Fatal(err)
		}
		r.wantSettled(false) // Raft does not pass on entries 11 to 24, whenever they come
		r.writes(11, 20, 4, 0)
	}
	r.writes(21, 24, 4, 0)
	if err := r.fsm.settleNow(); err != nil {
		t.Fatal(err)
	}
	r.wantSettled(true)
	r.batches = 0
	r.want(0, nil, 1, 24)
}

// changingLogs does something right before one of the times that the store reads the log.
type changingLogs struct {
	*logStore
	reads int
	then  map[int]func()
}

func (l *changingLogs) read() {
	l.reads++
	if do := l.then[l.reads]; do != nil {
		do()
	}
}

func (l *changingLogs) GetLog(index uint64, entry *hraft.Log) error {
	l.read()
	return l.logStore.GetLog(index, entry)
}

func (l *changingLogs) FirstIndex() (uint64, error) {
	l.read()
	return l.logStore.FirstIndex()
}

func (l *changingLogs) next(from uint64) (uint64, error) {
	l.read()
	return l.logStore.next(from)
}

func (l *changingLogs) LastIndex() (uint64, error) {
	l.read()
	return l.logStore.LastIndex()
}

func (l *changingLogs) hasAll(from, to uint64) (bool, error) {
	l.read()
	return l.logStore.hasAll(from, to)
}

// TestEndChangesWhileTheStoreFollows: the log gets another end, and then one more while the store reads
// it. With a part of each the store would still have the mark of an entry that the log has, so nobody
// would ever notice.
func TestEndChangesWhileTheStoreFollows(t *testing.T) {
	const last, next, end = 10, 11, 13 // what the store has, what Raft passes on then, and what the log has
	for _, c := range []struct {
		name     string
		snapshot uint64
		comes    bool // the next entry comes from Raft, and the store settles before it
	}{
		{"nobody writes", 0, false},
		{"nobody writes, and there is a snapshot", 3, false},
		{"the next entry comes", 0, true},
		{"the next entry comes, and there is a snapshot", 3, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			for begin := uint64(4); begin <= end; begin++ { // the first entry of the last end
				for pause := range 3 { // for so many reads the log is short
					for at, changed := 1, true; changed; at++ {
						changed = false
						t.Run(fmt.Sprintf("from %d, %d+%d", begin, at, pause), func(t *testing.T) {
							r := newReplica(t)
							r.start()
							r.writes(1, c.snapshot, 1, 0)
							r.commit(c.snapshot)
							if c.snapshot > 0 {
								r.snapshot(c.snapshot, 1)
							}
							r.writes(c.snapshot+1, last, 1, 0)
							r.commit(last)
							if err := r.logs.DeleteRange(5, last); err != nil {
								t.Fatal(err)
							}
							r.writes(5, end, 2, 100)

							logs := &changingLogs{logStore: r.logs, then: map[int]func(){}}
							r.fsm.history.logs = logs
							cut := func() {
								changed = true
								if err := r.logs.DeleteRange(begin, end); err != nil {
									t.Fatal(err)
								}
							}
							grows := func() { r.writes(begin, end+1, 3, 200) }
							if logs.then[at] = cut; pause == 0 {
								logs.then[at] = func() { cut(); grows() }
							} else {
								logs.then[at+pause] = grows
							}
							if c.comes {
								_ = r.fsm.Apply(r.entries(next, next)[0]) // it can be lost by then
								r.passed = next
							}
							for range 6 {
								if err := r.fsm.settleAt(r.passed); err != nil {
									t.Errorf("settle: %v", err)
								}
							}
							if !changed {
								return
							}
							r.wantSettled(true)
							r.commit(end + 1)
							want := map[string]uint64{}
							for i := uint64(1); i <= end+1; i++ {
								n := i
								if i >= begin {
									n += 200
								} else if i >= 5 {
									n += 100
								}
								want[fmt.Sprintf("row/%d", i%4)], want[fmt.Sprintf("only/%d", n)] = n, n
							}
							if got := testContents(t, r.store); !maps.Equal(got, want) || r.loading {
								t.Errorf("the store has %v, and refuses reads: %v; want %v", got, r.loading, want)
							}
							if strings.Contains(r.said.String(), errNeedsRows.Error()) || strings.Contains(r.said.String(), "nothing here leads") {
								t.Errorf("it said %q", r.said.String())
							}
						})
					}
				}
			}
		})
	}
}

// deletesMark says whether a batch takes the mark of the store away.
func deletesMark(t *testing.T, repr []byte) (deletes bool) {
	t.Helper()
	batch, count := pebbledb.ReadBatch(repr)
	for range count {
		kind, key, _, ok, err := batch.Next()
		if err != nil || !ok {
			t.Fatalf("the batch is not right: %v", err)
		}
		if bytes.Equal(key, storage.AppliedKey) {
			deletes = kind == pebbledb.InternalKeyKindDelete
		}
	}
	return deletes
}

// TestEarlierVersionInBetween: a node goes back to an earlier version and then forward again. The earlier one
// does not know the mark of the store, and applies the log from its first entry on. If the mark stayed, the
// store would seem to be where it was before.
func TestEarlierVersionInBetween(t *testing.T) {
	// takesMark says whether the next command of a node also takes the mark away.
	takesMark := func(r *replica) (bool, func()) {
		r.t.Helper()
		before := r.command(1, 1, 1).Data
		repr := append(make([]byte, 0, 2*len(before)), before...) // with room for more
		got, done, err := (&DB{fsm: r.fsm}).forEarlier(repr)
		if err != nil {
			r.t.Fatal(err)
		}
		if !bytes.Equal(repr, before) {
			r.t.Error("the batch of the client has changed")
		}
		takes := deletesMark(r.t, got)
		if !takes && !bytes.Equal(got, before) {
			r.t.Error("the batch has changed for nothing")
		}
		return takes, done
	}
	t.Run("the first commands take the mark", func(t *testing.T) {
		r := newReplica(t)
		wants := func(when string, want bool) (done func()) {
			t.Helper()
			got, done := takesMark(r)
			if got != want || want != (done != nil) {
				t.Errorf("%s: the next command takes the mark away: %v", when, got)
			}
			return done
		}
		r.start()
		wants("at first", true)
		wants("the group has not confirmed the first yet", true)()
		wants("the group has it", false)
		r.writes(1, 3, 1, 0)
		r.commit(3)
		if err := r.logs.DeleteRange(2, 3); err != nil {
			t.Fatal(err)
		}
		wants("the log has lost its end, perhaps with that command", true)()
		wants("the group has it again", false)
		r.start()
		wants("after a start", true)
	})

	// back is a store whose first entry is a command of this version. Then an earlier one applies the log up to
	// an entry, which has the term 2 from entry 11 on.
	back := func(t *testing.T, to uint64) *replica {
		r := newReplica(t)
		r.start()
		first := r.command(1, 1, 1)
		repr, _, err := (&DB{fsm: r.fsm}).forEarlier(first.Data)
		if err != nil {
			t.Fatal(err)
		}
		first.Data = repr
		if err := r.logs.StoreLog(first); err != nil {
			t.Fatal(err)
		}
		r.writes(2, 10, 1, 0)
		r.commit(10)
		r.want(10, nil, 1, 10)
		if m, err := readMark(r.store); err != nil || m.place != (place{10, 1}) {
			t.Errorf("the store has the mark %+v (%v)", m, err)
		}
		r.writes(11, to, 2, 0)
		for _, entry := range r.entries(1, to) {
			repr, err := decodeRaftPayload(entry.Data)
			if err != nil {
				t.Fatal(err)
			}
			b := r.store.NewBatch()
			if err := errors.Join(b.SetRepr(bytes.Clone(repr)), b.Commit(pebbledb.NoSync), b.Close()); err != nil {
				t.Fatal(err)
			}
		}
		return r
	}
	t.Run("readers see nothing old", func(t *testing.T) {
		r := back(t, 20)
		want := testContents(t, r.store)
		r.start()
		for i := uint64(0); i <= 20; i++ {
			r.commit(i)
			if got := testContents(t, r.store); !r.loading && !maps.Equal(got, want) {
				t.Errorf("after entry %d a reader sees %v, and saw %v before", i, got, want)
			}
		}
		r.want(r.batches, nil, 1, 20)
		r.wantDoubt(false)
	})
	for _, lost := range []uint64{0, 3, 8} { // of the entries that only the earlier version has applied
		t.Run(fmt.Sprintf("then a crash takes the last %d entries", lost), func(t *testing.T) {
			r := back(t, 20)
			r.crash(20 - lost)
			r.start()
			r.writes(21-lost, 22, 3, 100)
			r.commit(22)
			r.settle(22)
			r.wantDoubt(false)
			r.want(r.batches, nil, 1, 22)
		})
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
		r.fsm.stuck.Store(0)
		_ = logs.GetLog(index, new(hraft.Log))
		if got := r.asks(); got != stuck {
			t.Errorf("Raft looks for entry %d of 4 to 6, 9 and 10, and the node asks for a snapshot: %v", index, got)
		}
		r.fsm.stuck.Store(0)
		if _ = r.raftLogs(false).GetLog(index, new(hraft.Log)); r.asks() {
			t.Errorf("a leader that looks for entry %d asks for a snapshot", index)
		}
	}
	r.fsm.stuck.Store(r.term)
	if err := logs.StoreLogs([]*hraft.Log{r.command(11, 1, 11)}); err != nil || r.asks() {
		t.Errorf("Raft goes on (%v), and the node asks for a snapshot: %v", err, r.asks())
	}

	// The library deletes a new snapshot at once if it has three that seem to be later ones.
	r.snapshot(10, 1)
	seen := offeredSnapshots{r.snaps, r.fsm}
	if _, _, err := seen.Open("1-10"); err != nil || r.asks() {
		t.Errorf("the snapshot is there (%v), and the node asks for another one: %v", err, r.asks())
	}
	if _, _, err := seen.Open("1-9"); err == nil || !r.asks() {
		t.Errorf("the snapshot is gone (%v), and the node asks for another one: %v", err, r.asks())
	}
	if err := r.gets(leaderWith(t, 20, 2), 20, 2); err != nil || r.asks() {
		t.Errorf("the node has a snapshot now (%v), and asks for another one: %v", err, r.asks())
	}
	// Now the log is empty. If the leader goes back to before the snapshot, it can have others that lost it.
	for index, stuck := range map[uint64]bool{1: true, 5: true, 19: true, 20: false, 21: false} {
		r.fsm.stuck.Store(0)
		_ = logs.GetLog(index, new(hraft.Log))
		if got := r.asks(); got != stuck {
			t.Errorf("Raft looks for entry %d, has only a snapshot up to 20, and asks for another one: %v", index, got)
		}
	}
}

// TestFollows: a snapshot is thrown away if the log does not go on from it, or the log is. So the answer must be
// certain, also if the log changes meanwhile.
func TestFollows(t *testing.T) {
	r := newReplica(t)
	r.start()
	r.writes(4, 6, 2, 0)
	r.writes(9, 10, 4, 0)
	if err := r.fsm.history.beginsAfter(place{3, 1}, r.log); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[place]bool{
		{5, 2}: true, {5, 1}: false, {5, 3}: false, // it is there
		{3, 1}: true, {3, 2}: false, // the log has noted what comes before it
		{2, 1}: true, {2, 2}: true, {2, 3}: false, // the terms never go down
		{7, 3}: true, {7, 4}: true, {7, 5}: false, // in a gap
		{8, 4}: true, {8, 5}: false,
		{11, 9}: true, // the log can go on from there
	} {
		if got, err := r.fsm.history.follows(p); err != nil || got != want {
			t.Errorf("the log goes on from %v: %v (%v), want %v", p, got, err, want)
		}
	}
	r.fsm.history.logs = &changingLogs{logStore: r.logs, then: map[int]func(){3: func() {
		if err := r.log.DeleteRange(logKeyPrefix, logKeyPrefixEnd, nil); err != nil {
			t.Fatal(err)
		}
	}}}
	if got, err := r.fsm.history.follows(place{8, 5}); err != nil || !got {
		t.Errorf("the entry after the gap is gone at this moment, and the log goes on from there: %v (%v)", got, err)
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
	if err := logs.GetLog(6, &entry); err != nil || placeOf(&entry) != (place{6, 1}) || forStore(&entry) || r.asks() {
		t.Errorf("Raft finds %v (%v), want the last entry of the snapshot; the node asks for another one: %v", placeOf(&entry), err, r.asks())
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

	r.fsm.stuck.Store(0)
	if err := logs.GetLog(3, &entry); !errors.Is(err, hraft.ErrLogNotFound) || !r.asks() {
		t.Errorf("Raft finds entry 3 (%v), after which the log has a gap; the node asks for a later snapshot: %v", err, r.asks())
	}
	// The last snapshot can have lost writes, but this node knows what its log goes on from.
	if err := r.fsm.history.beginsAfter(place{6, 1}, r.log); err != nil {
		t.Fatal(err)
	}
	r.fsm.history.latest.Store(&place{6, 9})
	if err := logs.GetLog(6, &entry); err != nil || placeOf(&entry) != (place{6, 1}) {
		t.Errorf("Raft finds %v (%v) before the log", placeOf(&entry), err)
	}
}

// TestShortLog: a crash took entries from the others that the last snapshot of this node has, and the log ends before
// that, with the entry that replaced them. Raft takes the end of the snapshot for the last entry of the node.
func TestShortLog(t *testing.T) {
	// The snapshot ends with entry 8 of term 2, and the log with entry 6 of term 3.
	short := func(t *testing.T) (r *replica) {
		t.Helper()
		r = newReplica(t)
		r.start()
		r.writes(1, 8, 2, 0)
		r.commit(5)
		r.snapshot(5, 2)
		r.commit(8)
		r.snapshot(8, 2)
		r.fsm.history.latest.Store(&place{8, 2})
		other := newReplica(t)
		other.start()
		other.writes(6, 6, 3, 100)
		if !r.sent(place{5, 2}, other.entries(6, 6)...) {
			t.Fatal("Raft refuses the entry that replaces the others")
		}
		if last, err := r.fsm.history.overlooked(); err != nil || last == nil || *last != (place{6, 3}) {
			t.Fatalf("Raft overlooks %v (%v)", last, err)
		}
		return r
	}
	t.Run("the node leads", func(t *testing.T) {
		for _, waits := range []bool{true, false} {
			r := short(t)
			if !waits { // the store has got the new entry before
				r.settle(8)
			}
			r.noop(9, 5) // to see that the log has only what raftLogs puts there
			if err := r.log.Delete(logKey(9), nil); err != nil {
				t.Fatal(err)
			}
			if err := r.raftLogs(false).StoreLogs([]*hraft.Log{{Index: 9, Term: 5, Type: hraft.LogNoop}}); err != nil {
				t.Fatal(err)
			}
			for _, entry := range r.entries(7, 9) {
				if entry.Term != 5 || entry.Type != hraft.LogNoop {
					t.Errorf("the log has the entry %v of type %v", placeOf(entry), entry.Type)
				}
			}
			r.wantSettled(false)
			r.writes(10, 11, 5, 100)
			r.commit(11)
			r.settle(11)
			r.batches = 0
			r.want(0, map[string]uint64{}, 1, 11)
			r.wantSettled(true)
			r.start()
			r.wantBase(5, 2)
			r.wantComplete(true)
		}
	})
	t.Run("another node leads, and has what the snapshot has", func(t *testing.T) {
		r, leader := short(t), newReplica(t)
		leader.start()
		leader.writes(1, 8, 2, 0)
		leader.writes(9, 12, 5, 200)
		leader.commit(12)
		if !r.sent(place{8, 2}, leader.entries(9, 12)...) {
			t.Fatal("Raft refuses what comes after its snapshot")
		}
		for _, index := range []uint64{6, 7, 8} { // the leader does not have this entry 6, and nobody sent the others
			if err := r.logs.GetLog(index, new(hraft.Log)); !errors.Is(err, hraft.ErrLogNotFound) {
				t.Errorf("the log has an entry %d (%v)", index, err)
			}
		}
		r.settle(12)
		r.commit(12)
		r.wantRowsOf(leader)
		r.wantSettled(true)
	})
}

// TestLead: the store knows that a node leads by an entry after the one that was the last then. It is the first of
// these that counts for a term, or the earliest if the group has used a term twice.
func TestLead(t *testing.T) {
	f := newFSM(nil, nil)
	for _, c := range []struct{ now, want place }{
		{place{5, 2}, place{5, 2}},
		{place{7, 2}, place{5, 2}},
		{place{4, 2}, place{4, 2}},
		{place{9, 3}, place{9, 3}},
		{place{12, 3}, place{9, 3}},
	} {
		if f.lead(c.now.index, c.now.term); f.led != c.want {
			t.Errorf("a leader in term %d whose log ends with entry %d: the lead begins after %v, want %v", c.now.term, c.now.index, f.led, c.want)
		}
	}
}

// TestAsks: what a node says that it needs. A leader without rows keeps its own if all others say that theirs
// are no better, so they must be certain of that.
func TestAsks(t *testing.T) {
	r := newReplica(t)
	wants := func(when string, term uint64, want need) {
		t.Helper()
		if got := r.fsm.asks(term); got != want {
			t.Errorf("%s: in term %d the node has the need %d, want %d", when, term, got, want)
		}
	}
	losesRows := func() {
		r.fsm.lost(r.passed)
		r.fsm.helpless.Store(r.fsm.cuts.Load())
	}
	r.start()
	r.writes(1, 10, 2, 0)
	r.commit(10)
	wants("all is well", 2, noNeed)

	r.fsm.misled.Store(true)
	wants("wrong members", 2, needMembers)
	wants("wrong members", 3, needMembers)
	losesRows()
	wants("wrong members and no rows", 2, needRows)
	r.fsm.misled.Store(false)
	wants("no rows", 2, needRows)
	wants("no rows, and the next leader has sent nothing yet", 3, needLog)
	r.writes(11, 11, 3, 0)
	wants("no rows, and the log is that of the next leader", 3, needRows)
	if err := r.logs.DeleteRange(5, 11); err != nil {
		t.Fatal(err)
	}
	r.writes(5, 12, 4, 100)
	wants("the log has got another end, and the store has not compared itself with that", 4, noNeed)

	losesRows()
	wants("no rows again", 4, needRows)
	r.fsm.history.logs = &changingLogs{logStore: r.logs, then: map[int]func(){1: func() {
		if err := r.logs.DeleteRange(12, 12); err != nil {
			t.Fatal(err)
		}
		r.writes(12, 13, 5, 200)
	}}}
	wants("the log gets another end at this moment", 5, noNeed)
	r.fsm.history.logs = r.logs
	r.settle(13)
	r.wantSettled(true)

	r.said.Reset()
	r.term = 5
	r.fsm.isStuck() // Raft did not find an entry. But it wanted to send it, for a lead that is over: then it looks for a snapshot
	if _, err := (offeredSnapshots{r.fsm.history.snaps, r.fsm}).List(); err != nil {
		t.Fatal(err)
	}
	wants("an entry was not there, but nobody needs it", 5, noNeed)
	r.wantSaid("")
	for range 2 {
		for _, term := range []uint64{5, 6} {
			r.term = term
			wants("another leader", term, noNeed)
			r.fsm.isStuck()
			r.fsm.isStuck()
			wants("the entries of the leader do not fit", term, needRows)
			wants("the entries of the next one can fit", term+1, noNeed)
		}
		r.fsm.isNotStuck()
		r.fsm.isNotStuck()
		wants("it goes on", 6, noNeed)
	}
	for said, want := range map[string]int{"cannot go on from what the leader sends": 2, "this node goes on": 2} {
		if got := strings.Count(r.said.String(), said); got != want {
			t.Errorf("the node has said %d times %q, want %d", got, said, want)
		}
	}
}

// TestVotes: a candidate must have all that this node has confirmed. Raft looks at that, but it can take another
// entry for the last one of this node.
func TestVotes(t *testing.T) {
	type votes = map[place]bool
	for _, c := range []struct {
		name string
		node func(*replica)
		last place // what the node must say if it is a candidate, unless Raft knows it
		votes
	}{
		{"Raft knows it", func(r *replica) {
			r.writes(1, 10, 2, 0)
			r.commit(8)
			r.snapshot(8, 2)
		}, place{}, votes{{1, 1}: true}}, // so Raft would refuse this one itself
		{"the log lost its end after a snapshot", func(r *replica) {
			r.writes(1, 10, 2, 0)
			r.commit(8)
			r.snapshot(8, 2)
			r.crash(6)
			r.start()
		}, place{}, votes{{1, 1}: true}},
		{"the last snapshot has lost writes", func(r *replica) {
			r.writes(1, 10, 2, 0)
			r.commit(8)
			r.snapshot(8, 2)
			r.crash(5)
			r.start()
			r.takes(leaderWith(t, 6, 3).entries(6, 6)...)
		}, place{6, 3}, votes{{8, 2}: false, {5, 3}: false, {6, 3}: true, {7, 3}: true, {1, 4}: true}},
		{"the log is gone", func(r *replica) {
			r.writes(1, 36, 4, 0)
			if err := r.gets(leaderWith(t, 30, 5), 30, 5); err != nil {
				t.Fatal(err)
			}
		}, place{30, 5}, votes{{36, 4}: false, {40, 4}: false, {15, 5}: false, {29, 5}: false, {30, 5}: true, {31, 5}: true, {1, 6}: true}},
		{"the log is gone, and it ended with the same entry as the snapshot", func(r *replica) {
			r.writes(1, 30, 4, 0)
			if err := r.gets(leaderWith(t, 30, 5), 30, 5); err != nil {
				t.Fatal(err)
			}
		}, place{30, 5}, votes{{40, 4}: false, {29, 5}: false, {30, 5}: true}},
		{"the log is gone, but it ended before the snapshot", func(r *replica) {
			r.writes(1, 29, 4, 0)
			if err := r.gets(leaderWith(t, 30, 5), 30, 5); err != nil {
				t.Fatal(err)
			}
		}, place{}, votes{{1, 1}: true}},
		{"a new log is there", func(r *replica) {
			r.writes(1, 36, 4, 0)
			if err := r.gets(leaderWith(t, 30, 5), 30, 5); err != nil {
				t.Fatal(err)
			}
			r.takes(leaderWith(t, 31, 5).entries(31, 31)...)
		}, place{}, votes{{1, 1}: true}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newReplica(t)
			r.start()
			c.node(r)
			seen := place{77, 7}
			says := seen
			if err := (&transport{overlooked: r.fsm.history.overlooked}).lastEntry(&says.index, &says.term); err != nil {
				t.Fatal(err)
			}
			if c.last != (place{}) {
				seen = c.last
			}
			if says != seen {
				t.Errorf("the node says that its last entry is %v, want %v", says, seen)
			}
			voter := &raftVotes{stableStore: r.fsm.history.stable, overlooked: r.fsm.history.overlooked}
			term := uint64(100)
			isIn := func(term uint64) {
				t.Helper()
				if err := voter.SetUint64([]byte("CurrentTerm"), term); err != nil {
					t.Error(err)
				}
			}
			asks := func(candidate place, term uint64) {
				voter.hears(&hraft.Observation{Data: hraft.RequestVoteRequest{Term: term, LastLogIndex: candidate.index, LastLogTerm: candidate.term}})
			}
			ownVote := func(when string) {
				t.Helper()
				term++ // Raft does not look at the last vote before
				isIn(term)
				if err := voter.SetUint64(keyLastVoteTerm, term); err != nil {
					t.Errorf("the node does not vote for itself %s: %v", when, err)
				}
			}
			for candidate, want := range c.votes {
				for range 2 { // it asks again after a while
					term++
					asks(candidate, term)
					isIn(term)
					before, err := voter.GetUint64(keyLastVoteTerm)
					if err != nil {
						t.Fatal(err)
					}
					var heartbeats sync.WaitGroup // of a leader that there is already
					heartbeats.Go(func() { isIn(term) })
					isIn(term)
					if err := voter.SetUint64(keyLastVoteTerm, term); (err == nil) != want {
						t.Errorf("the vote for a candidate with %v: %v, want %v", candidate, err, want)
					}
					heartbeats.Wait()
					if after, err := voter.stableStore.GetUint64(keyLastVoteTerm); err != nil || after != map[bool]uint64{true: term, false: before}[want] {
						t.Errorf("the last vote is now of term %d (%v), and was of %d", after, err, before)
					}
				}
			}
			ownVote("after that")
			asks(place{1, 1}, term+1)
			ownVote("in a term in which another one had asked, while there was a leader")
		})
	}
}

// TestNextLeaders: a leader that needs rows asks who has better ones. It can give the lead only to a
// follower that gets the entries which it lacks, as Raft sends them.
func TestNextLeaders(t *testing.T) {
	needs := needRows // of the leader
	servers := configurationOf("n5", "n6", "reader", "n1", "n2", "n3", "n4", "n7", "n8").Servers
	ask := func(what string, r *replica, said map[hraft.ServerID]heard, wantBetter, wantNeedy, wantSilent []hraft.ServerID) {
		t.Helper()
		better, needy, silent, err := r.fsm.history.nextLeaders(servers, "n1", 3, needs, func(id hraft.ServerID) heard { return said[id] })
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
		"n2":     {term: 3, lastLog: 20, needs: needRows},
		"n3":     {term: 2, lastLog: 20},
		"n4":     {term: 3, lastLog: 10}, // Raft would have to know the entry before 11
		"n5":     {term: 3, lastLog: 11},
		"n7":     {term: 3, lastLog: 15},
		"n8":     {term: 3, lastLog: 9, needs: needRows},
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
	ask("the same, but it needs rows", r, all(heard{term: 3, lastLog: 20, refused: 11, needs: needRows}), nil, nil, nil)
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

	said := map[hraft.ServerID]heard{
		"n2": {term: 3, lastLog: 20, needs: needMembers},
		"n3": {term: 3, lastLog: 20, needs: needRows},
		"n4": {term: 3, lastLog: 20, needs: needLog},
		"n5": {term: 3, lastLog: 20},
		"n6": {term: 3, lastLog: 20, needs: needMembers},
		"n7": {term: 3, lastLog: 20, needs: needRows},
		"n8": {term: 2, lastLog: 20, needs: needRows},
	}
	silent := []hraft.ServerID{"n4", "n8"}
	ask("the leader has no rows", r, said, []hraft.ServerID{"n5", "n2", "n6"}, []hraft.ServerID{"n3", "n7"}, silent)
	needs = needMembers
	ask("the leader has rows, but the wrong members", r, said, []hraft.ServerID{"n5"}, []hraft.ServerID{"n2", "n3", "n7", "n6"}, silent)
	r.crash(0)
	r.writes(15, 20, 1, 0)
	ask("nobody gets a log that begins later", r, all(heard{term: 3, lastLog: 9, needs: needLog}), nil, nil, nil)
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
		if err := r.fsm.trim(); (err == nil) != works {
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
	r.commit(9)
	r.snapshot(10, 1)
	r.wantComplete(false) // a new node would get the entries from the first one on
	r.writes(11, 12, 1, 0)
	trim("Raft still needs entry 10", false, 1)
	r.commit(10)
	trim("entries after it", true, 11)
	trim("once more", true, 11)
	r.fsm.history.latest.Store(&place{10, 1})
	r.wantComplete(true)

	r = newReplica(t)
	r.start()
	r.writes(1, 10, 1, 0)
	r.commit(10)
	r.snapshot(10, 1)
	if err := r.fsm.history.beginsAt(10); err != nil {
		t.Fatal(err)
	}
	trim("nothing after it", false, 1)
}

// TestLeaderCorrectsRaft: the last snapshot of the leader has lost writes, and Raft would tell the
// followers that the next entries come after it. Or it would tell them that more is certain than
// what it knows they have.
func TestLeaderCorrectsRaft(t *testing.T) {
	r := newReplica(t)
	r.start()
	h := r.fsm.history
	request := func(index, term uint64) *hraft.AppendEntriesRequest {
		return &hraft.AppendEntriesRequest{Term: 9, PrevLogEntry: index, PrevLogTerm: term, LeaderCommitIndex: index + 1, Entries: []*hraft.Log{{Index: index + 1, Term: 9}}}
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
	if got := h.corrects(req); got.PrevLogEntry != 10 || got.PrevLogTerm != 8 || got.Term != 9 || got.LeaderCommitIndex != 11 || len(got.Entries) != 1 {
		t.Errorf("a snapshot with lost writes: the follower gets %+v", got)
	}
	if req.PrevLogTerm != 3 {
		t.Error("the request of Raft has changed")
	}

	for _, c := range []struct{ prev, entries, certain, want uint64 }{
		{0, 0, 0, 0}, // a heartbeat
		{0, 2, 1, 1}, {0, 2, 2, 2}, {0, 2, 3, 2},
		{6, 0, 5, 5}, {6, 0, 6, 6}, {6, 0, 7, 6}, {6, 0, 100, 6},
		{6, 3, 6, 6}, {6, 3, 9, 9}, {6, 3, 10, 9},
	} {
		req := &hraft.AppendEntriesRequest{Term: 9, PrevLogEntry: c.prev, PrevLogTerm: 3, LeaderCommitIndex: c.certain, Entries: make([]*hraft.Log, c.entries)}
		got := h.corrects(req)
		if got.LeaderCommitIndex != c.want || got.PrevLogEntry != c.prev || got.PrevLogTerm != 3 || got.Term != 9 || uint64(len(got.Entries)) != c.entries {
			t.Errorf("%d entries after %d, certain up to %d: the follower gets %+v", c.entries, c.prev, c.certain, got)
		}
		if req.LeaderCommitIndex != c.certain || (got == req) != (c.want == c.certain) {
			t.Errorf("%d entries after %d, certain up to %d: the request of Raft becomes %+v", c.entries, c.prev, c.certain, req)
		}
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
		if err := snapshot.Persist(&endingSink{SnapshotSink: &testSink{r: r, end: place{index, term}}, end: place{index, term}, sync: r.fsm.history.sync}); err != nil {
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
	r.writes(34, 36, 5, 0)
	want() // a follower could not go on from there: the log has a gap
}

// TestFirstStartAfterAnUpgrade: the store has no mark. What it can have must be on the disk before
// the log changes: after another crash nobody could tell. If the log leads to all rows, the store
// begins again with an empty one, and does so at each start until it is.
func TestFirstStartAfterAnUpgrade(t *testing.T) {
	for _, c := range []struct {
		name  string
		known bool   // this version had the store before, and there was nothing else in it
		to    uint64 // up to where Raft passes on entries before the crash
	}{
		{"the log leads to all rows", true, 0},
		{"the log leads to all rows, and the store has some again", true, 3},
		{"the store had rows before the log", false, 0},
		{"the store had rows before the log, and gets some again", false, 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			for left, all := 0, 1; left < all; left++ { // how many of the last batches survive the crash
				store := openCrashing(t, nil)
				r := &replica{t: t, store: store.DB, log: openMemPebble(t), snaps: &testSnapshots{raw: map[string][]byte{}}}
				r.start()
				r.writes(1, 10, 1, 0)
				r.commit(6)
				if err := r.store.Delete(storage.AppliedKey, pebbledb.Sync); err != nil {
					t.Fatal(err)
				}
				if !c.known {
					if err := r.log.Delete(stableKey(logIDKey), nil); err != nil {
						t.Fatal(err)
					}
				}
				before := 7 // the batches up to now
				if r.start() {
					t.Fatal("the store does not know what it has")
				}
				if m, err := readMark(r.store); err != nil || m.mixed == c.known || !m.lacks || m.was != (place{10, 1}) {
					t.Fatalf("the mark %+v (%v) does not say that the store can have writes up to entry 10", m, err)
				}
				if rows := testContents(t, r.store); (len(rows) == 0) != c.known {
					t.Fatalf("the store has %v", rows)
				}
				r.commit(c.to)

				batches := store.close(t)
				if before++; !bytes.Contains(batches[before-1], storage.AppliedKey) {
					t.Fatal("the first thing that a start writes is not the mark")
				}
				all = len(batches) - before + 1
				store = openCrashing(t, batches[:before+left])
				r.store = store.DB
				r.crash(5)
				r.start()
				r.writes(6, 9, 2, 100)
				for i := uint64(5); i <= 9; i++ {
					r.settle(i)
					if !r.fsm.needsRows() {
						r.commit(i)
					}
					if got := testContents(t, r.store); !r.loading && got["only/6"] != 0 {
						t.Errorf("%d of %d batches: with entry %d a reader sees %v", left, all, i, got)
					}
				}
				if c.known {
					r.wantSettled(true)
					r.want(r.batches, nil, 1, 9)
				} else if !r.fsm.needsRows() {
					t.Errorf("%d of %d batches: the store does not ask for the rows that the log cannot give it", left, all)
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
			}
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
		r.kept(13, 2)
		r.settle(13)
		r.wantNeedsRows()
		return r
	}

	t.Run("the leader keeps its own", func(t *testing.T) {
		r := helpless(t, 5)
		if err := r.fsm.canKeepRows(3, 13); err == nil || errors.Is(err, errHalf) {
			t.Errorf("nothing of term 3 is certain yet: %v", err)
		}
		if err := r.fsm.canKeepRows(2, 13); err != nil {
			t.Error(err)
		}
		for _, wrong := range []place{{13, 3}, {12, 2}, {14, 2}} {
			if err := r.fsm.keepRows(wrong.term, wrong.index); err == nil || errors.Is(err, errHalf) || !r.loading {
				t.Errorf("the log has no such entry: %v (refuses reads: %v)", err, r.loading)
			}
		}
		if err := r.fsm.keepRows(2, 13); err != nil {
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
		if err := r.fsm.keepRows(2, 13); err != nil || r.fsm.needsRows() {
			t.Errorf("once more: %v (needs rows: %v)", err, r.fsm.needsRows())
		}
		r.settle(13)
		r.wantSettled(true)
		r.wantComplete(false) // the log does not have all that the store has
		r.commit(13)
		r.writes(14, 14, 2, 100)
		r.commit(14)
		r.snapshot(14, 2)
		r.wantComplete(true)
		want := testContents(t, r.store)
		r.start()
		r.wantBase(14, 2)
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
		r.kept(13, 2)
		r.settle(13)
		r.wantNeedsRows()
		if err := r.fsm.keepRows(2, 13); err != nil {
			t.Fatal(err)
		}
		r.wantComplete(false) // a new node would get the damaged one
	})
	t.Run("a hole between its rows and the log", func(t *testing.T) {
		r := helpless(t, 5)
		if err := r.log.DeleteRange(logKeyPrefix, logKey(12), nil); err != nil {
			t.Fatal(err)
		}
		for what, err := range map[string]error{"canKeepRows": r.fsm.canKeepRows(2, 13), "keepRows": r.fsm.keepRows(2, 13)} {
			if !errors.Is(err, errHalf) || !r.loading {
				t.Errorf("entry 11 is nowhere: %s: %v (refuses reads: %v)", what, err, r.loading)
			}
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
		r.settle(13)
		r.wantNeedsRows()
		for what, err := range map[string]error{"canKeepRows": r.fsm.canKeepRows(2, 13), "keepRows": r.fsm.keepRows(2, 13)} {
			if !errors.Is(err, errHalf) || !r.loading {
				t.Errorf("the store has the half of a snapshot: %s: %v (refuses reads: %v)", what, err, r.loading)
			}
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
