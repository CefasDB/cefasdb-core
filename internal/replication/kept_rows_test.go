package replication

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// If no voter has what leads to all rows, the leader keeps its own: see DB.keepRows. Some of them can come from writes
// that all logs have lost. So the logs do not lead to them, but may seem to.

// kept appends the entry with which the leader of a term keeps its rows.
func (r *replica) kept(index, term uint64) {
	r.t.Helper()
	if err := r.logs.StoreLog(&hraft.Log{Index: index, Term: term, Type: hraft.LogCommand, Extensions: keptRows(term)}); err != nil {
		r.t.Fatal(err)
	}
}

// refuses passes on the entries of the log up to one. The store must not take them, because it needs rows.
func (r *replica) refuses(to uint64) {
	r.t.Helper()
	r.certain = max(r.certain, to)
	for r.passed < to {
		r.passed++
		var entry hraft.Log
		if err := r.logs.GetLog(r.passed, &entry); err != nil {
			r.t.Fatalf("entry %d: %v", r.passed, err)
		}
		r.label = placeOf(&entry)
		if err, _ := r.fsm.Apply(&entry).(error); !errors.Is(err, errNeedsRows) {
			r.t.Errorf("entry %d: %v; the store has %v", r.passed, err, testContents(r.t, r.store))
		}
	}
}

// wantsToKeep makes r a leader that needs rows, and has written entry 8 to keep its own. The store has writes 6 and 7, for
// which the log now has others.
func (r *replica) wantsToKeep() *replica {
	r.t.Helper()
	r.start()
	if err := r.fsm.history.beginsAt(1); err != nil { // as if an earlier version had made the store
		r.t.Fatal(err)
	}
	r.writes(1, 7, 1, 0)
	r.commit(7)
	r.crash(5)
	r.start()
	r.writes(6, 7, 2, 100)
	r.settle(7)
	r.wantNeedsRows()
	r.kept(8, 2)
	r.refuses(8)
	return r
}

func (r *replica) keeps() {
	r.t.Helper()
	if err := r.fsm.keepRows(2, 8); err != nil {
		r.t.Fatal(err)
	}
	if got := testContents(r.t, r.store); got["only/6"] != 6 || got["only/107"] != 107 || r.loading {
		r.t.Fatalf("the leader has not kept its rows, and refuses reads: %v; it has %v", r.loading, got)
	}
}

// keeper returns a leader that has kept its rows with entry 8, and has two more entries.
func keeper(t *testing.T) *replica {
	t.Helper()
	r := newReplica(t).wantsToKeep()
	r.keeps()
	r.settle(8)
	r.wantSettled(true)
	r.writes(9, 10, 2, 100)
	r.commit(10)
	return r
}

// follower returns a node with the same log, and the rows of the entries up to 7 at most. All of them are certain.
func (r *replica) follower(to uint64) *replica {
	r.t.Helper()
	f := newReplica(r.t)
	f.start()
	for i := uint64(1); i <= 10; i++ {
		f.copyEntry(r, i)
	}
	f.commit(to)
	f.wantSettled(true)
	return f
}

// getsRowsOf sends the follower the rows of the leader. After that it is as good as any other node.
func (f *replica) getsRowsOf(leader *replica) {
	f.t.Helper()
	if err := f.gets(leader, 10, 2); err != nil {
		f.t.Fatal(err)
	}
	leader.writes(11, 11, 2, 100)
	leader.commit(11)
	f.copyEntry(leader, 11)
	for _, when := range []string{"now", "after a start"} {
		f.commit(11)
		f.settle(11)
		f.wantRowsOf(leader)
		f.wantSettled(true)
		if err := f.fsm.trim(); err != nil {
			f.t.Error(err)
		}
		f.wantComplete(true)
		if f.t.Failed() {
			f.t.Fatal(when)
		}
		f.start()
	}
}

func TestRowsThatALeaderKept(t *testing.T) {
	t.Run("a follower whose log seems to lead to all rows", func(t *testing.T) {
		leader := keeper(t)
		f := leader.follower(7)
		<-f.fsm.doubt
		f.refuses(10)
		select {
		case <-f.fsm.doubt: // if this node leads, it must do something: see DB.settleLoop
		default:
			t.Error("nobody looks after the store")
		}
		f.wantNeedsRows()
		if least := f.fsm.history.least.Load(); least != 8 {
			t.Errorf("the log leads to all rows from entry %d on, want 8", least)
		}
		f.getsRowsOf(leader)
	})
	t.Run("the store gets there without Raft", func(t *testing.T) {
		leader := keeper(t)
		f := leader.follower(5)
		f.fsm.lost(5)
		f.settle(10)
		f.wantNeedsRows()
		f.getsRowsOf(leader)
	})
	for _, c := range []string{"only the store", "also that the log does not lead to them"} {
		t.Run("a crash takes that a follower needs rows: "+c, func(t *testing.T) {
			leader := keeper(t)
			f := leader.follower(5)
			before := copyOf(t, f.store)
			f.commit(7)
			f.refuses(9)
			f.wantNeedsRows()
			f.store = before
			if c != "only the store" {
				if err := f.fsm.history.beginsAt(0); err != nil {
					t.Fatal(err)
				}
			}
			f.start()
			f.commit(7)
			f.refuses(10)
			f.wantNeedsRows()
			f.getsRowsOf(leader)
		})
	}
	t.Run("a follower begins again with a snapshot from before", func(t *testing.T) {
		leader := keeper(t)
		f := leader.follower(5)
		f.snapshot(5, 1)
		f.store = openMemPebble(t)
		f.start()
		f.wantBase(5, 1)
		f.commit(7)
		f.refuses(10)
		f.wantNeedsRows()
		f.getsRowsOf(leader)
	})
	t.Run("a crash comes before the store has the snapshot of the leader", func(t *testing.T) {
		leader := newReplica(t).wantsToKeep()
		leader.keeps()
		meta := leader.snapshot(8, 2) // it ends with the very entry
		f := newReplica(t)
		f.start()
		for i := uint64(1); i <= 8; i++ {
			f.copyEntry(leader, i)
		}
		f.commit(7)
		f.snaps.add(meta, leader.snaps.raw[meta.ID])
		if f.start() {
			t.Error("the store goes on without the rows of the leader")
		}
		f.wantRowsOf(leader)
		f.settle(8)
		f.wantDoubt(false)
	})
	t.Run("a later snapshot is there", func(t *testing.T) {
		leader := keeper(t)
		meta := leader.snapshot(10, 2)
		leader.writes(11, 12, 2, 100)
		leader.commit(12)
		f := leader.follower(5)
		for i := uint64(11); i <= 12; i++ {
			f.copyEntry(leader, i)
		}
		f.snaps.add(meta, leader.snaps.raw[meta.ID])
		f.fsm.lost(5)
		f.settle(12)
		f.wantRowsOf(leader)
		f.wantSettled(true)
	})
	t.Run("another leader has written it", func(t *testing.T) {
		f := newReplica(t)
		f.start()
		f.writes(1, 3, 1, 0)
		if err := f.logs.StoreLog(&hraft.Log{Index: 4, Term: 3, Type: hraft.LogCommand, Extensions: keptRows(2)}); err != nil {
			t.Fatal(err)
		}
		f.writes(5, 6, 3, 0)
		f.commit(6)
		f.want(5, nil, 1, 6)
		f.wantDoubt(false)
	})
	t.Run("two leaders, one after the other", func(t *testing.T) {
		first := keeper(t)
		f := first.follower(5)
		meta := first.snapshot(10, 2)
		f.snaps.add(meta, first.snaps.raw[meta.ID])
		f.kept(11, 3)
		f.start()
		f.commit(10)
		f.wantRowsOf(first)
		f.refuses(11)
		f.wantNeedsRows()
		if least := f.fsm.history.least.Load(); least != 11 {
			t.Errorf("the log leads to all rows from entry %d on, want 11", least)
		}
	})
	t.Run("the store lacks even later ones", func(t *testing.T) {
		f := keeper(t).follower(7)
		if err := f.fsm.history.beginsAt(9); err != nil {
			t.Fatal(err)
		}
		f.refuses(10)
		if least := f.fsm.history.least.Load(); least != 9 {
			t.Errorf("the log leads to all rows from entry %d on, want 9", least)
		}
	})
	t.Run("the next leader has done the same before this one is ready", func(t *testing.T) {
		f := newReplica(t)
		f.start()
		f.writes(1, 7, 1, 0)
		for term := uint64(2); term <= 4; term++ { // the first of them is gone for good
			f.kept(6+term, term)
		}
		f.commit(7)
		f.wantSettled(true)
		f.refuses(10)
		f.wantNeedsRows()
		if err := f.fsm.keepRows(3, 9); err != nil {
			t.Fatal(err)
		}
		f.settle(10)
		f.wantNeedsRows()
	})
	t.Run("the first start after an earlier version", func(t *testing.T) {
		f := newReplica(t)
		f.start()
		f.writes(1, 7, 1, 0)
		f.kept(8, 1)
		f.commit(7)
		if err := errors.Join(f.store.Delete(storage.AppliedKey, nil), f.log.Delete(stableKey(logIDKey), nil)); err != nil {
			t.Fatal(err)
		}
		f.start()
		f.commit(7)
		if !f.loading {
			t.Error("a reader sees rows that are not those of the leader")
		}
		f.refuses(8)
		f.wantNeedsRows()
	})
}

// TestKeptRowsAreOnTheDisk: nobody else has the rows that a leader has kept, and what comes next is made for them. So no
// crash may take them away.
func TestKeptRowsAreOnTheDisk(t *testing.T) {
	disk := vfs.NewStrictMem()
	open := func() *pebbledb.DB {
		t.Helper()
		db, err := pebbledb.Open("store", &pebbledb.Options{FS: disk})
		if err := errors.Join(err, syncStoreDir(disk, "")); err != nil {
			t.Fatal(err)
		}
		return db
	}
	r := newReplica(t)
	r.store = open()
	r.wantsToKeep()
	r.keeps()
	want := testContents(t, r.store)
	disk.SetIgnoreSyncs(true)
	if err := r.store.Close(); err != nil {
		t.Fatal(err)
	}
	disk.ResetToSyncedState()
	disk.SetIgnoreSyncs(false)
	r.store = open()
	defer func() { _ = r.store.Close() }()
	r.start()
	r.settle(8)
	r.wantSettled(true)
	if got := testContents(t, r.store); !maps.Equal(got, want) || r.loading {
		t.Errorf("the store has %v, and refuses reads: %v; want %v", got, r.loading, want)
	}
}

// TestCrashWhileALeaderKeepsItsRows: the leader crashes before it is ready, and all logs lose the entry that says so. The
// store has some of the entries then, and also rows from writes that the log has lost. Nothing may take that for what
// the log says.
func TestCrashWhileALeaderKeepsItsRows(t *testing.T) {
	store := openCrashing(t, nil)
	r := newReplica(t)
	r.store = store.DB
	r.wantsToKeep()
	batches := store.close(t)
	before := len(batches)
	store = openCrashing(t, batches)
	r.store = store.DB
	r.start()
	r.settle(8)
	r.wantNeedsRows()
	r.keeps()
	batches = store.close(t)
	ready := len(batches) - 1 // the last one says only that the store does not lack rows any more
	for left := before; left <= len(batches); left++ {
		for _, lost := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d of %d batches, the logs lose the entry: %v", left-before, len(batches)-before, lost), func(t *testing.T) {
				store := openCrashing(t, batches[:left])
				defer func() { _ = store.Close() }()
				x := &replica{t: t, store: store.DB, log: copyOf(t, r.log), snaps: r.snaps}
				if lost {
					x.crash(7)
				}
				x.start()
				if lost {
					x.writes(8, 9, 3, 200)
				} else {
					x.noop(9, 3)
				}
				x.settle(9)
				if left >= ready && !lost {
					x.wantSettled(true)
					if got := testContents(t, x.store); got["only/6"] != 6 || x.loading {
						t.Errorf("the store has %v, and refuses reads: %v", got, x.loading)
					}
				} else if !x.fsm.needsRows() || !x.loading {
					t.Errorf("the store refuses reads: %v, and asks for rows: %v; it has %v", x.loading, x.fsm.needsRows(), testContents(t, x.store))
				}
			})
		}
	}
}

// TestNextLeaderWhileOneKeepsItsRows: the group goes on without the leader while that keeps its rows. Its log loses the entry
// that says so. The store must not show a mixture of its rows with those of the next leader.
func TestNextLeaderWhileOneKeepsItsRows(t *testing.T) {
	for at, changed := 1, true; changed; at++ {
		changed = false
		t.Run(fmt.Sprint(at), func(t *testing.T) {
			r := newReplica(t).wantsToKeep()
			before := testContents(t, r.store)
			r.fsm.history.logs = &changingLogs{logStore: r.logs, then: map[int]func(){at: func() {
				changed = true
				if err := r.logs.DeleteRange(8, 8); err != nil {
					t.Fatal(err)
				}
				r.writes(8, 9, 3, 200)
			}}}
			err := r.fsm.keepRows(2, 8)
			if !changed {
				if err != nil {
					t.Error(err)
				}
				return
			}
			if got := testContents(t, r.store); !r.loading && (got["only/107"] != 107 || got["only/208"] != 0) {
				t.Errorf("a reader sees %v; the store had %v", got, before)
			}
			r.settle(9)
			r.settle(9)
			if !r.fsm.needsRows() || !r.loading {
				t.Errorf("the store refuses reads: %v, and asks for rows: %v; it has %v", r.loading, r.fsm.needsRows(), testContents(t, r.store))
			}
		})
	}
}

// TestLeaderKeepsNothingAlone: the others answer heartbeats, but take no entries. So nobody knows whether the group will have
// the one with which the leader keeps its rows, and until then it must not answer with them.
func TestLeaderKeepsNothingAlone(t *testing.T) {
	t.Parallel()
	addrs, g := freeAddrs(t, 3), &group{t: t}
	for id := range addrs {
		s := &testServer{t: t, id: id, dir: t.TempDir(), addrs: addrs, applyTimeout: 200 * time.Millisecond}
		s.start(nil)
		defer func() { s.stop() }()
		g.all = append(g.all, s)
	}
	g.write(10, g.all...)
	leader := g.leader(g.all...)
	others := slices.DeleteFunc(slices.Clone(g.all), func(s *testServer) bool { return s == leader })
	for _, s := range others { // the leader sends them none before it has lost its own: see TestLeaderWithAPartOfTheRows
		if !leader.raft.sent.begin(rowsRequest{from: hraft.ServerID(s.id), sent: time.Now()}) {
			t.Fatal("somebody has asked for rows already")
		}
		s.raft.LosesRowsForTest()
	}
	g.hearsThatTheyNeedRows(leader, others)
	gate := make(chan struct{})
	open := sync.OnceFunc(func() { close(gate) })
	defer open()
	for _, s := range others {
		hangs := make(chan struct{})
		go func() {
			_ = s.raft.fsm.history.logs.locked(func() error {
				close(hangs)
				<-gate
				return nil
			})
		}()
		<-hangs
	}
	leader.raft.LosesRowsForTest()
	for _, s := range others {
		leader.raft.sent.end(hraft.ServerID(s.id), errNoNeed)
	}
	for until := time.Now().Add(2 * time.Second); time.Now().Before(until); time.Sleep(5 * time.Millisecond) {
		if got := leader.lastWrite(); got != 0 {
			t.Fatalf("%s answers with write %d: %s", leader.id, got, leader.state())
		}
	}
	open()
	g.same("nobody writes")
	g.write(5, g.all...)
	g.same("in the end")
}

// hearsThatTheyNeedRows waits until the leader knows that. Otherwise it would give the lead to one of them.
func (g *group) hearsThatTheyNeedRows(leader *testServer, others []*testServer) {
	g.t.Helper()
	if err := waitUntil(func() error {
		for _, s := range others {
			if said := leader.raft.trans.lastHeard(hraft.ServerID(s.id)); said.term != leader.raft.Term() || said.needs != needRows {
				return fmt.Errorf("%s has said %+v in term %d", s.id, said, leader.raft.Term())
			}
		}
		return nil
	}); err != nil {
		g.t.Fatal(err)
	}
}

// TestCrashBeforeTheRowsOfTheLeader: no voter has what leads to all rows, so the leader keeps its own, with one that no log
// knows. Another voter crashes before it gets them, and forgets that it needs them. Its log seems to lead to all rows. So it
// could go on with others than the leader has, for good, or even take the lead with them if the leader fails next.
func TestCrashBeforeTheRowsOfTheLeader(t *testing.T) {
	for _, c := range []struct{ log, fails bool }{{false, false}, {true, false}, {false, true}, {true, true}} {
		t.Run(fmt.Sprintf("the crash takes the end of the log: %v, the leader fails: %v", c.log, c.fails), func(t *testing.T) {
			t.Parallel()
			g := startGroup(t, 0, false)
			g.write(10, g.all...)
			leader := g.leader(g.all...)
			others := slices.DeleteFunc(slices.Clone(g.all), func(s *testServer) bool { return s == leader })
			late, dir := others[0], t.TempDir()
			late.copyFiles(filesOfStore, dir)
			if c.log {
				late.copyFiles(filesOfLog, dir)
			}
			b := leader.store.Raw().NewBatch()
			value := binary.BigEndian.AppendUint64(nil, 1)
			if err := errors.Join(b.Set([]byte(testRows+"row/lost"), value, nil), b.Set(testIndexKey(1, "row/lost"), value, nil), b.Commit(pebbledb.NoSync), b.Close()); err != nil {
				t.Fatal(err)
			}
			for _, s := range others {
				if !leader.raft.sent.begin(rowsRequest{from: hraft.ServerID(s.id), sent: time.Now()}) { // they get none for now
					t.Fatal("somebody has asked for rows already")
				}
				s.raft.LosesRowsForTest()
			}
			g.hearsThatTheyNeedRows(leader, others)
			leader.raft.LosesRowsForTest()
			if err := waitUntil(func() error {
				if leader.lastWrite() != g.n {
					return fmt.Errorf("%s does not keep its rows: %s", leader.id, leader.state())
				}
				if last := leader.raft.raft.LastIndex(); late.raft.raft.AppliedIndex() < last {
					return fmt.Errorf("%s does not have entry %d yet", late.id, last)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if !c.log {
				late.copyFiles(filesOfLog, dir)
			}
			late.crash(dir)
			late.start(nil)
			if c.fails {
				leader.stop()
				g.leader(others...)
				time.Sleep(time.Second) // it could send its own rows to the other one
				leader.start(nil)
			} else {
				if err := waitUntil(func() error {
					if last := leader.raft.raft.LastIndex(); late.raft.raft.AppliedIndex() < last {
						return fmt.Errorf("%s does not have entry %d yet", late.id, last)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				for _, s := range others {
					leader.raft.sent.end(hraft.ServerID(s.id), nil)
				}
			}
			g.same("after the crash")
			if got := late.contents(); got["row/lost"] != 1 {
				t.Errorf("%s does not have the rows of %s: %v", late.id, leader.id, got)
			}
			g.write(5, g.all...)
			for _, s := range g.all {
				g.transfer(s)
				g.write(1, g.all...)
			}
			g.same("in the end")
		})
	}
}
