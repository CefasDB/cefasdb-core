package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// A replica has the store, the log and the snapshots of a node. The test does what Raft
// does with them.
type replica struct {
	t     *testing.T
	store *pebbledb.DB
	log   *pebbledb.DB
	snaps *testSnapshots
	fsm   *fsm
	logs  *logStore
	said  bytes.Buffer

	passed  uint64 // the last entry that Raft has passed on
	batches int    // how many the store got
	seen    int    // how many of them a reader could see come
	loading bool
	onBatch func() // runs before the store gets one
}

func (r *replica) StoreReplacing() { r.loading = true }

func (r *replica) StoreReplaced() error {
	r.loading = false
	return nil
}

func (r *replica) ApplyCommittedBatch(repr, applied []byte) error {
	r.batches++
	if !r.loading {
		r.seen++
	}
	if r.onBatch != nil {
		r.onBatch()
	}
	b := r.store.NewBatch()
	defer b.Close()
	if err := b.SetRepr(bytes.Clone(repr)); err != nil {
		return err
	}
	if err := b.Set(storage.AppliedKey, applied, nil); err != nil {
		return err
	}
	return b.Commit(pebbledb.NoSync)
}

// testSnapshots keeps all snapshots, the newest first.
type testSnapshots struct {
	hraft.SnapshotStore
	metas []*hraft.SnapshotMeta
	raw   map[string][]byte
}

func (s *testSnapshots) List() ([]*hraft.SnapshotMeta, error) { return s.metas, nil }

func (s *testSnapshots) Open(id string) (*hraft.SnapshotMeta, io.ReadCloser, error) {
	for _, meta := range s.metas {
		if meta.ID == id {
			return meta, io.NopCloser(bytes.NewReader(s.raw[id])), nil
		}
	}
	return nil, nil, fmt.Errorf("no snapshot %s", id)
}

func newReplica(t *testing.T) *replica {
	t.Helper()
	return &replica{t: t, store: openMemPebble(t), log: openMemPebble(t), snaps: &testSnapshots{raw: map[string][]byte{}}}
}

// start does what Open and NewRaft do. It returns whether the store goes on.
func (r *replica) start() bool {
	r.t.Helper()
	logs, stable := newRaftStores(r.log, false)
	r.logs, r.fsm = logs, newFSM(r.store, r)
	r.said.Reset()
	r.fsm.out = &r.said
	var err error
	if r.fsm.history, err = openHistory(logs, stable, snapshotStore{r.snaps}, r.store); err != nil {
		r.t.Fatal(err)
	}
	logs.cut = func() { r.fsm.cuts.Add(1) }
	goesOn, err := r.fsm.resume("n1")
	if err != nil {
		r.t.Fatal(err)
	}
	r.passed = 0
	if newest, _ := r.fsm.history.newest(); newest.ID != "" {
		if r.passed = newest.Index; !goesOn {
			_, source, err := r.fsm.history.snaps.Open(newest.ID)
			if err == nil {
				err = r.fsm.Restore(source)
			}
			if err != nil {
				r.t.Fatal(err)
			}
		}
	}
	return goesOn
}

// command is an entry that gives a row the value n, and another key too.
func (r *replica) command(index, term, n uint64) *hraft.Log {
	r.t.Helper()
	b := r.store.NewBatch()
	defer b.Close()
	value := binary.BigEndian.AppendUint64(nil, n)
	for _, key := range []string{fmt.Sprintf("row/%d", index%4), fmt.Sprintf("only/%d", n)} {
		if err := b.Set([]byte(testRows+key), value, nil); err != nil {
			r.t.Fatal(err)
		}
	}
	return &hraft.Log{Index: index, Term: term, Type: hraft.LogCommand, Data: bytes.Clone(b.Repr())}
}

// writes appends commands for some entries. Their values are indexes plus more.
func (r *replica) writes(from, to, term, more uint64) {
	r.t.Helper()
	for i := from; i <= to; i++ {
		if err := r.logs.StoreLog(r.command(i, term, i+more)); err != nil {
			r.t.Fatal(err)
		}
	}
}

// commit passes on the entries of the log up to one.
func (r *replica) commit(to uint64) {
	r.t.Helper()
	for r.passed < to {
		r.passed++
		var entry hraft.Log
		if err := r.logs.GetLog(r.passed, &entry); err != nil {
			r.t.Fatalf("entry %d: %v", r.passed, err)
		}
		if entry.Type == hraft.LogCommand {
			if err, _ := r.fsm.Apply(&entry).(error); err != nil {
				r.t.Fatalf("entry %d: %v", r.passed, err)
			}
		}
	}
}

// crash takes the entries after one from the log, while the server is down.
func (r *replica) crash(last uint64) {
	r.t.Helper()
	if err := r.log.DeleteRange(logKey(last+1), logKeyPrefixEnd, nil); err != nil {
		r.t.Fatal(err)
	}
}

// snapshot keeps the store as a snapshot that ends with an entry. It returns all snapshots.
func (r *replica) snapshot(index, term uint64) *testSnapshots {
	r.t.Helper()
	snap := r.store.NewSnapshot()
	defer snap.Close()
	var raw bytes.Buffer
	if err := writeSnapshot(&raw, snap); err != nil {
		r.t.Fatal(err)
	}
	if bytes.Contains(raw.Bytes(), storage.AppliedKey) {
		r.t.Error("the snapshot has the mark of this store")
	}
	meta := &hraft.SnapshotMeta{Version: hraft.SnapshotVersionMax, ID: fmt.Sprint(index), Index: index, Term: term}
	r.snaps.metas = append([]*hraft.SnapshotMeta{meta}, r.snaps.metas...)
	r.snaps.raw[meta.ID] = raw.Bytes()
	return r.snaps
}

// want fails if the store is not what these entries of the log make, after some rows that
// were there before, and if the store got another number of batches since the last time.
func (r *replica) want(batches int, before map[string]uint64, from, to uint64) {
	r.t.Helper()
	want := maps.Clone(before)
	if want == nil {
		want = map[string]uint64{}
	}
	other := newReplica(r.t)
	other.logs, _ = newRaftStores(r.log, false)
	other.fsm = newFSM(other.store, other)
	for other.passed = from - 1; other.passed < to; {
		other.commit(other.passed + 1)
	}
	maps.Copy(want, testContents(r.t, other.store))
	if got := testContents(r.t, r.store); !maps.Equal(got, want) {
		r.t.Errorf("the store has %v, want %v", got, want)
	}
	if r.batches != batches {
		r.t.Errorf("the store got %d batches, want %d", r.batches, batches)
	}
	if r.loading {
		r.t.Error("the store refuses reads")
	}
	r.batches = 0
}

// settle is what a DB does when the store is in doubt and no command comes.
func (r *replica) settle(raftHas uint64) {
	r.t.Helper()
	if err := r.fsm.settleNow(raftHas); err != nil {
		r.t.Fatal(err)
	}
}

func (r *replica) noop(index, term uint64) {
	r.t.Helper()
	if err := r.logs.StoreLog(&hraft.Log{Index: index, Term: term, Type: hraft.LogNoop}); err != nil {
		r.t.Fatal(err)
	}
}

func (r *replica) wantSettled(want bool) {
	r.t.Helper()
	if got := !r.fsm.inDoubt(); got != want {
		r.t.Errorf("settled: %v, want %v", got, want)
	}
}

// wantDoubt is also for whether Raft can have a snapshot: not before it has passed on what
// the store has.
func (r *replica) wantDoubt(want bool) {
	r.t.Helper()
	r.wantSettled(!want)
	_, err := r.fsm.Snapshot()
	if refused := err != nil; refused != want {
		r.t.Errorf("snapshot: %v", err)
	}
}

func (r *replica) wantSaid(want string) {
	r.t.Helper()
	if got := r.said.String(); want == "" && got != "" || !strings.Contains(got, want) {
		r.t.Errorf("it said %q, want %q", got, want)
	}
}

func configurationOf(voters ...hraft.ServerID) hraft.Configuration {
	servers := []hraft.Server{{Suffrage: hraft.Nonvoter, ID: "reader", Address: "reader"}}
	for _, id := range voters {
		servers = append(servers, hraft.Server{Suffrage: hraft.Voter, ID: id, Address: hraft.ServerAddress(id)})
	}
	return hraft.Configuration{Servers: servers}
}

// TestStoreFollowsItsLog has the starts and the crashes that TestKilledVoters seldom or
// never meets.
func TestStoreFollowsItsLog(t *testing.T) {
	// The store has ten writes of term 1.
	tenWrites := func(t *testing.T) *replica {
		r := newReplica(t)
		if r.start() {
			t.Error("an empty store has nothing to go on with")
		}
		r.writes(1, 10, 1, 0)
		r.commit(10)
		r.want(10, nil, 1, 10)
		r.wantDoubt(false)
		return r
	}
	lostEnd := func(t *testing.T) *replica {
		r := tenWrites(t)
		r.crash(6)
		if !r.start() {
			t.Error("the store does not go on")
		}
		return r
	}

	t.Run("a new node", func(t *testing.T) {
		r := newReplica(t)
		r.logs, _ = newRaftStores(r.log, false)
		if err := r.logs.StoreLog(&hraft.Log{Index: 1, Term: 1, Type: hraft.LogConfiguration, Data: hraft.EncodeConfiguration(configurationOf("n1", "n2"))}); err != nil {
			t.Fatal(err)
		}
		r.noop(2, 2)
		r.start()
		r.want(0, nil, 1, 0) // no write is missing, so there is nothing to wait for
		r.wantSaid("")
	})
	t.Run("a start goes on", func(t *testing.T) {
		r := tenWrites(t)
		if !r.start() {
			t.Error("the store does not go on")
		}
		if r.fsm.inDoubt() {
			t.Error("the log has the last entry that the store has")
		}
		for _, passed := range []uint64{0, 4} {
			r.commit(passed)
			if _, err := r.fsm.Snapshot(); err == nil {
				t.Errorf("a snapshot of ten writes for entry %d", passed)
			}
		}
		r.commit(10)
		r.want(0, nil, 1, 10)
		r.writes(11, 12, 2, 0)
		r.commit(12)
		r.want(2, nil, 1, 12)
		r.wantDoubt(false)
		r.wantSaid("")
	})
	t.Run("a snapshot ends with a barrier", func(t *testing.T) {
		r := tenWrites(t)
		if err := r.logs.StoreLog(&hraft.Log{Index: 11, Term: 1, Type: hraft.LogBarrier}); err != nil {
			t.Fatal(err)
		}
		r.snapshot(11, 1)
		if !r.start() {
			t.Error("the store has all that the snapshot has")
		}
		r.writes(12, 12, 1, 0)
		r.commit(12)
		r.want(1, nil, 1, 12)
	})
	t.Run("the store is older than the snapshot", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(5)
		r.snaps = tenWrites(t).snapshot(8, 1) // of all ten, which shows where the store comes from
		r.batches = 0
		if r.start() {
			t.Error("the store lacks writes")
		}
		r.want(0, nil, 1, 10)
		if err := r.store.Set([]byte(testRows+"mine"), make([]byte, 8), nil); err != nil {
			t.Fatal(err)
		}
		if !r.start() {
			t.Error("the store has the snapshot now")
		}
		r.commit(10)
		r.want(2, map[string]uint64{"mine": 0}, 1, 10)
	})
	for _, c := range []string{"an earlier version leaves no mark", "an earlier version leaves no mark, and there is a snapshot", "somebody deletes the store"} {
		t.Run(c, func(t *testing.T) {
			r := tenWrites(t)
			r.noop(11, 2)
			passed := uint64(0)
			switch {
			case strings.HasSuffix(c, "store"):
				r.store = openMemPebble(t)
			case strings.HasSuffix(c, "snapshot"):
				r.snapshot(4, 1)
				passed = 4
				fallthrough
			default:
				if err := r.store.Delete(storage.AppliedKey, nil); err != nil {
					t.Fatal(err)
				}
			}
			if r.start() {
				t.Error("the store does not know what it has")
			}
			for ; passed < 10; passed++ {
				if !r.loading {
					t.Errorf("a reader sees the store after entry %d", passed)
				}
				if passed == 6 {
					r.start() // it knows more by now
				}
				r.commit(passed + 1)
			}
			r.want(r.batches, nil, 1, 10)
			r.settle(11)
			r.wantDoubt(false)
		})
	}
	t.Run("another log", func(t *testing.T) {
		r := tenWrites(t)
		before := testContents(t, r.store)
		r.log = openMemPebble(t)
		if r.start() {
			t.Error("the store goes on with a log that it does not know")
		}
		r.writes(1, 3, 1, 100)
		r.commit(3)
		r.want(3, before, 1, 3)
		r.wantDoubt(false)
	})
	t.Run("a store with rows from before its log", func(t *testing.T) {
		r := newReplica(t)
		if err := r.store.Set([]byte(testRows+"before"), binary.BigEndian.AppendUint64(nil, 7), nil); err != nil {
			t.Fatal(err)
		}
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(10)
		r.crash(6)
		before := testContents(t, r.store)
		r.start()
		r.writes(7, 8, 2, 100)
		r.batches = 0
		r.commit(8)
		r.want(2, before, 7, 8) // no snapshot has the row, so the store must stay
		r.wantSaid("can differ")
		r.wantDoubt(false)

		had := testContents(t, r.store)
		r.crash(7)
		r.start()
		r.noop(8, 3)
		r.settle(8)
		r.want(0, had, 1, 0) // the same without a command
		r.wantSaid("can differ")
		r.writes(9, 9, 3, 100)
		r.commit(9)
		r.want(1, had, 9, 9)
		r.wantDoubt(false)
	})
	t.Run("a store that gets such rows from a snapshot", func(t *testing.T) {
		from := newReplica(t)
		if err := from.store.Set([]byte(testRows+"before"), binary.BigEndian.AppendUint64(nil, 7), nil); err != nil {
			t.Fatal(err)
		}
		from.start()
		from.writes(1, 4, 1, 0)
		from.commit(4)
		from.snapshot(4, 1)
		r := newReplica(t) // somebody has deleted its store
		r.logs, _ = newRaftStores(r.log, false)
		r.writes(1, 10, 1, 0)
		r.snaps = from.snaps
		r.start()
		r.commit(9)
		r.snapshot(9, 1) // has writes that the log will lose
		r.snaps.metas = r.snaps.metas[:1]
		r.commit(10)
		r.crash(6)
		r.start()
		r.writes(7, 10, 2, 100)
		before := testContents(t, r.store)
		r.batches = 0
		r.commit(10)
		r.want(1, before, 10, 10)
		r.wantSaid("can differ")
	})
	t.Run("the lost end comes again", func(t *testing.T) {
		r := lostEnd(t)
		had := testContents(t, r.store)
		r.writes(7, 8, 1, 0)
		r.commit(8)
		r.want(0, had, 1, 0) // nothing yet
		r.wantDoubt(true)
		r.writes(9, 11, 1, 0)
		r.commit(11)
		r.want(1, nil, 1, 11)
		r.wantDoubt(false)
		r.wantSaid("")
	})
	t.Run("another end", func(t *testing.T) {
		r := lostEnd(t)
		r.writes(7, 8, 2, 100)
		r.seen = 0
		r.commit(8)
		r.want(8, nil, 1, 8)
		r.wantDoubt(false)
		r.wantSaid("begins again")
		if r.seen != 1 { // the last one: without that before it, the ten writes may not be lost
			t.Errorf("a reader sees the store go through %d batches, want 1", r.seen)
		}
	})
	t.Run("another end, and no command", func(t *testing.T) {
		r := lostEnd(t)
		had := testContents(t, r.store)
		r.settle(0)
		r.noop(7, 2)
		r.settle(6)
		r.want(0, had, 1, 0) // a leader sends the new entry, but it may not last
		r.wantSettled(false)
		r.seen = 0
		r.settle(7)
		r.want(6, nil, 1, 6)
		r.wantSettled(true)
		if r.seen != 0 {
			t.Errorf("a reader sees the store go through %d batches", r.seen)
		}
		r.commit(7)
		r.writes(8, 9, 2, 100)
		r.commit(9)
		r.want(2, nil, 1, 9)
	})
	t.Run("the lost end comes again, and no command after it", func(t *testing.T) {
		r := lostEnd(t)
		had := testContents(t, r.store)
		r.writes(7, 9, 1, 0)
		r.settle(9)
		r.want(0, had, 1, 0)
		r.wantSettled(false)
		r.writes(10, 10, 1, 0)
		r.settle(9)
		r.want(0, nil, 1, 10)
		r.wantSettled(true)
		r.writes(11, 11, 2, 0)
		r.commit(11)
		r.want(1, nil, 1, 11)
		r.wantSaid("")
	})
	t.Run("another end, and the log goes on without a command", func(t *testing.T) {
		r := lostEnd(t)
		for i := uint64(7); i <= 12; i++ {
			r.noop(i, 2)
		}
		r.settle(8)
		r.want(6, nil, 1, 6)
		r.wantSettled(true)
	})
	t.Run("subscribers get each write once", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		subscribers := NewPublisher(100)
		r.fsm.AttachPublisher(subscribers)
		events, cancel := subscribers.Subscribe(t.Context())
		defer cancel()
		want := func(what string, writes ...uint64) {
			t.Helper()
			var got []uint64
			for len(events) > 0 {
				if event := <-events; strings.HasPrefix(string(event.Key), testRows+"only/") {
					got = append(got, binary.BigEndian.Uint64(event.Value))
				}
			}
			if !slices.Equal(got, writes) {
				t.Errorf("%s: a subscriber gets the writes %v, want %v", what, got, writes)
			}
		}
		r.writes(1, 5, 1, 0)
		r.commit(5)
		want("five writes", 1, 2, 3, 4, 5)
		if err := r.logs.DeleteRange(3, 5); err != nil {
			t.Fatal(err)
		}
		r.writes(3, 4, 2, 100)
		r.settle(5)
		want("another end", 103, 104)
		r.writes(5, 7, 2, 100)
		r.settle(5)
		want("the entry that Raft does not pass on", 105)
		r.commit(7)
		want("the next entries", 106, 107)
		r.want(5+4+3, nil, 1, 7)

		r.start()
		r.fsm.AttachPublisher(subscribers)
		r.writes(8, 8, 2, 100)
		r.commit(8)
		want("a start", 108)
		r.log = openMemPebble(t)
		r.start()
		r.fsm.AttachPublisher(subscribers)
		r.writes(1, 2, 1, 300)
		r.commit(2)
		want("another log", 301, 302)
		r.writes(3, 8, 1, 300)
		r.commit(8)
		want("more of it", 303, 304, 305, 306, 307, 308)
		r.crash(5)
		r.start()
		r.fsm.AttachPublisher(subscribers)
		r.writes(6, 7, 3, 200)
		r.commit(7)
		want("another end after a crash", 206, 207)
	})
	t.Run("a crash brings back entries of an earlier term", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 6, 1, 0)
		r.writes(7, 9, 3, 0)
		r.commit(9)
		had := testContents(t, r.store)
		r.crash(6)
		r.writes(7, 9, 2, 100) // no majority ever had these
		r.start()
		r.batches = 0
		r.settle(6)
		r.want(0, had, 1, 0) // the others can still have what the store has
		r.wantSettled(false)
		if err := r.logs.DeleteRange(7, 9); err != nil {
			t.Fatal(err)
		}
		r.writes(7, 9, 3, 0)
		r.settle(9)
		r.want(0, nil, 1, 9)
		r.wantSettled(true)
		r.wantSaid("")
	})
	t.Run("a crash brings back what the store had before a snapshot", func(t *testing.T) {
		from := newReplica(t)
		from.start()
		from.writes(1, 8, 3, 200)
		from.commit(8)
		from.snapshot(8, 3)
		r := tenWrites(t)
		r.snaps = from.snaps
		r.crash(0) // Raft has deleted the log once the store had the snapshot
		r.start()
		r.settle(8)
		if got, want := testContents(t, r.store), testContents(t, from.store); !maps.Equal(got, want) || r.loading {
			t.Errorf("the store has %v, and refuses reads: %v; want %v", got, r.loading, want)
		}
		r.wantSettled(true)
	})
	t.Run("a crash brings back another end than that of a snapshot, just as long", func(t *testing.T) {
		from := newReplica(t)
		from.start()
		from.writes(1, 10, 3, 200)
		from.commit(10)
		from.snapshot(10, 3)
		from.writes(11, 12, 3, 200)
		from.commit(12)
		r := tenWrites(t)
		r.snaps = from.snaps
		r.crash(0)
		r.writes(11, 12, 3, 200)
		if r.start() {
			t.Error("the store does not have the snapshot")
		}
		r.commit(12)
		if got, want := testContents(t, r.store), testContents(t, from.store); !maps.Equal(got, want) {
			t.Errorf("the store has %v, want %v", got, want)
		}
		r.wantDoubt(false)
	})
	t.Run("a snapshot is newer than the log", func(t *testing.T) {
		for _, again := range []bool{true, false} {
			r := tenWrites(t)
			had := testContents(t, r.store)
			r.snapshot(10, 1)
			r.crash(6)
			if !r.start() {
				t.Error("the store has the snapshot")
			}
			r.settle(10)
			r.want(0, had, 1, 0) // the others can have less
			r.wantSettled(false)
			if again {
				r.writes(7, 11, 1, 0)
				r.settle(10)
				r.want(0, nil, 1, 10)
				r.wantSettled(true)
				r.commit(11)
				r.want(1, nil, 1, 11)
				continue
			}
			r.writes(7, 8, 2, 100)
			r.settle(10)
			r.want(8, nil, 1, 8)
			r.wantSettled(false) // Raft goes by the snapshot, and will not pass on 9 and 10
			r.writes(9, 10, 2, 100)
			r.settle(10)
			r.want(2, nil, 1, 10)
			r.wantSettled(true)
			r.writes(11, 11, 2, 100)
			r.commit(11)
			r.want(1, nil, 1, 11)
		}
	})
	t.Run("another end in the same term", func(t *testing.T) {
		r := lostEnd(t)
		r.writes(7, 9, 1, 100)
		r.commit(9)
		r.wantDoubt(true)
		r.writes(10, 10, 1, 100)
		r.commit(10)
		r.want(10, nil, 1, 10)
		r.wantDoubt(false)
	})
	t.Run("another end with the same last write", func(t *testing.T) {
		r := lostEnd(t)
		r.writes(7, 9, 1, 100)
		again := r.command(10, 1, 10)
		again.AppendedAt = time.Unix(1, 0)
		if err := r.logs.StoreLog(again); err != nil {
			t.Fatal(err)
		}
		r.commit(10)
		r.want(10, nil, 1, 10)
		r.wantDoubt(false)
	})
	t.Run("another end than that of a snapshot", func(t *testing.T) {
		r := tenWrites(t)
		r.snapshot(10, 1)
		if err := r.store.Delete(storage.AppliedKey, nil); err != nil {
			t.Fatal(err)
		}
		if r.start() {
			t.Error("the store does not know what it has")
		}
		r.crash(6)
		r.writes(7, 11, 2, 100)
		r.batches = 0
		r.commit(11)
		r.want(11, nil, 1, 11)
		r.wantDoubt(false)
	})
	t.Run("a new leader does not wait for the end", func(t *testing.T) {
		for _, leads := range []bool{false, true} {
			r := lostEnd(t)
			had := testContents(t, r.store)
			r.writes(7, 8, 1, 100)
			if err := r.logs.StoreLog(&hraft.Log{Index: 9, Term: 1, Type: hraft.LogCommand}); err != nil {
				t.Fatal(err)
			}
			if leads {
				r.fsm.lead(8)
			}
			r.commit(9)
			if r.wantDoubt(!leads); leads {
				r.want(8, nil, 1, 9)
			} else {
				r.want(0, had, 1, 0) // the command can be that of an earlier leader
			}
		}
	})
	t.Run("another end after a snapshot", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(4)
		r.snapshot(4, 1)
		if err := r.logs.DeleteRange(1, 3); err != nil {
			t.Fatal(err)
		}
		r.wantDoubt(false) // the log lost only its beginning
		r.commit(9)
		r.snapshot(9, 1) // has writes that the log will lose
		r.commit(10)
		r.crash(6)
		r.batches = 0
		r.start()
		r.passed = 6 // Raft trusts the snapshot of 9, but the test wants to see the next entry
		r.writes(7, 8, 2, 100)
		r.commit(8)
		before := map[string]uint64{"only/1": 1, "only/2": 2, "only/3": 3, "row/1": 1, "row/2": 2, "row/3": 3}
		r.want(4, before, 4, 8)
		r.wantDoubt(false)
	})
	t.Run("a snapshot from long before the log", func(t *testing.T) {
		r := newReplica(t)
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(2)
		r.snapshot(2, 1)
		r.commit(9)
		r.snapshot(9, 1) // has writes that the log will lose
		r.commit(10)
		if err := r.logs.DeleteRange(1, 4); err != nil { // so nothing leads on from the other one
			t.Fatal(err)
		}
		r.crash(6)
		r.start()
		r.writes(7, 10, 2, 100)
		before := testContents(t, r.store)
		r.batches = 0
		r.commit(10)
		r.want(1, before, 10, 10)
		r.wantSaid("can differ")
		r.wantDoubt(false)
	})
	t.Run("the log begins after an entry without writes", func(t *testing.T) {
		r := tenWrites(t)
		if err := r.logs.StoreLog(&hraft.Log{Index: 11, Term: 1, Type: hraft.LogCommand}); err != nil {
			t.Fatal(err)
		}
		r.commit(11)
		r.snapshot(11, 1)
		if err := r.logs.DeleteRange(1, 11); err != nil {
			t.Fatal(err)
		}
		r.wantDoubt(true)
		before := testContents(t, r.store)
		r.writes(12, 13, 1, 0)
		r.commit(13)
		r.want(2, before, 12, 13)
		r.wantDoubt(false)
	})
	t.Run("Raft does not pass on the new end, and no command comes", func(t *testing.T) {
		r := tenWrites(t)
		if err := r.logs.DeleteRange(7, 10); err != nil {
			t.Fatal(err)
		}
		r.writes(7, 7, 2, 100)
		for i := uint64(7); i <= 9; i++ {
			r.settle(10)
			r.want(map[uint64]int{7: 7}[i]+min(int(i-7), 1), nil, 1, i)
			r.wantSettled(false)
			r.writes(i+1, i+1, 2, 100)
		}
		r.settle(10)
		r.want(1, nil, 1, 10)
		r.wantSettled(true)
	})
	t.Run("entries that the log lost wait until the store has settled", func(t *testing.T) {
		r := tenWrites(t)
		r.writes(11, 12, 1, 0)
		waiting := []*hraft.Log{r.command(11, 1, 11), r.command(12, 1, 12)}
		if err := r.logs.DeleteRange(11, 12); err != nil {
			t.Fatal(err)
		}
		r.noop(11, 2)
		r.noop(12, 2)
		r.settle(12)
		r.wantSettled(true)
		for _, entry := range waiting {
			if err, _ := r.fsm.Apply(entry).(error); err != nil {
				t.Fatal(err)
			}
		}
		r.want(0, nil, 1, 10)
	})
	for _, n := range []int{2, 3} { // the last entry before the gap is of the old term, or of the new one
		t.Run(fmt.Sprintf("the log loses its beginning when the store has %d entries again", n), func(t *testing.T) {
			r := tenWrites(t)
			r.snapshot(4, 1)
			r.crash(6)
			r.start()
			r.writes(7, 9, 2, 100)
			batches := 0
			r.onBatch = func() {
				if batches++; batches == n { // a snapshot that began before is there now
					other := newReplica(t)
					other.log = r.log
					other.start()
					other.commit(8)
					other.snaps = r.snaps
					other.snapshot(8, 2)
					if err := r.logs.DeleteRange(1, uint64(n+5)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := r.fsm.settleNow(9); err == nil {
				t.Error("the store begins again without all of the log")
			}
			if !r.loading {
				t.Error("a reader can see a store that lacks the end of the log")
			}
			r.onBatch, r.batches = nil, 0
			before := testContents(t, r.store)
			r.settle(9)
			if r.batches != 1 || r.loading { // entry 9, after the snapshot
				t.Errorf("the store got %d batches, and refuses reads: %v", r.batches, r.loading)
			}
			r.wantSettled(true)
			if got := testContents(t, r.store); maps.Equal(got, before) || got["only/109"] != 109 || got["only/107"] != 107 || got["only/7"] != 0 {
				t.Errorf("the store has %v", got)
			}
		})
	}
	t.Run("Raft does not pass on the new end", func(t *testing.T) {
		r := tenWrites(t)
		if err := r.logs.DeleteRange(7, 10); err != nil {
			t.Fatal(err)
		}
		r.wantDoubt(true)
		r.writes(7, 11, 2, 100)
		r.commit(11) // only this one: it believes that it has applied ten
		r.want(11, nil, 1, 11)
		r.wantDoubt(false)
	})
	t.Run("an entry that the log loses while it waits", func(t *testing.T) {
		r := tenWrites(t)
		r.writes(11, 12, 1, 0)
		waiting := []*hraft.Log{r.command(11, 1, 11), r.command(12, 1, 12)}
		if err := r.logs.DeleteRange(11, 12); err != nil {
			t.Fatal(err)
		}
		r.writes(11, 11, 2, 100)
		for _, entry := range waiting {
			if err, _ := r.fsm.Apply(entry).(error); err != nil {
				t.Fatal(err)
			}
		}
		r.want(0, nil, 1, 10)
		r.passed = 12
		r.writes(12, 13, 2, 100)
		r.commit(13)
		r.want(3, nil, 1, 13)
		r.wantDoubt(false)
	})
	t.Run("a snapshot from another node", func(t *testing.T) {
		from := newReplica(t)
		from.start()
		from.writes(1, 30, 3, 200)
		from.commit(30)
		from.snapshot(30, 3)
		r := tenWrites(t)
		r.snaps.metas, r.snaps.raw = from.snaps.metas, from.snaps.raw
		_, source, err := r.fsm.history.snaps.Open("30")
		if err == nil {
			err = r.fsm.Restore(source)
		}
		if err != nil {
			t.Fatal(err)
		}
		if !r.start() {
			t.Error("the store has the snapshot already")
		}
		r.writes(31, 31, 3, 200) // the log has none of 11 to 30
		r.passed = 30
		r.batches = 0
		r.commit(31)
		r.want(1, testContents(t, from.store), 31, 31)
		r.wantDoubt(false)
	})
	t.Run("a mark that another store has sent", func(t *testing.T) {
		r := tenWrites(t)
		raw := binary.BigEndian.AppendUint32([]byte(snapshotMagic), snapshotVersionV1)
		foreign := mark{log: r.fsm.history.log, place: place{99, 1}}
		for key, value := range map[string][]byte{string(storage.AppliedKey): foreign.encode(), testRows + "row/1": binary.BigEndian.AppendUint64(nil, 5)} {
			raw = append(raw, snapshotTagEntry)
			raw = append(binary.BigEndian.AppendUint32(raw, uint32(len(key))), key...)
			raw = append(binary.BigEndian.AppendUint32(raw, uint32(len(value))), value...)
		}
		if err := r.fsm.Restore(io.NopCloser(bytes.NewReader(append(raw, snapshotTagEOF)))); err != nil {
			t.Fatal(err)
		}
		if m, err := readMark(r.store); err != nil || m != (mark{was: place{10, 1}, lacks: true}) {
			t.Errorf("mark %+v (%v), want one that says only where the store was", m, err)
		}
		if got := testContents(t, r.store); !maps.Equal(got, map[string]uint64{"row/1": 5}) {
			t.Errorf("the store has %v", got)
		}
	})
	t.Run("a mark that is no mark", func(t *testing.T) {
		r := tenWrites(t)
		if err := r.store.Set(storage.AppliedKey, []byte("?"), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := r.fsm.resume("n1"); err == nil {
			t.Error("no error")
		}
	})

	for name, c := range map[string]struct {
		voters []hraft.ServerID
		in     string // where the configuration is
		keeps  bool
	}{
		"the only voter":                          {voters: []hraft.ServerID{"n1"}, in: "log", keeps: true},
		"the only voter, by its snapshot":         {voters: []hraft.ServerID{"n1"}, in: "snapshot", keeps: true},
		"one of two voters":                       {voters: []hraft.ServerID{"n1", "n2"}, in: "log"},
		"one of two voters, by its snapshot":      {voters: []hraft.ServerID{"n2", "n1"}, in: "snapshot"},
		"no voter":                                {voters: []hraft.ServerID{"n2"}, in: "log"},
		"a node without a configuration":          {in: "nothing"},
		"the only voter, with nothing in the log": {voters: []hraft.ServerID{"n1"}, in: "snapshot only", keeps: true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newReplica(t)
			r.start()
			first := uint64(1)
			if c.in == "log" {
				err := r.logs.StoreLog(&hraft.Log{Index: 1, Term: 1, Type: hraft.LogConfiguration, Data: hraft.EncodeConfiguration(configurationOf(c.voters...))})
				if err != nil {
					t.Fatal(err)
				}
				first = 2
			}
			r.writes(first, 10, 1, 0)
			r.commit(5)
			if strings.HasPrefix(c.in, "snapshot") {
				r.snapshot(5, 1)
				r.snaps.metas[0].Configuration = configurationOf(c.voters...)
			}
			r.commit(10)
			last := uint64(6)
			if c.in == "snapshot only" {
				if err := r.logs.DeleteRange(1, 4); err != nil {
					t.Fatal(err)
				}
				last = 4 // and nothing else
			}
			r.crash(last)
			before := testContents(t, r.store)
			for range 2 { // the second start finds the same
				if !r.start() {
					t.Error("the store does not go on")
				}
			}
			next := max(last, uint64(len(r.snaps.metas))*5) + 1
			r.writes(next, 12, 2, 100)
			r.start() // The store does not have these yet, and the log is longer than ever.
			r.batches = 0
			r.commit(12)
			if c.keeps {
				r.want(int(12-next+1), before, next, 12)
			} else if got := testContents(t, r.store); got["only/10"] != 0 || got[fmt.Sprintf("only/%d", next+100)] == 0 {
				t.Errorf("the store has %v", got)
			}
			r.wantDoubt(false)
		})
	}
}

// TestMark: whoever writes a batch to the store writes the mark with it.
func TestMark(t *testing.T) {
	for _, applies := range []bool{false, true} {
		for _, publishes := range []bool{false, true} {
			t.Run(fmt.Sprintf("applier %v/publisher %v", applies, publishes), func(t *testing.T) {
				r := newReplica(t)
				r.start()
				if !applies {
					r.fsm.applier = nil
				}
				if publishes {
					r.fsm.AttachPublisher(NewPublisher(4))
				}
				r.writes(1, 3, 1, 0)
				for i := uint64(1); i <= 3; i++ {
					r.commit(i)
					if m, err := readMark(r.store); err != nil || m != markOf(r.fsm.history.log, r.command(i, 1, i)) {
						t.Errorf("after entry %d the store has the mark %+v (%v)", i, m, err)
					}
				}
				if got := testContents(t, r.store); got["only/3"] != 3 {
					t.Errorf("the store has %v", got)
				}
				if !r.start() {
					t.Error("the store does not go on")
				}
			})
		}
	}
}

// TestHistoryIsOnTheDisk: a crash takes neither the ID of a log, nor the new mark of a store
// whose log lost its end. The entries that come next would mean something else without them.
func TestHistoryIsOnTheDisk(t *testing.T) {
	fs := map[string]*vfs.MemFS{"store": vfs.NewStrictMem(), "log": vfs.NewStrictMem()}
	open := func(name string) *pebbledb.DB {
		t.Helper()
		db, err := pebbledb.Open(name, &pebbledb.Options{FS: fs[name]})
		if err == nil {
			err = syncStoreDir(fs[name], "")
		}
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	r := newReplica(t)
	r.store, r.log = open("store"), open("log")
	defer func() { _ = errors.Join(r.store.Close(), r.log.Close()) }()
	forget := func() { // what is not on the disk
		t.Helper()
		for name, db := range map[string]**pebbledb.DB{"store": &r.store, "log": &r.log} {
			fs[name].SetIgnoreSyncs(true)
			if err := (*db).Close(); err != nil {
				t.Fatal(err)
			}
			fs[name].ResetToSyncedState()
			fs[name].SetIgnoreSyncs(false)
			*db = open(name)
		}
	}

	r.start()
	id := r.fsm.history.log
	forget()
	r.start()
	if got := r.fsm.history.log; got != id || !r.fsm.history.whole {
		t.Errorf("the log has the ID %x (whole: %v), want %x", got, r.fsm.history.whole, id)
	}

	if err := r.logs.StoreLog(&hraft.Log{Index: 1, Term: 1, Type: hraft.LogConfiguration, Data: hraft.EncodeConfiguration(configurationOf("n1"))}); err != nil {
		t.Fatal(err)
	}
	r.writes(2, 10, 1, 0)
	r.commit(10)
	r.crash(6)
	if err := errors.Join(r.store.Flush(), r.log.Flush()); err != nil {
		t.Fatal(err)
	}
	r.start()
	want := r.fsm.last
	forget()
	if got, err := readMark(r.store); err != nil || got != want || got.index != 6 {
		t.Errorf("the store has the mark %+v (%v), want %+v", got, err, want)
	}
}
