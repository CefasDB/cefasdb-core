package replication

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"

	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/ports"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
)

// A crash takes the last writes that are not on the disk yet, and it takes them from the
// store and from the log of a node one by one: each has another last write after that.
// These tests copy the files of the two at different moments, and start again with the
// copies.

const (
	filesOfStore     = "state"
	filesOfLog       = "raft/store"
	filesOfSnapshots = "raft/snapshots"
)

type testServer struct {
	t        testing.TB
	id       string
	dir      string
	addrs    map[string]string
	joins    bool       // the leader of a group adds it
	trailing uint64     // how many entries stay in the log after a snapshot, if not 0
	disk     *vfs.MemFS // for the log, if not in dir

	applyTimeout time.Duration // if not the default
	window       int           // how many entries can be on their way, if more than 1

	store *pebble.DB
	log   interface {
		Raw() *pebbledb.DB
		Close() error
	}
	raft     *DB
	line     *line
	voted    string // see crash
	midway   func() // see steps
	gets     func(repr []byte)
	stopRead func() // see read
}

func init() { snapshotBatch = 3 } // so that a small store needs many, and a crash can come in between

// said shows what the state machine says, but not the log of Raft.
type said struct{ *testServer }

func (s said) Write(line []byte) (int, error) {
	if bytes.HasPrefix(line, []byte("raft: ")) {
		s.t.Logf("%s: %s", s.id, bytes.TrimSpace(line))
	}
	return len(line), nil
}

// steps is the store of a server as Raft uses it. midway runs again and again while the store
// lacks rows, and gets before each batch from the log.
type steps struct {
	*pebble.DB
	midway func()
	gets   func(repr []byte)
}

func (s steps) StoreReplacing() {
	s.DB.StoreReplacing()
	s.midway()
}

func (s steps) ApplyCommittedBatch(repr, applied []byte) error {
	if s.gets != nil {
		s.gets(repr)
	}
	err := s.DB.ApplyCommittedBatch(repr, applied)
	if s.DB.Whole(context.Background(), 0) != nil {
		s.midway()
	}
	return err
}

type rawStore struct{ *pebbledb.DB }

func (s rawStore) Raw() *pebbledb.DB { return s.DB }

// A line connects a server with the others, unless it is cut.
type line struct {
	net.Listener
	mu    sync.Mutex
	off   bool
	conns []net.Conn
}

func (l *line) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.keep(conn)
	}
	return conn, err
}

func (l *line) Dial(to hraft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", string(to), timeout)
	if err == nil {
		l.keep(conn)
	}
	return conn, err
}

func (l *line) keep(conn net.Conn) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conns = append(l.conns, conn); l.off {
		_ = conn.Close()
	}
}

func (l *line) cut(off bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.off = off
	for _, conn := range l.conns {
		_ = conn.Close()
	}
	l.conns = nil
}

func freeAddrs(t testing.TB, n int) map[string]string {
	t.Helper()
	addrs := map[string]string{}
	for i := range n {
		addrs[fmt.Sprintf("n%d", i)] = ports.Free(t)
	}
	return addrs
}

// start opens the files in dir. between runs before the Raft group does anything.
func (s *testServer) start(between func()) {
	s.t.Helper()
	open := func(files string) *pebble.DB {
		s.t.Helper()
		path := filepath.Join(s.dir, files)
		if err := os.MkdirAll(path, 0o755); err != nil {
			s.t.Fatal(err)
		}
		db, err := pebble.Open(pebble.Options{Path: path})
		if err != nil {
			s.t.Fatal(err)
		}
		return db
	}
	s.store = open(filesOfStore)
	if s.disk == nil {
		s.log = open(filesOfLog)
	} else {
		log, err := pebbledb.Open("log", &pebbledb.Options{FS: s.disk})
		if err == nil {
			err = syncStoreDir(s.disk, "")
		}
		if err != nil {
			s.t.Fatal(err)
		}
		s.log = rawStore{log}
	}
	if between != nil {
		between()
	}
	listener, err := net.Listen("tcp", s.addrs[s.id])
	if err != nil {
		s.t.Fatal(err)
	}
	s.line = &line{Listener: listener}
	midway := s.midway
	if midway == nil {
		midway = func() {}
	}
	raft, err := Open(context.Background(), Config{
		Path: filepath.Join(s.dir, "raft"), SelfID: s.id, BindAddr: s.addrs[s.id], StreamLayer: s.line, PeerAddrs: s.addrs, Bootstrap: !s.joins,
		CommittedApplier: steps{s.store, midway, s.gets}, HeartbeatMS: 200, ElectionMS: 200, LeaderLeaseMS: 150, CommitMS: 5, ApplyTimeout: s.applyTimeout, LogOutput: said{s},
		ApplyWindow: s.window, QuorumSync: s.window > 1,
	}, s.store.Raw(), s.log.Raw())
	if err != nil {
		s.t.Fatal(err)
	}
	if s.trailing > 0 {
		cfg := raft.raft.ReloadableConfig()
		cfg.TrailingLogs = s.trailing
		if err := raft.raft.ReloadConfig(cfg); err != nil {
			s.t.Fatal(err)
		}
	}
	s.raft = raft
	s.store.AttachReplicator(raft)
}

func (s *testServer) stop() {
	s.t.Helper()
	if s.raft == nil {
		return // it has crashed or stopped before: a test that fails then stops all its servers, and a store panics if it closes twice
	}
	s.readNoMore()
	if err := errors.Join(s.raft.Close(), s.log.Close(), s.store.Close()); err != nil {
		s.t.Fatal(err)
	}
	s.raft = nil
}

// crash stops the server, and leaves it the copies in dir. A vote waits for the disk, which
// then has the whole log before it. So a copy of the log from before the last vote is not what
// a crash leaves.
func (s *testServer) crash(dir string) {
	s.t.Helper()
	s.readNoMore()
	s.copyFiles(filesOfSnapshots, dir)
	leads := s.raft.IsLeader()
	err := s.raft.Close()
	vote := s.vote()
	if leads && vote == noVote {
		s.t.Fatalf("%s leads, and has not voted", s.id)
	}
	if vote != s.voted {
		err = errors.Join(err, os.RemoveAll(filepath.Join(dir, filesOfLog)))
		s.copyFiles(filesOfLog, dir)
	}
	if err := errors.Join(err, s.log.Close(), s.store.Close()); err != nil {
		s.t.Fatal(err)
	}
	s.raft, s.dir = nil, dir
}

const noVote = " in term 0"

// vote returns the last vote of the server.
func (s *testServer) vote() string {
	s.t.Helper()
	votes := newStableStore(s.log.Raw(), nil)
	term, err1 := votes.GetUint64([]byte("LastVoteTerm")) // the names are those of Raft
	candidate, err2 := votes.Get([]byte("LastVoteCand"))
	if err := errors.Join(err1, err2); err != nil {
		s.t.Fatalf("%s: vote in term %d, error %v", s.id, term, err)
	}
	return fmt.Sprintf("%s in term %d", candidate, term)
}

// copyFiles copies some files of the server as they are now.
func (s *testServer) copyFiles(files, to string) {
	s.t.Helper()
	to = filepath.Join(to, files)
	err := os.MkdirAll(filepath.Dir(to), 0o755)
	switch files {
	case filesOfStore:
		err = errors.Join(err, s.store.Raw().Checkpoint(to, pebbledb.WithFlushedWAL()))
	case filesOfLog:
		s.voted = s.vote()
		err = errors.Join(err, s.log.Raw().Checkpoint(to, pebbledb.WithFlushedWAL()))
	default:
		copied := fs.ErrNotExist
		for try := 0; try < 10 && errors.Is(copied, fs.ErrNotExist); try++ { // a snapshot can get its name meanwhile
			copied = errors.Join(os.RemoveAll(to), os.CopyFS(to, os.DirFS(filepath.Join(s.dir, files))))
		}
		err = errors.Join(err, copied)
	}
	if err != nil {
		s.t.Fatal(err)
	}
}

// The writes of the tests have numbers. Each gives a row its number, and moves the entry
// that the row has in an index. What the entry was comes from the store, so a store that
// is not what its log says does not get right again.
const testRows = "cefas/test/"

func (s *testServer) write(n uint64) error {
	term, err := s.store.LeadTerm()
	if err != nil {
		return err
	}
	row, value := fmt.Sprintf("row/%d", n*n%23), binary.BigEndian.AppendUint64(nil, n)
	b := s.store.Batch()
	defer b.Close()
	old, err := s.store.Get([]byte(testRows + row))
	if err == nil {
		err = b.Delete(testIndexKey(binary.BigEndian.Uint64(old), row), nil)
	} else if errors.Is(err, pebble.ErrNotFound) {
		err = nil
	}
	if err := errors.Join(err, b.Set([]byte(testRows+row), value, nil), b.Set(testIndexKey(n, row), value, nil), b.Set([]byte(testRows+"last"), value, nil)); err != nil {
		return err
	}
	return s.store.CommitInTerm(b, term)
}

func testIndexKey(n uint64, row string) []byte {
	return fmt.Appendf(nil, "%sindex/%06d/%s", testRows, n, row)
}

// read reads the store again and again until the server stops. An answer must never be older
// than some write, nor a mixture of what the store had at different times.
func (s *testServer) read(what string, least uint64) {
	store, over, done := s.store, make(chan struct{}), make(chan struct{})
	s.stopRead = func() {
		close(over)
		<-done
	}
	go func() {
		defer close(done)
		for last := uint64(0); ; {
			select {
			case <-over:
				return
			case <-time.After(time.Millisecond):
			}
			now, err := store.Snapshot()
			if errors.Is(err, pebble.ErrLoading) {
				continue
			}
			if err != nil {
				s.t.Errorf("%s: read %s: %v", what, s.id, err)
				return
			}
			all := testContents(s.t, now)
			_ = now.Close()
			if all["last"] == last && last > 0 {
				continue
			}
			last = all["last"]
			checkTestRows(s.t, fmt.Sprintf("%s: a reader of %s, after write %d", what, s.id, last), all)
			if last < least {
				s.t.Errorf("%s: a reader of %s sees write %d, but the server had %d all the time", what, s.id, last, least)
			}
			if s.t.Failed() {
				return
			}
		}
	}()
}

func (s *testServer) readNoMore() {
	if s.stopRead != nil {
		s.stopRead()
		s.stopRead = nil
	}
}

func (s *testServer) contents() map[string]uint64 { return testContents(s.t, s.store.Raw()) }

func testContents(t testing.TB, db pebbledb.Reader) map[string]uint64 {
	t.Helper()
	it, err := db.NewIter(&pebbledb.IterOptions{LowerBound: []byte(testRows), UpperBound: []byte("cefas/test0")})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	all := map[string]uint64{}
	for ok := it.First(); ok; ok = it.Next() {
		all[strings.TrimPrefix(string(it.Key()), testRows)] = binary.BigEndian.Uint64(it.Value())
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	return all
}

// checkTestRows fails if some row and its entry in the index do not agree.
func checkTestRows(t testing.TB, what string, all map[string]uint64) {
	t.Helper()
	rows := 0
	for key, n := range all {
		if row, ok := strings.CutPrefix(key, "row/"); ok {
			rows++
			if entry := strings.TrimPrefix(string(testIndexKey(n, "row/"+row)), testRows); all[entry] != n {
				t.Errorf("%s: %s has version %d, and no entry in the index", what, key, n)
			}
		}
	}
	if entries := len(all) - rows - 1; len(all) > 0 && entries != rows {
		t.Errorf("%s: %d rows, and %d entries in the index", what, rows, entries)
	}
}

// snapshotIsNewer says whether the last snapshot has more than the store, before a start.
func (s *testServer) snapshotIsNewer() bool {
	s.t.Helper()
	m, err1 := readMark(s.store.Raw())
	snaps, err2 := newSnapshotStore(filepath.Join(s.dir, filesOfSnapshots))
	if err := errors.Join(err1, err2); err != nil {
		s.t.Fatal(err)
	}
	all, err := snaps.List()
	if err != nil {
		s.t.Fatal(err)
	}
	return len(all) > 0 && all[0].Index > m.index
}

// lastWrite returns 0 also if the store does not have all its rows.
func (s *testServer) lastWrite() uint64 {
	raw, err := s.store.Get([]byte(testRows + "last"))
	if errors.Is(err, pebble.ErrNotFound) || errors.Is(err, pebble.ErrLoading) {
		return 0
	}
	if err != nil {
		s.t.Fatal(err)
	}
	return binary.BigEndian.Uint64(raw)
}

func (s *testServer) state() string {
	f, r := s.raft.fsm, s.raft.raft
	f.mu.Lock()
	defer f.mu.Unlock()
	return fmt.Sprintf("%s: %v in term %d; the log goes up to %d, committed %d, applied %d; the store has %d of term %d, in doubt %v", s.id, r.State(), r.CurrentTerm(),
		r.LastIndex(), r.CommitIndex(), r.AppliedIndex(), f.last.index, f.last.term, f.inDoubt())
}

// takeSnapshot does nothing on a server whose store is not where Raft believes it to be, as
// for a while after a crash.
func (s *testServer) takeSnapshot() {
	if err := s.raft.raft.Snapshot().Error(); err != nil && !errors.Is(err, hraft.ErrNothingNewToSnapshot) {
		s.t.Errorf("snapshot on %s: %v", s.id, err)
	}
}

// TestKilledServer kills a server without other voters again and again. It must go on with
// every write that its store or its log still has, and never show an older state, not even
// while it starts. It takes snapshots by itself, too, if its log has lost something.
func TestKilledServer(t *testing.T) {
	for _, seed := range random.Seeds(4) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 1))
			s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
			var stored, last uint64 // up to which write the store and the server are
			for life := range 12 {
				what := fmt.Sprintf("life %d", life)
				started, watched, loads := make(chan struct{}), make(chan uint64), false
				s.start(func() {
					if got := s.lastWrite(); got != stored {
						t.Fatalf("%s: the store has %d writes, want %d", what, got, stored)
					}
					loads = s.snapshotIsNewer()
					go func() {
						least := stored
						for {
							least = min(least, s.lastWrite())
							select {
							case <-started:
								watched <- least
								return
							default:
							}
						}
					}()
				})
				err := waitUntil(func() error { return s.raft.Barrier(time.Second) })
				close(started)
				if least := <-watched; err != nil || least < stored && !(loads && least == 0) {
					t.Fatalf("%s: a server with %d writes went back to %d while it started (%v)", what, stored, least, err)
				}
				got := s.contents()
				checkTestRows(t, what, got)
				if got["last"] != last || t.Failed() {
					t.Fatalf("%s: %d writes, want %d", what, got["last"], last)
				}
				if rng.IntN(4) > 0 { // otherwise a snapshot comes at any time, or never
					if err := waitUntil(func() error {
						if complete, err := s.raft.fsm.history.complete(); err != nil || !complete {
							return errors.Join(errors.New("nobody could get all rows from it"), err)
						}
						return nil
					}); err != nil {
						t.Fatalf("%s: %v", what, err)
					}
				}

				killed, first := t.TempDir(), last
				stored = first + rng.Uint64N(60)
				logged := first + rng.Uint64N(60)
				snapshot := first + 1 + rng.Uint64N(120) // if there are so many
				for last = max(stored, logged); ; first++ {
					if first == snapshot && first <= stored {
						s.takeSnapshot()
					}
					if first == stored {
						s.copyFiles(filesOfStore, killed)
					}
					if first == logged {
						s.copyFiles(filesOfLog, killed)
					}
					if first == last {
						break
					}
					if err := s.write(first + 1); err != nil {
						t.Fatal(err)
					}
				}
				s.crash(killed)
			}
		})
	}
}

// TestFirstWriteOfALeader: what a write is made of can come from the store, so that must be
// what the log says before the write gets there, if the log can have lost its end.
func TestFirstWriteOfALeader(t *testing.T) {
	for name, replicate := range map[string]func(*DB, []byte) error{
		"any term": (*DB).Replicate,
		"one term": func(d *DB, repr []byte) error { return d.ReplicateInTerm(repr, d.Term()) },
	} {
		t.Run(name, func(t *testing.T) {
			s := &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: freeAddrs(t, 1)}
			s.start(nil)
			defer s.stop()
			b := s.store.Batch()
			defer b.Close()
			if err := b.Set([]byte(testRows+"row"), make([]byte, 8), nil); err != nil {
				t.Fatal(err)
			}
			if err := waitUntil(func() error {
				// The leader has begun its term once its own first entry is there.
				if r := s.raft.raft; !s.raft.IsLeader() || r.LastIndex() < 2 || r.AppliedIndex() < r.LastIndex() {
					return ErrNotLeader
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			s.raft.fsm.cuts.Add(1)
			for _, want := range []uint64{2, 1} { // entries of the log
				before := s.raft.raft.LastIndex()
				if err := replicate(s.raft, b.Repr()); err != nil {
					t.Fatal(err)
				}
				if got := s.raft.raft.LastIndex() - before; got != want {
					t.Errorf("a write takes %d entries, want %d", got, want)
				}
			}
		})
	}
}

func waitUntil(done func() error) error {
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if err := done(); err == nil || time.Now().After(deadline) {
			return err
		}
	}
}

// TestTermIsUsedOnce crashes two of three voters. They lose the last term, but for their
// votes, and go on without the third. That one still has entries of the lost term. It would
// keep them, and never get those of the others, if they used the same term again: Raft
// compares the terms of two entries, not what is in them.
func TestTermIsUsedOnce(t *testing.T) {
	for _, stops := range []bool{true, false} {
		t.Run(fmt.Sprintf("the third stops %v", stops), func(t *testing.T) {
			t.Parallel()
			addrs := freeAddrs(t, 3)
			all := make([]*testServer, len(addrs))
			for i := range all {
				all[i] = &testServer{t: t, id: fmt.Sprintf("n%d", i), dir: t.TempDir(), addrs: addrs, disk: vfs.NewStrictMem()}
				all[i].start(nil)
			}
			defer func() {
				for _, s := range all {
					s.stop()
				}
			}()
			n := uint64(0)
			write := func(servers []*testServer, count int) {
				t.Helper()
				for range count {
					n++
					if err := waitUntil(func() error {
						for _, s := range servers {
							if s.raft.IsLeader() {
								return s.write(n)
							}
						}
						return ErrNotLeader
					}); err != nil {
						t.Fatalf("write %d: %v", n, err)
					}
				}
				for _, s := range servers {
					if err := waitUntil(func() error {
						if got := s.lastWrite(); got != n {
							return fmt.Errorf("it has write %d", got)
						}
						return nil
					}); err != nil {
						t.Fatalf("%s never gets write %d: %v", s.id, n, err)
					}
				}
			}
			toDisk := func(servers ...*testServer) {
				t.Helper()
				for _, s := range servers {
					if err := s.log.Raw().Flush(); err != nil {
						t.Fatal(err)
					}
				}
			}
			two, third := all[:2], all[2]
			for round := range 4 {
				write(all, 5)
				toDisk(all...)
				before := third.raft.Term()
				if err := waitUntil(func() error { // one attempt can fail on a slow computer
					for i, s := range all {
						if s.raft.IsLeader() && s.raft.Term() == before {
							next := all[(i+1)%len(all)]
							_ = s.raft.TransferLeadership(next.id, addrs[next.id], time.Second)
						}
					}
					if third.raft.Term() == before {
						return errors.New("there is no new term yet")
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				write(all, 10)
				if third.raft.Term() == before {
					t.Fatal("there is no new term")
				}
				toDisk(third)

				third.line.cut(true)
				for _, s := range two {
					s.disk.SetIgnoreSyncs(true)
				}
				for _, s := range two {
					s.stop()
					s.disk.ResetToSyncedState()
					s.disk.SetIgnoreSyncs(false)
				}
				if stops {
					third.stop()
				}
				for _, s := range two {
					s.start(nil)
				}
				write(two, 20) // so many that the third gets some that Raft did not apply there yet
				if stops {
					third.start(nil)
				} else {
					third.line.cut(false)
				}
				write(all, 1)
				for _, s := range all {
					checkTestRows(t, fmt.Sprintf("round %d: %s", round, s.id), s.contents())
					if got, want := s.contents(), all[0].contents(); !maps.Equal(got, want) {
						t.Fatalf("round %d: %s and %s are not the same", round, s.id, all[0].id)
					}
				}
			}
		})
	}
}

// TestLongEndIsLost crashes two of three voters, which lose many entries. The third has
// applied these, and gets the lead with the short log of the others. Raft does not answer
// for new entries until the log is as long as before.
func TestLongEndIsLost(t *testing.T) {
	t.Parallel()
	// The two voters lose the long end only if no leader changes while it is written: with a new vote their logs
	// wait for the disk, and a crash takes nothing. On a slow computer a leader does change now and then, and
	// there is nothing to test.
	for range 5 {
		if longEndIsLost(t) {
			return
		}
	}
	t.Fatal("no two voters ever lost the long end of their logs")
}

// longEndIsLost returns false if the voters lost nothing, so that the test has to begin again.
func longEndIsLost(t *testing.T) bool {
	const lost = 8000
	addrs := freeAddrs(t, 3)
	all := make([]*testServer, len(addrs))
	for i := range all {
		all[i] = &testServer{t: t, id: fmt.Sprintf("n%d", i), dir: t.TempDir(), addrs: addrs}
		all[i].start(nil)
	}
	defer func() {
		for _, s := range all {
			s.stop()
		}
	}()
	two, third := all[:2], all[2]
	onLeader := func(servers []*testServer, what string, do func(s *testServer) error) {
		t.Helper()
		if err := waitUntil(func() error {
			for _, s := range servers {
				if s.raft.IsLeader() {
					return do(s)
				}
			}
			return ErrNotLeader
		}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	n := uint64(0)
	write := func(servers []*testServer) {
		t.Helper()
		n++
		onLeader(servers, fmt.Sprintf("write %d", n), func(s *testServer) error { return s.write(n) })
		for _, s := range servers {
			if err := waitUntil(func() error {
				if got := s.lastWrite(); got != n {
					return fmt.Errorf("it has write %d", got)
				}
				return nil
			}); err != nil {
				t.Fatalf("%s never gets write %d: %v", s.id, n, err)
			}
		}
	}
	write(all)
	dirs := map[*testServer]string{}
	for _, s := range two {
		dirs[s] = t.TempDir()
		s.copyFiles(filesOfStore, dirs[s])
		s.copyFiles(filesOfLog, dirs[s])
	}
	onLeader(all, "many entries", func(s *testServer) error {
		for range lost {
			s.raft.raft.Apply(nil, time.Minute)
		}
		return nil
	})
	write(all)

	third.line.cut(true)
	for _, s := range two {
		s.crash(dirs[s])
	}
	for _, s := range two {
		s.start(nil)
	}
	write(two)
	third.line.cut(false)
	begin := time.Now()
	// The leader hands the lead over as the servers do it: once it has heard that the third has its log. The
	// call of the library alone reports success also if the leader stops leading for another reason before
	// that, as on a slow computer. The third then still has the long end, and nobody votes for it.
	if err := waitUntil(func() error {
		for _, s := range two {
			if s.raft.IsLeader() {
				_ = s.raft.TransferLeadership(third.id, addrs[third.id], time.Second)
			}
		}
		if third.raft.raft.State() != hraft.Leader {
			return errors.New("it does not lead yet")
		}
		return nil
	}); err != nil {
		t.Fatalf("move the lead to %s: %v", third.id, err)
	}
	moved := time.Now()
	// It began to lead with a log that had lost the long end: the entries in the middle of that are gone, or are
	// some without effect that the node has put in their place. The end of the log does not show that any more,
	// because Raft goes on after the last entry that it has applied.
	middle, entry := third.raft.raft.AppliedIndex()-lost/2, hraft.Log{}
	if err := newLogStore(third.log.Raw(), nil).GetLog(middle, &entry); !errors.Is(err, hraft.ErrLogNotFound) && (err != nil || entry.Type != hraft.LogNoop) {
		t.Logf("%s still has entry %d of the long end, of type %v and term %d, error %v: the others have not lost it", third.id, middle, entry.Type, entry.Term, err)
		return false
	}
	write(all)
	if took := time.Since(moved); took > 5*time.Second {
		t.Errorf("the first write of the new leader takes %s", took)
	}
	t.Logf("the move takes %s, and the first write %s", moved.Sub(begin), time.Since(moved))
	for _, s := range all {
		checkTestRows(t, s.id, s.contents())
		if got, want := s.contents(), all[0].contents(); !maps.Equal(got, want) {
			t.Errorf("%s and %s are not the same", s.id, all[0].id)
		}
	}
	return true
}

// TestKilledVoters kills some of three voters, or all. A write must survive if a majority
// of the logs still has it. Afterwards, all the stores must be the same, also those that
// have applied writes that are lost, and also if nobody writes any more. A voter that goes
// on alone does not always reach the others at once: then they decide without it what is
// lost, and it may have to lead them right after that. Half of the clusters keep only the
// end of the log after a snapshot, so a voter that was away gets the snapshot of another one.
// A voter whose store has lost writes, and begins again, can be killed once more before it is
// done. If a snapshot has lost writes, and the log before it is gone, then a voter needs the rows
// of another one. Somebody reads all the stores all the time.
func TestKilledVoters(t *testing.T) {
	var again atomic.Int32
	seeds := random.Seeds(4)
	t.Cleanup(func() {
		if len(seeds) >= 20 && again.Load() == 0 { // that happens with every other seed
			t.Error("no voter was killed while its store began again")
		}
	})
	for _, seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 3))
			addrs := freeAddrs(t, 3)
			all := make([]*testServer, len(addrs))
			trailing := uint64(0)
			if seed%2 == 1 {
				trailing = 100 // more than a crash takes: Raft relies on that
			}
			for i := range all {
				all[i] = &testServer{t: t, id: fmt.Sprintf("n%d", i), dir: t.TempDir(), addrs: addrs, trailing: trailing}
				all[i].start(nil)
			}
			defer func() {
				for _, s := range all {
					s.stop()
				}
			}()
			n, sure := uint64(0), uint64(0)
			write := func(what string) {
				t.Helper()
				n++
				if err := waitUntil(func() error {
					err := errors.New("no leader")
					for _, s := range all {
						if s.raft != nil && s.raft.IsLeader() {
							if sure > 0 { // the first write since the crash
								if _, err := s.store.LeadTerm(); err != nil {
									return err
								}
								if got := s.lastWrite(); got < sure {
									t.Fatalf("%s: %s leads with %d writes, but a majority has %d", what, s.id, got, sure)
								}
								sure = 0
							}
							err = s.write(n)
						}
					}
					return err
				}); err != nil {
					for _, s := range all {
						if s.raft != nil {
							t.Log(s.state())
						}
					}
					t.Fatalf("%s: write %d: %v", what, n, err)
				}
			}
			has := func(s *testServer, what string, n uint64) {
				t.Helper()
				if err := waitUntil(func() error {
					if got := s.lastWrite(); got != n {
						return fmt.Errorf("it has write %d", got)
					}
					return nil
				}); err != nil {
					t.Fatalf("%s: %s never gets write %d: %v", what, s.id, n, err)
				}
			}
			for life := range 8 {
				what := fmt.Sprintf("life %d", life)
				// More writes than a crash takes, so that every index of the log is used again.
				const writes = 90
				first := n
				killed := all[:0:0]
				for _, i := range rng.Perm(len(all))[:1+rng.IntN(len(all))] {
					killed = append(killed, all[i])
				}
				type moment struct {
					s     *testServer
					files string
				}
				moments, dirs := map[uint64][]moment{}, map[*testServer]string{}
				least := map[*testServer]uint64{} // what a store has at the start, unless it is lost
				for _, s := range all {
					least[s] = first + writes
				}
				logs := []uint64{} // the last write of each log
				for range len(all) - len(killed) {
					logs = append(logs, first+writes)
				}
				for _, s := range killed {
					dirs[s] = t.TempDir()
					logged, stored := first+writes-rng.Uint64N(60), first+writes-rng.Uint64N(60)
					moments[logged] = append(moments[logged], moment{s, filesOfLog})
					moments[stored] = append(moments[stored], moment{s, filesOfStore})
					logs = append(logs, logged)
					least[s] = stored
					t.Logf("%s, %d writes: %s is killed; its log keeps %d of them, its store %d", what, first+writes, s.id, logged, stored)
				}
				slices.Sort(logs)
				snapshot := first + 1 + rng.Uint64N(2*writes) // if there are so many
				for n < first+writes {
					write(what)
					for _, m := range moments[n] {
						has(m.s, what, n)
						m.s.copyFiles(m.files, dirs[m.s])
					}
					if n == snapshot {
						s := all[rng.IntN(len(all))]
						has(s, what, n)
						s.takeSnapshot()
						t.Logf("%s: snapshot on %s after write %d", what, s.id, n)
					}
				}
				for _, s := range all {
					has(s, what, n)
					checkTestRows(t, what+" on "+s.id, s.contents())
					if got, want := s.contents(), all[0].contents(); !maps.Equal(got, want) {
						t.Errorf("%s: %s and %s are not the same", what, s.id, all[0].id)
					}
				}
				if t.Failed() {
					return
				}

				for _, s := range all {
					s.readNoMore()
					least[s] = min(least[s], logs[1])
				}
				for _, s := range killed {
					s.crash(dirs[s])
				}
				if sure = logs[1]; len(killed) == 1 && rng.IntN(2) == 0 {
					more := 1 + rng.IntN(20) // the others go on
					more += int(trailing)
					for range more {
						write(what)
					}
					for _, s := range all {
						if s.raft != nil {
							has(s, what, n)
							s.takeSnapshot()
						}
					}
					sure = n
					t.Logf("%s: the others go on up to write %d, and take snapshots", what, n)
				}
				var away *testServer
				if len(killed) == 2 && rng.IntN(2) == 0 {
					away = all[slices.IndexFunc(all, func(s *testServer) bool { return !slices.Contains(killed, s) })]
					away.line.cut(true)
				}
				var copying sync.Mutex
				caught := map[*testServer]chan string{} // nil if it is too late
				for _, s := range killed {
					files, step, early := make(chan string, 1), 1+rng.IntN(20), rng.IntN(2) == 0
					caught[s] = files
					s.midway = func() {
						copying.Lock()
						defer copying.Unlock()
						if step--; step == 0 && caught != nil {
							dir := t.TempDir()
							if early {
								s.copyFiles(filesOfLog, dir)
							}
							s.copyFiles(filesOfStore, dir)
							if !early {
								s.copyFiles(filesOfLog, dir)
							}
							files <- dir
						}
					}
					s.start(nil)
				}
				for _, s := range all {
					s.read(what, least[s])
				}
				for until := time.Now().Add(300 * time.Millisecond); time.Now().Before(until); time.Sleep(time.Millisecond) {
					for _, s := range killed {
						select {
						case dir := <-caught[s]:
							s.crash(dir)
							s.midway = nil
							s.start(nil)
							s.read(what+", killed again", least[s])
							again.Add(1)
							t.Logf("%s: %s is killed again, while its store began again", what, s.id)
						default:
						}
					}
				}
				copying.Lock()
				caught = nil
				copying.Unlock()
				if away != nil {
					for range 1 + rng.IntN(40) {
						write(what + ", without " + away.id)
					}
					t.Logf("%s: %s hears of nothing up to write %d", what, away.id, n)
					away.line.cut(false)
					if rng.IntN(2) == 0 {
						// The lead is offered to the node that was away, as the servers do it: once the leader has heard
						// that the node has its log. It need not come to that, for instance if the node waits for rows.
						// The call of the library alone begins at once. If the leader reaches the node late, and loses
						// the lead meanwhile, it refuses all writes for good when it leads again.
						for until := time.Now().Add(5 * time.Second); !away.raft.IsLeader() && time.Now().Before(until); time.Sleep(5 * time.Millisecond) {
							for _, s := range all {
								if s != away && s.raft.IsLeader() {
									_ = s.raft.TransferLeadership(away.id, addrs[away.id], time.Second)
								}
							}
						}
						write(what + ", after the lead was offered to " + away.id)
					}
				}
				if rng.IntN(2) == 0 {
					continue
				}
				if err := waitUntil(func() error {
					for _, s := range all {
						if got, want := s.contents(), all[0].contents(); !maps.Equal(got, want) {
							return fmt.Errorf("%s has write %d, and %s has write %d", s.id, got["last"], all[0].id, want["last"])
						}
					}
					return nil
				}); err != nil {
					for _, s := range all {
						t.Log(s.state())
					}
					t.Fatalf("%s: without more writes, the stores stay different: %v", what, err)
				}
			}
		})
	}
}
