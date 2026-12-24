package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/record"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/testutil/random"
)

// A crashingStore can lose its last batches.
type crashingStore struct {
	*pebbledb.DB
	fs *vfs.MemFS
}

// openCrashing returns a store that has got some batches.
func openCrashing(t *testing.T, batches [][]byte) crashingStore {
	t.Helper()
	fs := vfs.NewMem()
	store, err := pebbledb.Open("store", &pebbledb.Options{FS: fs, DisableAutomaticCompactions: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, repr := range batches {
		b := store.NewBatch()
		if err := errors.Join(b.SetRepr(bytes.Clone(repr)), b.Commit(pebbledb.NoSync), b.Close()); err != nil {
			t.Fatal(err)
		}
	}
	return crashingStore{store, fs}
}

// close returns the batches that the store got.
func (s crashingStore) close(t *testing.T) (batches [][]byte) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	const name = "store/000002.log" // it does not fill the first one
	file, err := s.fs.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	for from := record.NewReader(file, 2); ; {
		next, err := from.Next()
		if errors.Is(err, io.EOF) {
			return batches
		}
		var repr []byte
		if err == nil {
			repr, err = io.ReadAll(next)
		}
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, repr)
	}
}

func copyOf(t *testing.T, from *pebbledb.DB) *pebbledb.DB {
	t.Helper()
	to := openMemPebble(t)
	it, err := from.NewIter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	for ok := it.First(); ok; ok = it.Next() {
		if err := to.Set(it.Key(), it.Value(), pebbledb.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	return to
}

// A state is what an entry of a log makes of a store.
type state struct {
	place
	rows map[string]uint64
}

// states returns the states of the log, one after the other.
func (r *replica) states() (all []state) {
	r.t.Helper()
	last, err := r.logs.LastIndex()
	if err != nil {
		r.t.Fatal(err)
	}
	now, entry := map[string]uint64{}, hraft.Log{}
	for i := uint64(1); ; i++ {
		all = append(all, state{placeOf(&entry), maps.Clone(now)})
		if i > last {
			return all
		}
		if err := r.logs.GetLog(i, &entry); err != nil {
			r.t.Fatal(err)
		}
		if entry.Type != hraft.LogCommand {
			continue
		}
		for sets, _ := pebbledb.ReadBatch(entry.Data); ; {
			_, key, value, ok, err := sets.Next()
			if err != nil {
				r.t.Fatal(err)
			}
			if !ok {
				break
			}
			now[strings.TrimPrefix(string(key), testRows)] = binary.BigEndian.Uint64(value)
		}
	}
}

// lastPlace returns the last place where a store was that got these batches.
func lastPlace(t *testing.T, batches [][]byte) (last place) {
	t.Helper()
	store := openCrashing(t, nil)
	defer store.Close()
	for _, repr := range batches {
		b := store.NewBatch()
		if err := errors.Join(b.SetRepr(bytes.Clone(repr)), b.Commit(pebbledb.NoSync), b.Close()); err != nil {
			t.Fatal(err)
		}
		m, err := readMark(store.DB)
		if err != nil {
			t.Fatal(err)
		}
		if now := m.last(); !m.lacks && now.after(last) {
			last = now
		}
	}
	return last
}

// TestCrashWhileTheStoreBeginsAgain crashes a node at every moment while its store begins
// again, and lets the log lose its end again, too. The store then lacks rows that are old:
// after its next start, the node must not answer without them, unless they are lost. It can
// crash once more before it has them.
func TestCrashWhileTheStoreBeginsAgain(t *testing.T) {
	cases, refused := 0, 0
	for _, snapshots := range []string{"no snapshot", "a snapshot", "a snapshot, and one of the lost end"} {
		store := openCrashing(t, nil)
		r := &replica{t: t, store: store.DB, log: openMemPebble(t), snaps: &testSnapshots{raw: map[string][]byte{}}}
		r.start()
		r.writes(1, 10, 1, 0)
		r.commit(4)
		if snapshots != "no snapshot" {
			r.snapshot(4, 1)
		}
		r.commit(9)
		if snapshots == "a snapshot, and one of the lost end" {
			r.snapshot(9, 1)
		}
		r.commit(10)
		lost := r.states()
		r.crash(6)
		r.start()
		r.writes(7, 9, 2, 100)
		r.settle(9)
		r.wantSaid("begins again")
		r.wantSettled(true)
		batches := store.close(t)

		for got := 10; got <= len(batches); got++ {
			for last := uint64(3); last <= 9; last++ {
				for _, others := range []string{"send the same", "send others", "send nothing"} {
					if cases++; !random.Case(cases, 3) {
						continue
					}
					name := fmt.Sprintf("%s/%d of %d batches/the log up to %d/the others %s", snapshots, got, len(batches), last, others)
					t.Run(name, func(t *testing.T) {
						rng := rand.New(rand.NewPCG(random.Seed(), uint64(got)<<16|last<<8|uint64(len(others))))
						histories := slices.Concat(lost, r.states())
						from, others, last, batches := r, others, last, batches[:got]
						for life, crashes := range []bool{true, false} {
							least := lastPlace(t, batches) // a reader must not see anything from before it
							store := openCrashing(t, batches)
							x := &replica{t: t, store: store.DB, log: copyOf(t, from.log), snaps: r.snaps}
							x.crash(last)
							goesOn, steps := x.start(), rng.IntN(20)
							term := uint64(3 + 2*life) // of a new leader
							check := func(when string) bool {
								t.Helper()
								if steps--; x.loading {
									refused++
									return !crashes || steps > 0
								}
								now := testContents(t, x.store)
								if !slices.ContainsFunc(slices.Concat(histories, x.states()), func(s state) bool { return !least.after(s.place) && maps.Equal(s.rows, now) }) {
									t.Errorf("life %d, %s: a reader sees %v; the store was at %v, and the log ended with %d (goes on: %v)", life, when, now, least, last, goesOn)
								}
								return !crashes || steps > 0
							}
							next := last + 1
							alive := check("after the start")
							for ; alive && next <= 12 && others != "send nothing"; next++ {
								if found, err := from.fsm.history.get(next, &hraft.Log{}); err != nil {
									t.Fatal(err)
								} else if found && others == "send the same" {
									x.copyEntry(from, next)
								} else {
									others = "send others"
									x.writes(next, next, term, 100*(term-1))
								}
								x.settle(max(next-1, x.passed)) // Raft does not go back behind its snapshot
								alive = check(fmt.Sprintf("with entry %d", next))
								x.commit(next)
								alive = check(fmt.Sprintf("after entry %d", next)) && alive
							}
							if alive {
								x.noop(next, term+1)
								x.settle(max(next, x.passed))
								x.commit(next)
								check("after all")
								if x.loading {
									t.Error("the store refuses reads")
								}
								newest, _ := x.fsm.history.newest()
								x.wantSettled(next >= newest.Index)
								if got, want := testContents(t, x.store), x.states()[next].rows; !maps.Equal(got, want) {
									t.Errorf("the store has %v, want %v", got, want)
								}
								if m, err := readMark(x.store); err != nil || m.lacks {
									t.Errorf("the store has the mark %+v (%v)", m, err)
								}
							}
							if !crashes || t.Failed() {
								_ = x.store.Close()
								return
							}
							end, err := x.logs.LastIndex()
							if err != nil {
								t.Fatal(err)
							}
							all := store.close(t)
							batches = all[:len(batches)+rng.IntN(len(all)-len(batches)+1)]
							histories = append(histories, x.states()...)
							last = rng.Uint64N(end + 1)
							from, others = x, []string{"send the same", "send others", "send nothing"}[rng.IntN(3)]
						}
					})
				}
			}
		}
	}
	if refused == 0 {
		t.Error("no read was refused")
	}
}

// copyEntry appends an entry that another log has.
func (r *replica) copyEntry(from *replica, index uint64) {
	r.t.Helper()
	var entry hraft.Log
	if err := errors.Join(from.logs.GetLog(index, &entry), r.logs.StoreLog(&entry)); err != nil {
		r.t.Fatal(err)
	}
}
