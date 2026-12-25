package pebble

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/core/index"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// testIndex is a RowIndex that has whole rows. It checks that each change replaces the
// row that it has.
type testIndex struct {
	t        *testing.T
	unwanted atomic.Bool
	each     func() error // called before each row

	mu              sync.Mutex
	rows            map[string]types.Item
	resets, changes int
	closed          bool
}

func rowName(row types.Item) string { return row["id"].S + row["orderKey"].S + "/" + row["seq"].S }

func showRow(row types.Item) string {
	if row == nil {
		return "none"
	}
	var attrs []string
	for _, name := range slices.Sorted(maps.Keys(row)) {
		attrs = append(attrs, name+"="+row[name].S+row[name].N)
	}
	return strings.Join(attrs, ",")
}

func (x *testIndex) before() error {
	if x.each != nil {
		return x.each()
	}
	return nil
}

// Reset takes the rows away first, and gets the others one by one.
func (x *testIndex) Reset(rows iter.Seq[types.Item]) error {
	x.mu.Lock()
	x.rows = map[string]types.Item{}
	x.resets++
	x.mu.Unlock()
	for row := range rows {
		if err := x.before(); err != nil {
			return err
		}
		x.mu.Lock()
		x.rows[rowName(row)] = row
		x.mu.Unlock()
	}
	return nil
}

func (x *testIndex) Change(before, after types.Item) {
	if err := x.before(); err != nil {
		x.t.Error(err)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.changes++
	name := rowName(before)
	if before == nil {
		name = rowName(after)
	}
	if got, want := showRow(x.rows[name]), showRow(before); got != want {
		x.t.Errorf("%s changes from %s, but the index has %s", name, want, got)
	}
	if after == nil {
		delete(x.rows, name)
	} else {
		x.rows[name] = after
	}
}

func (x *testIndex) Wanted() bool { return !x.unwanted.Load() }

func (x *testIndex) Close() {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		x.t.Error("the index is closed twice")
	}
	x.rows, x.closed = nil, true
}

func (x *testIndex) counts() (resets, changes int) {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.resets, x.changes
}

func rowIndexOf(table string) index.Descriptor {
	return index.Descriptor{Table: table, Name: "ix", PluginName: "test"}
}

func named(name string) func(index.Descriptor) bool {
	return func(desc index.Descriptor) bool { return desc.Name == name }
}

// testIndexes makes one testIndex after another.
type testIndexes struct {
	t    *testing.T
	each func() error
	mu   sync.Mutex
	made []*testIndex
}

func (m *testIndexes) open() (RowIndex, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	x := &testIndex{t: m.t, each: m.each}
	m.made = append(m.made, x)
	return x, nil
}

func (m *testIndexes) last() *testIndex {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.made[len(m.made)-1]
}

var idAndSeq = types.KeySchema{PK: "id", SK: "seq"}

func (m *testIndexes) query(r PartReader, desc index.Descriptor) (rows []string, err error) {
	err = r.QueryIndex(context.Background(), idAndSeq, desc, m.open, func(x RowIndex, readable func(types.Item) bool) error {
		have := x.(*testIndex)
		have.mu.Lock()
		defer have.mu.Unlock()
		rows = nil
		for _, row := range have.rows {
			if readable(row) {
				rows = append(rows, showRow(row))
			}
		}
		return nil
	})
	slices.Sort(rows)
	return rows, err
}

func encoded(t *testing.T, row types.Item) []byte {
	t.Helper()
	raw, err := storage.EncodeItem(row)
	requireLockTestSuccess(t, err)
	return raw
}

func storedRows(t *testing.T, db *DB, table string) (rows []string) {
	t.Helper()
	it, err := db.Iter(storage.PrefixPrimaryAll(table))
	requireLockTestSuccess(t, err)
	defer it.Close()
	for ok := it.First(); ok; ok = it.Next() {
		row, err := storage.DecodeItem(it.Value())
		requireLockTestSuccess(t, err)
		rows = append(rows, showRow(row))
	}
	requireLockTestSuccess(t, it.Error())
	slices.Sort(rows)
	return rows
}

func (m *testIndexes) check(what string, db *DB, desc index.Descriptor) {
	m.t.Helper()
	got, err := m.query(db.Owned(), desc)
	if err != nil {
		m.t.Fatalf("%s: %v", what, err)
	}
	if want := storedRows(m.t, db, desc.Table); !slices.Equal(got, want) {
		m.t.Fatalf("%s: the index has\n%s\nand the table\n%s", what, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Whatever writes a row, the next query of the index finds it, on the node that writes
// and on a replica.
func TestIndexHasEveryWrite(t *testing.T) {
	ctx := context.Background()
	for _, class := range []string{types.StorageClassDisk, types.StorageClassMemory} {
		for _, kind := range []string{"alone", "leader", "replica"} {
			t.Run(class+"/"+kind, func(t *testing.T) {
				td := movableTable("rows", class)
				db := openChangeLogTestDB(t)
				seen := db // where the index is
				switch kind {
				case "leader":
					lead(db, 1)
				case "replica":
					seen = openChangeLogTestDB(t)
					lead(db, 1).also = seen
				}
				made := &testIndexes{t: t}
				desc := rowIndexOf(td.Name)
				made.check("empty", seen, desc)
				ids := []string{idIn(false, 0), idIn(true, 0), idIn(false, 5)}
				step := func(what string, err error) {
					t.Helper()
					if err != nil && !errors.Is(err, storage.ErrConditionFailed) {
						t.Fatalf("%s: %v", what, err)
					}
					made.check(what, seen, desc)
				}
				for _, op := range ownedOps() {
					if !op.write {
						continue
					}
					for _, id := range ids {
						step("put before "+op.name, db.PutItemWith(td, movableRow(id, 0, 1), PutOptions{}))
						step(op.name, op.run(db, td, id))
						step(op.name+" again", op.run(db, td, id))
					}
				}
				if resets, changes := made.last().counts(); resets != 1 || changes < 40 {
					t.Errorf("%d resets and %d changes, want one reset", resets, changes)
				}

				moved := MovedTable{TableDescriptor: td}
				other := openChangeLogTestDB(t)
				for i := range 50 {
					requireLockTestSuccess(t, other.PutItemWith(td, movableRow(idIn(true, i), i%3, 7), PutOptions{}))
				}
				_, _, err := db.CopyRange(ctx, other, moved, upperHalf)
				step("copy of a range", err)
				_, err = db.DropRange(ctx, moved, upperHalf)
				step("drop of a range", err)
				expired := movableRow(ids[0], 1, 1)
				expired["exp"] = streamN("5")
				step("put of an expired row", db.PutItemWith(td, expired, PutOptions{}))
				step("sweep", NewReaper(db, tableList{td}, nil, ReaperConfig{}).Tick(ctx))
				if len(storedRows(t, db, td.Name)) == 0 {
					t.Error("the sweep has left no row")
				}
				step("drop of the table", db.DeleteTableData(td.Name))
				step("put after that", db.PutItemWith(td, movableRow(ids[0], 1, 1), PutOptions{}))
				neighbour := movableTable("rows2", class)
				step("put in another table", db.PutItemWith(neighbour, movableRow(ids[0], 1, 1), PutOptions{}))
				before, _ := made.last().counts()
				step("drop of another table", db.DeleteTableData(neighbour.Name))
				if after, _ := made.last().counts(); after != before {
					t.Error("the drop of another table resets the index")
				}
				seen.StoreReplacing()
				requireLockTestSuccess(t, seen.db.Set(storage.KeyPrimary(td.Name, []byte("raw"), nil), encoded(t, movableRow("raw", 0, 1)), pebbledb.NoSync))
				if _, err := made.query(seen.Owned(), desc); !errors.Is(err, ErrLoading) {
					t.Errorf("query during a snapshot: %v", err)
				}
				step("snapshot", seen.StoreReplaced())
			})
		}
	}
}

// A commit can be at any point when a query runs, or when the index comes.
func TestIndexDuringACommit(t *testing.T) {
	put := func(db *DB, id, v string) *pebbledb.Batch {
		b := db.Batch()
		row := types.Item{"id": streamS(id), "seq": streamS("1"), "v": streamS(v)}
		requireLockTestSuccess(t, b.Set(storage.KeyPrimary("rows", []byte(id), []byte("1")), encoded(t, row), nil))
		return b
	}
	empty := func(db *DB, _, _ string) *pebbledb.Batch {
		b := db.Batch()
		lower, upper := storage.PrefixTable("rows")
		requireLockTestSuccess(t, b.DeleteRange(lower, upper, nil))
		return b
	}
	steps := []string{"begin", "commit", "end"}
	for name, batch := range map[string]func(*DB, string, string) *pebbledb.Batch{"row": put, "all rows": empty} {
		for _, others := range []bool{false, true} { // the store has another index
			for i := range 4 * 8 {
				comes, asks := i/8, i%8 // the step before which the index comes, and those before which a query runs
				t.Run(fmt.Sprintf("%s/others %v/comes %d, asks %03b", name, others, comes, asks), func(t *testing.T) {
					db := openChangeLogTestDB(t)
					made := &testIndexes{t: t}
					desc := rowIndexOf("rows")
					if others {
						requireLockTestSuccess(t, db.FollowIndex(rowIndexOf("others"), (&testIndexes{t: t}).open))
					}
					first := put(db, "a", "1")
					requireLockTestSuccess(t, db.CommitBatch(first))
					requireLockTestSuccess(t, first.Close())
					b := batch(db, "a", "2")
					defer b.Close()
					repr := slices.Clone(b.Repr())
					var c *indexedCommit
					for i, step := range steps {
						if i == comes {
							requireLockTestSuccess(t, db.FollowIndex(desc, made.open))
						}
						if i >= comes && asks>>i&1 == 1 {
							made.check("before "+step, db, desc)
						}
						switch step {
						case "begin":
							c = db.indexes.begin(repr)
						case "commit":
							requireLockTestSuccess(t, b.Commit(pebbledb.NoSync))
						case "end":
							db.indexes.end(c, repr)
						}
					}
					made.check("at the end", db, desc)
					made.check("again", db, desc)
					if n := len(db.indexes.commits); n != 0 || db.indexes.blind.Load() != 0 {
						t.Errorf("%d commits and %d blind ones left", n, db.indexes.blind.Load())
					}
				})
			}
		}
	}
}

// Queries of all rows, of a part, and of an index that comes and goes run next to writers.
// Each finds what was written before it, and no more than what is being written.
func TestIndexDuringWrites(t *testing.T) {
	for _, kind := range []string{"alone", "leader", "replica"} {
		t.Run(kind, func(t *testing.T) {
			db := openChangeLogTestDB(t)
			db.indexes.check = 5 * time.Millisecond
			seen := db
			switch kind {
			case "leader":
				lead(db, 1)
			case "replica":
				seen = openChangeLogTestDB(t)
				lead(db, 1).also = seen
			}
			td := types.TableDescriptor{Name: "rows", KeySchema: idAndSeq}
			const writers, rows = 6, 20
			var acked, begun [writers][rows]atomic.Int64
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			var wg sync.WaitGroup
			var writes, queries atomic.Int64
			for w := range writers {
				wg.Go(func() {
					r := rand.New(rand.NewPCG(uint64(w), 1))
					for v := int64(1); ctx.Err() == nil; v++ {
						n := 1 + r.IntN(4)
						var ops []BatchOp
						var picked []int
						for _, i := range r.Perm(rows)[:n] {
							begun[w][i].Store(v)
							picked = append(picked, i)
							ops = append(ops, BatchOp{Op: BatchOpPut, Item: types.Item{
								"id": streamS(fmt.Sprintf("w%d-%d", w, i)), "seq": streamS("1"), "v": streamN(fmt.Sprint(v)),
							}})
						}
						if err := db.BatchWriteItem(td, ops); err != nil {
							t.Error(err)
							return
						}
						for _, i := range picked {
							acked[w][i].Store(v)
						}
						writes.Add(int64(n))
					}
				})
			}
			made := &testIndexes{t: t}
			for reader := range 3 {
				wg.Go(func() {
					desc := rowIndexOf(td.Name)
					desc.Name = fmt.Sprintf("ix%d", reader)
					for i := 0; ctx.Err() == nil; i++ {
						if reader == 2 && i%20 == 19 {
							seen.DropIndexes(named(desc.Name))
						}
						if reader == 1 && i%50 == 49 {
							seen.ResetIndex(td.Name, desc.Name)
						}
						var least [writers][rows]int64
						for w := range writers {
							for i := range rows {
								least[w][i] = acked[w][i].Load()
							}
						}
						part := seen.Owned()
						lower := reader == 1
						if lower {
							part = seen.Part(Part{Ranges: []placement.TokenRange{{End: 1 << 63}}})
						}
						got := map[string]int64{}
						err := part.QueryIndex(ctx, td.KeySchema, desc, made.open, func(x RowIndex, readable func(types.Item) bool) error {
							have := x.(*testIndex)
							have.mu.Lock()
							defer have.mu.Unlock()
							clear(got)
							for _, row := range have.rows {
								if readable(row) {
									var v int64
									_, _ = fmt.Sscan(row["v"].N, &v)
									got[row["id"].S] = v
								}
							}
							return nil
						})
						if err != nil {
							if ctx.Err() == nil {
								t.Error(err)
							}
							return
						}
						for w := range writers {
							for i := range rows {
								id := fmt.Sprintf("w%d-%d", w, i)
								v, most := got[id], begun[w][i].Load()
								if lower && upperHalf.Contains(storage.TokenForPK([]byte(id))) {
									most, least[w][i] = 0, 0
								}
								if v < least[w][i] || v > most {
									t.Errorf("reader %d: %s has version %d, want %d to %d", reader, id, v, least[w][i], most)
								}
							}
						}
						queries.Add(1)
					}
				})
			}
			wg.Wait()
			made.check("at the end", seen, rowIndexOf(td.Name))
			t.Logf("%d rows written, %d queries", writes.Load(), queries.Load())
			for _, x := range *seen.indexes.list.Load() {
				// Twice if it came during a commit, or as often as somebody asks until that is over.
				if resets, _ := x.index.(*testIndex).counts(); x.desc.Name == "ix0" && resets > 2 && int64(resets) > queries.Load()/10 {
					t.Errorf("the index read the whole table %d times", resets)
				}
			}
		})
	}
}

// A new or a changed descriptor gets a new index, and one that nobody wants goes away.
func TestIndexesComeAndGo(t *testing.T) {
	db := openChangeLogTestDB(t)
	db.indexes.check = 5 * time.Millisecond
	td := types.TableDescriptor{Name: "rows", KeySchema: idAndSeq}
	requireLockTestSuccess(t, db.PutItemWith(td, movableRow("a", 0, 1), PutOptions{}))
	made := &testIndexes{t: t}
	gone := func(x *testIndex) {
		t.Helper()
		for range 2000 {
			x.mu.Lock()
			closed := x.closed
			x.mu.Unlock()
			if closed {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("the index is still open")
	}

	desc := rowIndexOf(td.Name)
	made.check("first", db, desc)
	first := made.last()
	made.check("the same", db, desc)
	changed := desc
	changed.PluginConfig = []byte(`{}`)
	made.check("changed", db, changed)
	second := made.last()
	if first == second {
		t.Fatal("a changed descriptor uses the old index")
	}
	gone(first)

	second.unwanted.Store(true)
	gone(second)
	if db.indexes.list.Load() != nil {
		t.Error("an index that nobody wants is still there")
	}
	made.check("wanted again", db, changed)
	third := made.last()
	db.DropIndexes(named("other"))
	runs, rows := 0, 0
	requireLockTestSuccess(t, db.Owned().QueryIndex(context.Background(), idAndSeq, changed, made.open, func(x RowIndex, _ func(types.Item) bool) error {
		if runs++; runs == 1 {
			db.DropIndexes(named(desc.Name))
			gone(third)
		}
		have := x.(*testIndex)
		have.mu.Lock()
		defer have.mu.Unlock()
		rows = len(have.rows)
		return nil
	}))
	if runs != 2 || rows != 1 {
		t.Errorf("a query of an index that is dropped meanwhile finds %d rows in %d runs, want 1 in 2", rows, runs)
	}
	db.DropIndexes(named(desc.Name))
	db.DropIndexes(named(desc.Name))
	if len(made.made) != 4 {
		t.Errorf("%d indexes, want 4", len(made.made))
	}

	failed := errors.New("no such plugin")
	noIndex := func() (RowIndex, error) { return nil, failed }
	if err := db.FollowIndex(desc, noIndex); !errors.Is(err, failed) {
		t.Errorf("index that does not open: %v", err)
	}
	if err := db.Owned().QueryIndex(context.Background(), idAndSeq, desc, noIndex, nil); !errors.Is(err, failed) {
		t.Errorf("query of an index that does not open: %v", err)
	}
}

// An index of a table without writes does not keep an old snapshot.
func TestIndexRenewsItsSnapshot(t *testing.T) {
	db := openChangeLogTestDB(t)
	db.indexes.check = 5 * time.Millisecond
	made := &testIndexes{t: t}
	desc := rowIndexOf("rows")
	made.check("empty", db, desc)
	table := (*db.indexes.list.Load())[0]
	current := func() *pebbledb.Snapshot {
		table.turn <- struct{}{}
		defer func() { <-table.turn }()
		return table.at
	}
	first := current()
	for start := time.Now(); current() == first; time.Sleep(time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatal("the index still has its first snapshot")
		}
	}
	if resets, changes := made.last().counts(); resets != 1 || changes != 0 {
		t.Errorf("%d resets and %d changes, want one reset", resets, changes)
	}
}

// A query fails if the index cannot read the table, and the next one tries again.
func TestIndexThatFails(t *testing.T) {
	db := openChangeLogTestDB(t)
	td := types.TableDescriptor{Name: "rows", KeySchema: idAndSeq}
	requireLockTestSuccess(t, db.PutItemWith(td, movableRow("a", 0, 1), PutOptions{}))
	broken := storage.KeyPrimary(td.Name, []byte("b"), []byte("1"))
	for _, step := range []struct {
		what  string
		value []byte
	}{{"at first", nil}, {"later", nil}} {
		if step.what == "later" {
			requireLockTestSuccess(t, db.db.Delete(broken, pebbledb.NoSync))
		}
		made := &testIndexes{t: t}
		desc := rowIndexOf(td.Name)
		desc.Name = step.what
		if step.what == "later" {
			made.check("before", db, desc)
		}
		b := db.Batch()
		requireLockTestSuccess(t, b.Set(broken, []byte("\xffno item"), nil))
		requireLockTestSuccess(t, db.CommitBatch(b))
		requireLockTestSuccess(t, b.Close())
		for range 2 {
			if _, err := made.query(db.Owned(), desc); err == nil || !strings.Contains(err.Error(), "decode") {
				t.Fatalf("%s: a query with a broken row: %v", step.what, err)
			}
		}
		b = db.Batch()
		requireLockTestSuccess(t, b.Delete(broken, nil))
		requireLockTestSuccess(t, db.CommitBatch(b))
		requireLockTestSuccess(t, b.Close())
		made.check(step.what+", repaired", db, desc)
	}

	failed := errors.New("the plugin takes no rows")
	var fail atomic.Bool
	fail.Store(true)
	made := &testIndexes{t: t, each: func() error {
		if fail.Load() {
			return failed
		}
		return nil
	}}
	if _, err := made.query(db.Owned(), rowIndexOf(td.Name)); !errors.Is(err, failed) {
		t.Errorf("query of a failed index: %v", err)
	}
	fail.Store(false)
	made.check("after that", db, rowIndexOf(td.Name))
}

// Nothing waits for the reset of an index when the store closes, and no snapshot stays.
func TestCloseDuringIndexing(t *testing.T) {
	db, err := Open(Options{Path: t.TempDir()})
	requireLockTestSuccess(t, err)
	td := types.TableDescriptor{Name: "rows", KeySchema: idAndSeq}
	for i := range 200 {
		requireLockTestSuccess(t, db.PutItemWith(td, movableRow(fmt.Sprint(i), 0, 1), PutOptions{}))
	}
	began := make(chan struct{}, 1)
	made := &testIndexes{t: t, each: func() error {
		signal(began)
		time.Sleep(20 * time.Millisecond)
		return nil
	}}
	quick := &testIndexes{t: t}
	done := rowIndexOf(td.Name)
	done.Name = "done"
	quick.check("before", db, done)
	requireLockTestSuccess(t, db.PutItemWith(td, movableRow("0", 0, 2), PutOptions{}))
	quick.check("a round later", db, done)
	result := make(chan error, 1)
	go func() {
		_, err := made.query(db.Owned(), rowIndexOf(td.Name))
		result <- err
	}()
	<-began
	start := time.Now()
	requireLockTestSuccess(t, db.Close()) // it returns an error if a snapshot is open
	if took := time.Since(start); took > time.Second {
		t.Errorf("the store took %s to close", took)
	}
	if err := <-result; !errors.Is(err, pebbledb.ErrClosed) {
		t.Errorf("query of a store that closes: %v", err)
	}
	for _, x := range []*testIndexes{made, quick} {
		if !x.last().closed {
			t.Error("the index is still open")
		}
	}
	if _, err := quick.query(db.Owned(), done); !errors.Is(err, pebbledb.ErrClosed) {
		t.Errorf("query of a closed store: %v", err)
	}
	if err := db.FollowIndex(rowIndexOf("later"), quick.open); !errors.Is(err, pebbledb.ErrClosed) {
		t.Errorf("new index of a closed store: %v", err)
	}
}

// A query that is cancelled returns at once, and the index goes on.
func TestCancelledIndexQuery(t *testing.T) {
	db := openChangeLogTestDB(t)
	td := types.TableDescriptor{Name: "rows", KeySchema: idAndSeq}
	requireLockTestSuccess(t, db.PutItemWith(td, movableRow("a", 0, 1), PutOptions{}))
	began, goOn := make(chan struct{}, 1), make(chan struct{})
	made := &testIndexes{t: t, each: func() error {
		signal(began)
		<-goOn
		return nil
	}}
	desc := rowIndexOf(td.Name)
	requireLockTestSuccess(t, db.FollowIndex(desc, made.open))
	<-began
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(10*time.Millisecond, cancel)
	if err := db.Owned().QueryIndex(ctx, idAndSeq, desc, made.open, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled query: %v", err)
	}
	close(goOn)
	made.check("after that", db, desc)
	if resets, _ := made.last().counts(); resets != 1 {
		t.Errorf("%d resets, want 1", resets)
	}
}

// Rows of a partition that goes away are not in the answer, or the query fails.
func TestIndexOfAPart(t *testing.T) {
	const each = 20
	td := types.TableDescriptor{Name: "rows", KeySchema: idAndSeq}
	desc := rowIndexOf(td.Name)
	var halves [2][]string
	for i := range each {
		halves[0] = append(halves[0], showRow(movableRow(idIn(false, i), 0, 1)))
		halves[1] = append(halves[1], showRow(movableRow(idIn(true, i), 0, 1)))
	}
	slices.Sort(halves[0])
	slices.Sort(halves[1])
	all := slices.Sorted(slices.Values(slices.Concat(halves[0], halves[1])))
	parts := map[string]*Part{
		"all": nil, "lower half": {Ranges: []placement.TokenRange{{End: 1 << 63}}}, "upper half": {Ranges: []placement.TokenRange{upperHalf}},
	}
	for name, part := range parts {
		t.Run(name, func(t *testing.T) {
			db := openChangeLogTestDB(t)
			for i := range each {
				requireLockTestSuccess(t, db.PutItemWith(td, movableRow(idIn(false, i), 0, 1), PutOptions{}))
				requireLockTestSuccess(t, db.PutItemWith(td, movableRow(idIn(true, i), 0, 1), PutOptions{}))
			}
			made := &testIndexes{t: t}
			reader := PartReader{db: db, part: part}
			expect := func(what string, want []string, wantErr error) {
				t.Helper()
				if got, err := made.query(reader, desc); !errors.Is(err, wantErr) || err == nil && !slices.Equal(got, want) {
					t.Errorf("%s: %d rows, %v; want %d, %v", what, len(got), err, len(want), wantErr)
				}
			}
			before := map[string][]string{"all": all, "lower half": halves[0], "upper half": halves[1]}[name]
			after, runs, wantErr := halves[0], 0, error(nil)
			if name == "upper half" {
				after, wantErr = nil, ErrNotOwner
			}
			expect("before", before, nil)

			// The upper half goes away while the query runs: first in the record.
			var rows []string
			err := reader.QueryIndex(context.Background(), idAndSeq, desc, made.open, func(x RowIndex, readable func(types.Item) bool) error {
				if runs++; runs == 1 {
					requireLockTestSuccess(t, db.SetOwnership(ownsLowerHalf(t), 0))
				}
				have := x.(*testIndex)
				have.mu.Lock()
				defer have.mu.Unlock()
				rows = nil
				for _, row := range have.rows {
					if readable(row) {
						rows = append(rows, showRow(row))
					}
				}
				return nil
			})
			slices.Sort(rows)
			if !errors.Is(err, wantErr) || err == nil && !slices.Equal(rows, after) {
				t.Errorf("during the move: %d rows, %v; want %d, %v", len(rows), err, len(after), wantErr)
			}
			if want := map[string]int{"all": 2, "lower half": 1, "upper half": 1}[name]; runs != want {
				t.Errorf("the query ran %d times, want %d", runs, want)
			}
			expect("after the move", after, wantErr)
			_, err = db.DropRange(context.Background(), MovedTable{TableDescriptor: td}, upperHalf)
			requireLockTestSuccess(t, err)
			expect("without the rows", after, wantErr)
			if resets, _ := made.last().counts(); resets != 1 {
				t.Errorf("%d resets, want 1", resets)
			}
		})
	}
}

// Rows that a query must not see: with text indexes, a row is gone once it expires.
func TestIndexHidesExpiredRows(t *testing.T) {
	db, td := textDB(t)
	now := time.Now().Unix()
	for key, expiry := range map[string]int64{"1": now + 3600, "2": now - 1} {
		requireLockTestSuccess(t, db.PutItemWith(td, textEvent("a", key, "message", expiry), PutOptions{}))
	}
	made := &testIndexes{t: t}
	n := 0
	requireLockTestSuccess(t, db.Owned().QueryIndex(context.Background(), td.KeySchema, rowIndexOf(td.Name), made.open, func(x RowIndex, readable func(types.Item) bool) error {
		n = 0
		for _, row := range x.(*testIndex).rows {
			if readable(row) {
				n++
			}
		}
		return nil
	}))
	if n != 1 {
		t.Errorf("%d rows, want 1", n)
	}
}

// Writers that are faster than the index wait for it: a little each, not all for one
// another, and not for a reset of the whole table.
func TestWritersWaitForTheIndex(t *testing.T) {
	db := openChangeLogTestDB(t)
	td := types.TableDescriptor{Name: "rows", KeySchema: idAndSeq}
	const perRow = 50 * time.Microsecond
	made := &testIndexes{t: t, each: func() error {
		for start := time.Now(); time.Since(start) < perRow; {
		}
		return nil
	}}
	desc := rowIndexOf(td.Name)
	var most, written, slowest atomic.Int64
	began := time.Now()
	enough := func() bool { // on a slow machine it takes longer to get ahead of the index
		took := time.Since(began)
		return took > 1500*time.Millisecond && most.Load() > maxIndexBehind || took > 30*time.Second
	}
	var wg sync.WaitGroup
	requireLockTestSuccess(t, db.FollowIndex(desc, made.open))
	table := (*db.indexes.list.Load())[0]
	const writers, each = 8, 50
	for w := range writers {
		wg.Go(func() {
			for n := 0; !enough(); n++ {
				ops := make([]BatchOp, each)
				for i := range ops {
					ops[i] = BatchOp{Op: BatchOpPut, Item: types.Item{"id": streamS(fmt.Sprintf("%d-%d-%d", w, n, i)), "seq": streamS("1")}}
				}
				start := time.Now()
				if err := db.BatchWriteItem(td, ops); err != nil {
					t.Error(err)
					return
				}
				raise(&slowest, int64(time.Since(start)))
				written.Add(each)
				raise(&most, table.behind.Load())
			}
		})
	}
	wg.Wait()
	start := time.Now()
	if _, err := made.query(db.Owned(), desc); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d rows, at most %d behind, the slowest write took %s, the query after them %s", written.Load(), most.Load(), time.Duration(slowest.Load()), time.Since(start))
	if limit := int64(3*maxIndexBehind + writers*each); most.Load() > limit {
		t.Errorf("the index was %d rows behind, want at most %d", most.Load(), limit)
	}
	if most.Load() <= maxIndexBehind {
		t.Error("the writers were not faster than the index: this tests nothing")
	}
}

// A writer waits until the index has done two rows for each of its own, after those of the
// writers that wait already. It does not wait for all that the index has to do.
func TestWritersWaitForTheirShare(t *testing.T) {
	db := openChangeLogTestDB(t)
	table := &followedTable{db: db, stop: make(chan struct{})}
	table.behind.Store(maxIndexBehind + 1)
	wait := func(due int64) <-chan struct{} {
		over := make(chan struct{})
		go func() {
			table.waitFor(10)
			close(over)
		}()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			db.indexes.mu.Lock()
			is := table.due
			db.indexes.mu.Unlock()
			if is == due {
				return over
			}
			if time.Now().After(deadline) {
				t.Fatalf("the writers wait for row %d, want %d", is, due)
			}
		}
	}
	waits := func(what string, over <-chan struct{}) {
		t.Helper()
		select {
		case <-over:
			t.Errorf("%s does not wait", what)
		case <-time.After(10 * time.Millisecond):
		}
	}
	goesOn := func(what string, over <-chan struct{}) {
		t.Helper()
		select {
		case <-over:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s still waits", what)
		}
	}
	first := wait(10)
	second := wait(20)
	table.done.Store(9)
	waits("the first writer", first)
	table.done.Store(10)
	goesOn("the first writer, whose share is done,", first)
	waits("the second writer", second)
	table.done.Store(20)
	goesOn("the second writer", second)

	table.done.Store(100)
	third := wait(110) // what was done before nobody waited does not count
	waits("the third writer", third)
	table.behind.Store(maxIndexBehind)
	goesOn("the writer of an index that is not far behind", third)

	table.behind.Store(maxIndexBehind + 1)
	fourth := wait(120)
	waits("the fourth writer", fourth)
	close(table.stop)
	goesOn("the writer of an index that is dropped", fourth)
}

func raise(most *atomic.Int64, v int64) {
	for old := most.Load(); v > old && !most.CompareAndSwap(old, v); old = most.Load() {
	}
}
