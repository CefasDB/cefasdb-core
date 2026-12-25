package pebble

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// testCatalog knows the derived tables that a test wants, at the time that it wants.
type testCatalog struct {
	mu     sync.Mutex
	clock  uint64
	tables []*derived.Table
	asked  func()                 // called for each write
	told   func()                 // called after that
	table  *types.TableDescriptor // that writes ask for, if they do not know it as it is
	gone   bool                   // there is no table
}

func (c *testCatalog) set(clock uint64, tables ...*derived.Table) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clock, c.tables = clock, tables
}

func (c *testCatalog) DerivedFrom(name string, keys types.KeySchema) (*types.TableDescriptor, []*derived.Table, uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.asked != nil {
		c.asked()
	}
	if c.told != nil {
		defer c.told()
	}
	switch {
	case c.gone:
		return nil, nil, c.clock, types.ErrTableNotFound
	case c.table != nil:
		return c.table, c.tables, c.clock, nil
	}
	return &types.TableDescriptor{Name: name, KeySchema: keys}, c.tables, c.clock, nil
}

func (c *testCatalog) drop(clock uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clock, c.gone = clock, true
}

func (c *testCatalog) Clock() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.clock
}

// testLeader has the log of a shard with one replica, which leads in the term that the
// test wants, or not at all.
type testLeader struct {
	db      *DB
	term    atomic.Uint64
	follows atomic.Bool
	entries atomic.Int64
	before  func(entry []byte)
	applied func(entry int64) // called after each one
	also    *DB               // applies them too
}

func (l *testLeader) IsLeader() bool              { return !l.follows.Load() }
func (l *testLeader) Term() uint64                { return l.term.Load() }
func (l *testLeader) LeaderHTTPAddr() string      { return "http://leader" }
func (l *testLeader) Barrier(time.Duration) error { return nil }

func (l *testLeader) ReplicateInTerm(repr []byte, term uint64) error {
	if term != l.Term() {
		return &NotLeaderError{}
	}
	return l.Replicate(repr)
}

func (l *testLeader) Replicate(repr []byte) error {
	if l.before != nil {
		l.before(repr)
	}
	if l.also != nil {
		if err := l.also.ApplyCommittedBatch(repr, nil); err != nil {
			return err
		}
	}
	err := l.db.ApplyCommittedBatch(repr, nil)
	if n := l.entries.Add(1); err == nil && l.applied != nil {
		l.applied(n)
	}
	return err
}

var eventsTable = types.TableDescriptor{Name: "events", KeySchema: types.KeySchema{PK: "id"}}

func event(id, owner, n string) types.Item {
	return types.Item{"id": streamS(id), "owner": streamS(owner), "n": streamN(n)}
}

// testDerived returns a table of each kind: one row for each event, the newest event of
// each owner, sums, and an index.
func testDerived(d types.Derivation, live bool) []*derived.Table {
	view := func(name, sk string, sums ...types.MaterializedViewAggregation) *derived.Table {
		mode := types.RefreshModeEager
		if !live {
			mode = types.RefreshModeOnDemand
		}
		return derived.View(types.MaterializedViewDescriptor{
			Name: name, BaseTable: "events", KeySchema: types.KeySchema{PK: "owner", SK: sk},
			RefreshPolicy: types.RefreshPolicy{Mode: mode}, Aggregations: sums, Derivation: d,
		}, eventsTable.KeySchema)
	}
	return []*derived.Table{
		view("all", "id"),
		view("newest", ""),
		view("totals", "", types.MaterializedViewAggregation{Function: types.MVAggregationCount, TargetAttribute: "count"},
			types.MaterializedViewAggregation{Function: types.MVAggregationSum, SourceAttribute: "n", TargetAttribute: "sum"}),
		derived.Index(types.GlobalIndexDescriptor{Name: "owners", BaseTable: "events", IndexedColumn: "owner", ProjectedColumns: []string{"n"}, Paused: !live, Derivation: d}, eventsTable.KeySchema),
	}
}

func openDeriving(t *testing.T) (*DB, *testCatalog) {
	t.Helper()
	db := openChangeLogTestDB(t)
	cat := &testCatalog{}
	db.SetDerivedTables(cat)
	return db, cat
}

func lead(db *DB, term uint64) *testLeader {
	l := &testLeader{db: db}
	l.term.Store(term)
	db.AttachReplicator(l)
	return l
}

func putEvents(t *testing.T, db *DB, items ...types.Item) {
	t.Helper()
	for _, item := range items {
		if err := db.PutItemWith(eventsTable, item, PutOptions{}); err != nil {
			t.Fatalf("put %s: %v", item["id"].S, err)
		}
	}
}

// answers shows the rows of each table as "id/n" or "count:sum", in the order of the keys.
func answers(t *testing.T, r PartReader, tables []*derived.Table) string {
	t.Helper()
	var out []string
	for _, table := range tables {
		var rows []string
		err := r.VisitDerived(context.Background(), table, nil, nil, false, func(_ []byte, row storage.Derived) (bool, error) {
			item, err := storage.DecodeItem(row.Row)
			if len(table.Sums) > 0 {
				rows = append(rows, item["count"].N+":"+item["sum"].N)
			} else {
				rows = append(rows, item["id"].S+"/"+item["n"].N)
			}
			return true, err
		})
		if err != nil {
			t.Fatalf("%s: %v", table, err)
		}
		out = append(out, table.Name+" "+strings.Join(rows, " "))
	}
	return strings.Join(out, "; ")
}

func wantAnswers(t *testing.T, what string, r PartReader, tables []*derived.Table, want string) {
	t.Helper()
	if got := answers(t, r, tables); got != want {
		t.Errorf("%s:\n  %s\nwant\n  %s", what, got, want)
	}
}

// stored counts what the store has for the tables, whatever a reader sees of it.
func stored(t *testing.T, db *DB, tables []*derived.Table, which func(storage.Derived) bool) (n int) {
	t.Helper()
	for _, table := range tables {
		for _, bounds := range []func(string) ([]byte, []byte){storage.PrefixDerived, storage.PrefixAllAddends} {
			it, err := db.Iter(bounds(table.Name))
			if err != nil {
				t.Fatal(err)
			}
			for ok := it.First(); ok; ok = it.Next() {
				row, err := storage.DecodeDerived(it.Value())
				if err != nil {
					t.Fatal(err)
				}
				if which(row) {
					n++
				}
			}
			if err := it.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	return n
}

// TestRowsOfADroppedTable drops tables and creates others with the same names, while the
// store still has the rows of the first ones.
func TestRowsOfADroppedTable(t *testing.T) {
	for _, forgets := range []string{"before the first write", "before the rebuild", "after the rebuild"} {
		t.Run(forgets, func(t *testing.T) {
			ctx := context.Background()
			db, cat := openDeriving(t)
			first := testDerived(types.Derivation{Created: 1, Generation: 1, Built: 1}, true)
			cat.set(2, first...)
			putEvents(t, db, event("a", "o", "5"), event("b", "o", "7"))
			wantAnswers(t, "the first tables", db.Owned(), first, "all a/5 b/7; newest b/7; totals 2:12; owners a/5 b/7")

			cat.set(3)
			putEvents(t, db, event("c", "o", "1"))
			second := testDerived(types.Derivation{Created: 4, Generation: 4}, true)
			cat.set(4, second...)
			old := func(row storage.Derived) bool { return row.Generation < 4 }
			forget := func(when string) {
				t.Helper()
				if when != forgets {
					return
				}
				if n := stored(t, db, second, old); n == 0 && when != "after the rebuild" { // which removes them
					t.Error("there is nothing to forget")
				}
				for _, table := range second {
					if err := db.ForgetDerived(ctx, table.Name, 4); err != nil {
						t.Fatal(err)
					}
				}
				if n := stored(t, db, second, old); n > 0 {
					t.Errorf("%d rows of the dropped tables are left", n)
				}
			}
			wantAnswers(t, "the new tables", db.Owned(), second, "all ; newest ; totals ; owners ")
			forget("before the first write")
			putEvents(t, db, event("a", "o", "6"))
			wantAnswers(t, "after a write", db.Owned(), second, "all a/6; newest a/6; totals 1:6; owners a/6")
			forget("before the rebuild")
			wantAnswers(t, "after a write, without the old rows", db.Owned(), second, "all a/6; newest a/6; totals 1:6; owners a/6")
			for _, table := range second {
				if rows, err := db.Owned().BuildDerived(ctx, table); err != nil || rows != 3 {
					t.Fatalf("%s: %d rows, error %v", table, rows, err)
				}
			}
			forget("after the rebuild")
			// The rebuild wrote all three again: the last one that it reads counts as the newest.
			wantAnswers(t, "after the rebuild", db.Owned(), second, "all a/6 b/7 c/1; newest "+newestOf(t, db)+"; totals 3:14; owners a/6 b/7 c/1")
		})
	}
}

// newestOf returns the row that a rebuild writes last: it reads the events in key order.
func newestOf(t *testing.T, db *DB) (last string) {
	t.Helper()
	rows, err := db.ScanTable("events", 0)
	if err != nil || len(rows) == 0 {
		t.Fatalf("%d events, error %v", len(rows), err)
	}
	// Rows of one batch have about the same time, so the key of the base row decides.
	slices.SortFunc(rows, func(a, b types.Item) int {
		base := func(item types.Item) string { return string(storage.BaseRow([]byte(item["id"].S), nil)) }
		return strings.Compare(base(a), base(b))
	})
	item := rows[len(rows)-1]
	return item["id"].S + "/" + item["n"].N
}

// TestNewestRow gives a view several events for the same row, in one batch and in several.
func TestNewestRow(t *testing.T) {
	db, cat := openDeriving(t)
	tables := testDerived(types.Derivation{Created: 1, Generation: 1, Built: 1}, true)
	cat.set(1, tables...)
	newest := tables[1:2]
	putEvents(t, db, event("a", "o", "1"), event("b", "o", "2"), event("c", "o", "3"))
	wantAnswers(t, "after three puts", db.Owned(), newest, "newest c/3")
	putEvents(t, db, event("a", "o", "4"))
	wantAnswers(t, "after a change of the first one", db.Owned(), newest, "newest a/4")
	putEvents(t, db, event("b", "o", "2"))
	wantAnswers(t, "after a put that changes nothing", db.Owned(), newest, "newest a/4")
	if err := db.DeleteItemWith(eventsTable, types.Item{"id": streamS("a")}, DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	wantAnswers(t, "after the deletion of the newest one", db.Owned(), newest, "newest c/3")
	putEvents(t, db, event("c", "elsewhere", "3"))
	wantAnswers(t, "after another one left", db.Owned(), newest, "newest c/3 b/2")
}

// TestPartsOfDerivedTables reads the two halves of a store that still has both, as after a
// split.
func TestPartsOfDerivedTables(t *testing.T) {
	db, cat := openDeriving(t)
	tables := testDerived(types.Derivation{Created: 1, Generation: 1, Built: 1}, true)
	cat.set(1, tables...)
	var lower, upper string
	var sums [2]int
	for i := range 8 {
		id := idIn(i%2 == 1, i/2)
		putEvents(t, db, event(id, "o", fmt.Sprint(1<<i)))
		sums[i%2] += 1 << i
	}
	for i, half := range []placement.TokenRange{{End: 1 << 63}, upperHalf} {
		rows, err := db.ScanTable("events", 0)
		if err != nil {
			t.Fatal(err)
		}
		slices.SortFunc(rows, func(a, b types.Item) int { return strings.Compare(a["id"].S, b["id"].S) })
		var mine []string
		for _, row := range rows {
			if half.Contains(storage.TokenForPK([]byte(row["id"].S))) {
				mine = append(mine, row["id"].S+"/"+row["n"].N)
			}
		}
		if len(mine) != 4 {
			t.Fatalf("%d of 8 rows in the half %d", len(mine), i)
		}
		want := strings.Join(mine, " ")
		part := db.Part(Part{Ranges: []placement.TokenRange{half}})
		wantAnswers(t, fmt.Sprintf("half %d", i), part, []*derived.Table{tables[0], tables[2], tables[3]},
			fmt.Sprintf("all %s; totals 4:%d; owners %s", want, sums[i], want))
		if i == 0 {
			lower = want
		} else {
			upper = want
		}
	}

	// A rebuild of one half leaves the other one alone.
	later := testDerived(types.Derivation{Created: 1, Generation: 2, Built: 1}, true)
	cat.set(2, later...)
	for _, table := range later {
		if rows, err := db.Part(Part{Ranges: []placement.TokenRange{upperHalf}}).BuildDerived(context.Background(), table); err != nil || rows != 4 {
			t.Fatalf("%s: %d rows, error %v", table, rows, err)
		}
	}
	if n := stored(t, db, later[:1], func(row storage.Derived) bool { return row.Generation == 1 }); n != 4 {
		t.Errorf("%d rows of the other half are left, want 4", n)
	}
	wantAnswers(t, "the lower half after a rebuild of the upper one", db.Part(Part{Ranges: []placement.TokenRange{{End: 1 << 63}}}), later[:1], "all "+lower)
	wantAnswers(t, "the upper half after its rebuild", db.Part(Part{Ranges: []placement.TokenRange{upperHalf}}), later[:1], "all "+upper)
	for i, half := range []placement.TokenRange{{End: 1 << 63}, upperHalf} {
		wantAnswers(t, fmt.Sprintf("the sums of the half %d after a rebuild of the upper one", i), db.Part(Part{Ranges: []placement.TokenRange{half}}), later[2:3], fmt.Sprintf("totals 4:%d", sums[i]))
	}
}

// TestNewLeaderWaitsForItsCatalog writes on a leader whose catalog does not have yet what
// the one before it knew.
func TestNewLeaderWaitsForItsCatalog(t *testing.T) {
	t.Parallel()
	db, cat := openDeriving(t)
	leader := lead(db, 1)
	tables := testDerived(types.Derivation{Created: 5, Generation: 5, Built: 5}, true)
	known := func(want uint64) {
		t.Helper()
		raw, err := db.Get(storage.KeyCatalogKnown())
		if err != nil || binary.BigEndian.Uint64(raw) != want {
			t.Errorf("the log has the clock %v (%v), want %d", raw, err, want)
		}
	}
	cat.set(5, tables...)
	putEvents(t, db, event("a", "o", "1"))
	known(5)
	before := leader.entries.Load()
	putEvents(t, db, event("b", "o", "2"))
	if n := leader.entries.Load() - before; n != 1 {
		t.Errorf("a write took %d entries of the log, want 1", n)
	}

	cat.set(4) // another node leads, and does not know the tables yet
	leader.term.Store(2)
	wrote := make(chan error, 1)
	go func() { wrote <- db.PutItemWith(eventsTable, event("c", "o", "3"), PutOptions{}) }()
	select {
	case err := <-wrote:
		t.Fatalf("the write did not wait: error %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	cat.set(5, tables...)
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
	wantAnswers(t, "once the leader knows the tables", db.Owned(), tables, "all a/1 b/2 c/3; newest c/3; totals 3:6; owners a/1 b/2 c/3")
	known(5)

	cat.set(4) // and one that never gets to know them
	leader.term.Store(3)
	start := time.Now()
	if err := db.PutItemWith(eventsTable, event("d", "o", "4"), PutOptions{}); !errors.Is(err, ErrCatalogBehind) {
		t.Errorf("error %v, want ErrCatalogBehind", err)
	}
	if took := time.Since(start); took < catalogWait || took > 2*catalogWait {
		t.Errorf("the leader waited %v", took)
	}
	if _, err := db.GetItem("events", eventsTable.KeySchema, types.Item{"id": streamS("d")}); !errors.Is(err, types.ErrItemNotFound) {
		t.Errorf("the write that was refused: error %v", err)
	}
	if err := db.NoteCatalog(); !errors.Is(err, ErrCatalogBehind) {
		t.Errorf("NoteCatalog: error %v, want ErrCatalogBehind", err)
	}
}

// TestReplicaWithoutTheFirstBuild: the log of a shard gets a time of the catalog behind the rows
// of the first build. A replica that does not have it yet says that it lacks rows.
func TestReplicaWithoutTheFirstBuild(t *testing.T) {
	t.Parallel()
	db, cat := openDeriving(t)
	complete := testDerived(types.Derivation{Created: 5, Generation: 5, Built: 5, Complete: 6}, true)
	cat.set(5, complete...)
	const all = "all a/1 b/2; newest b/2; totals 2:3; owners a/1 b/2"
	putEvents(t, db, event("a", "o", "1"), event("b", "o", "2"))
	wantAnswers(t, "without a log", db.Owned(), complete, all)

	lead(db, 1)
	refused := func(when string) {
		t.Helper()
		for _, table := range complete {
			err := db.Owned().VisitDerived(context.Background(), table, nil, nil, false, func([]byte, storage.Derived) (bool, error) {
				t.Errorf("%s: a row of %s", when, table)
				return false, nil
			})
			if !errors.Is(err, ErrLoading) {
				t.Errorf("%s: %s: error %v, want ErrLoading", when, table, err)
			}
		}
	}
	refused("with an empty log")
	requireLockTestSuccess(t, db.NoteCatalog())
	refused("with an earlier time")
	wantAnswers(t, "during the first build", db.Owned(), testDerived(types.Derivation{Created: 5, Generation: 5}, true), all)
	cat.set(6, complete...)
	requireLockTestSuccess(t, db.NoteCatalog())
	wantAnswers(t, "with the time", db.Owned(), complete, all)
	cat.set(7, complete...)
	requireLockTestSuccess(t, db.NoteCatalog())
	wantAnswers(t, "with a later time", db.Owned(), complete, all)
}

// TestAnswerOfAnOlderCatalog: the catalog goes back if its store does, and it can have the
// last changes again a moment later. A write that has asked it in between must ask again.
func TestAnswerOfAnOlderCatalog(t *testing.T) {
	t.Parallel()
	db, cat := openDeriving(t)
	lead(db, 1)
	tables := testDerived(types.Derivation{Created: 5, Generation: 5, Built: 5}, true)
	cat.set(5, tables...)
	putEvents(t, db, event("a", "o", "1"))
	questions := 0
	cat.asked = func() {
		if questions++; questions == 1 {
			cat.clock, cat.tables = 4, nil
		}
	}
	cat.told = func() { cat.clock, cat.tables = 5, tables }
	putEvents(t, db, event("b", "o", "2"))
	if questions != 2 {
		t.Errorf("the write asked %d times, want 2", questions)
	}
	wantAnswers(t, "after the write", db.Owned(), tables, "all a/1 b/2; newest b/2; totals 2:3; owners a/1 b/2")
}

// TestWaitForTheCatalogStopsNobodyElse writes several times on a leader whose catalog stays
// behind. Each write waits as long as the first, not one after the other, and none keeps
// its row locked meanwhile: all shards of a server share these locks.
func TestWaitForTheCatalogStopsNobodyElse(t *testing.T) {
	t.Parallel()
	db, cat := openDeriving(t)
	other := openChangeLogTestDB(t)
	leader := lead(db, 1)
	cat.set(5)
	putEvents(t, db, event("a", "o", "1"))
	cat.set(4)
	leader.term.Store(2)
	start := time.Now()
	const writes = 4
	errs := make(chan error, writes)
	for range writes {
		go func() { errs <- db.PutItemWith(eventsTable, event("a", "o", "2"), PutOptions{}) }()
	}
	time.Sleep(100 * time.Millisecond)
	putEvents(t, other, event("a", "o", "1"))
	if took := time.Since(start); took > catalogWait/2 {
		t.Errorf("a write of another shard took %v", took)
	}
	for range writes {
		if err := <-errs; !errors.Is(err, ErrCatalogBehind) {
			t.Errorf("error %v, want ErrCatalogBehind", err)
		}
	}
	if took := time.Since(start); took < catalogWait || took > 3*catalogWait/2 {
		t.Errorf("%d writes at the same time waited %v, want %v", writes, took, catalogWait)
	}
}

// TestBlindWritesAfterALostLead: a write that does not have to read the row it replaces
// depends on the catalog of its term like any other.
func TestBlindWritesAfterALostLead(t *testing.T) {
	db, cat := openDeriving(t)
	leader := lead(db, 1)
	cat.set(1)
	for name, write := range map[string]func() error{
		"put": func() error { return db.PutItemWith(eventsTable, event("a", "o", "1"), PutOptions{}) },
		"batch": func() error {
			return db.BatchWriteItem(eventsTable, []BatchOp{{Op: BatchOpPut, Item: event("b", "o", "1")}, {Op: BatchOpPut, Item: event("c", "o", "1")}})
		},
	} {
		cat.asked = func() { leader.term.Add(1) }
		err := write()
		cat.asked = nil
		if !errors.Is(err, ErrNotLeader) {
			t.Errorf("%s: error %v, want ErrNotLeader", name, err)
		}
		if has, err := db.TableHasData("events"); has || err != nil {
			t.Errorf("%s: it left a row (%v)", name, err)
		}
		if err := write(); err != nil { // in the new term
			t.Errorf("%s: %v", name, err)
		}
		if err := db.DeleteTableData("events"); err != nil {
			t.Fatal(err)
		}
	}
}

// TestClearDropped deletes the rows of a dropped table that the drop left.
func TestClearDropped(t *testing.T) {
	lower, upper := Part{Ranges: []placement.TokenRange{{End: 1 << 63}}}, Part{Ranges: []placement.TokenRange{upperHalf}}
	unused := func() bool { return false }
	setup := func(t *testing.T) (*DB, *testCatalog, *testLeader) {
		db, cat := openDeriving(t)
		leader := lead(db, 1)
		cat.set(1)
		putEvents(t, db, event("a", "o", "1"), event("b", "o", "2"))
		if err := db.PutItem("events2", eventsTable.KeySchema, event("a", "o", "1")); err != nil {
			t.Fatal(err)
		}
		return db, cat, leader
	}
	left := func(t *testing.T, db *DB, want bool) {
		t.Helper()
		if has, err := db.TableHasData("events"); err != nil || has != want {
			t.Errorf("there are rows: %v (%v), want %v", has, err, want)
		}
		if has, err := db.TableHasData("events2"); err != nil || !has {
			t.Errorf("another table has rows: %v (%v)", has, err)
		}
	}
	busy := func(t *testing.T, err error) *RangeBusyError {
		t.Helper()
		var busy *RangeBusyError
		if !errors.As(err, &busy) {
			t.Fatalf("error %v, want a RangeBusyError", err)
		}
		return busy
	}
	// late starts a put, which has read its row, or is in the log, but goes on only when
	// resume runs.
	late := func(db *DB, leader *testLeader, inLog bool) (resume func(), wrote chan error) {
		var once sync.Once
		reached, goOn := make(chan struct{}), make(chan struct{})
		pause := func() {
			once.Do(func() {
				close(reached)
				<-goOn
			})
		}
		check := func(types.Item) error { pause(); return nil }
		if inLog {
			leader.before = func([]byte) { pause() }
			check = func(types.Item) error { return nil }
		}
		wrote = make(chan error, 1)
		go func() {
			_, err := db.PutItemFunc(eventsTable, event("late", "o", "3"), PutOptions{}, check)
			wrote <- err
		}()
		<-reached
		return func() { close(goOn) }, wrote
	}
	waits := func(t *testing.T, cleared chan error) {
		t.Helper()
		select {
		case err := <-cleared:
			t.Fatalf("it did not wait for the write that began before the drop: error %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}

	for _, inLog := range []bool{false, true} {
		t.Run(fmt.Sprintf("with a write from before the drop, in the log %v", inLog), func(t *testing.T) {
			db, cat, leader := setup(t)
			resume, wrote := late(db, leader, inLog)
			cat.drop(2)
			cleared := make(chan error, 1)
			go func() { cleared <- db.Owned().ClearDropped("events", unused) }()
			waits(t, cleared)
			resume()
			if err := <-wrote; err != nil {
				t.Errorf("the write: %v", err)
			}
			if err := <-cleared; err != nil {
				t.Fatal(err)
			}
			left(t, db, false)
			// The next leader cannot write to the table either: see TestNewLeaderWaitsForItsCatalog.
			if raw, err := db.Get(storage.KeyCatalogKnown()); err != nil || binary.BigEndian.Uint64(raw) != 2 {
				t.Errorf("the log of the shard has the clock %v (%v), want that of the drop", raw, err)
			}
			if err := db.PutItemWith(eventsTable, event("later", "o", "4"), PutOptions{}); !errors.Is(err, types.ErrTableNotFound) {
				t.Errorf("a write after the drop: error %v", err)
			}
			left(t, db, false)
		})
	}
	t.Run("another node leads by then", func(t *testing.T) {
		db, cat, leader := setup(t)
		resume, wrote := late(db, leader, true)
		cat.drop(2)
		cleared := make(chan error, 1)
		go func() { cleared <- db.Owned().ClearDropped("events", unused) }()
		waits(t, cleared)
		leader.term.Add(1)
		resume()
		<-wrote
		if err := <-cleared; !errors.Is(err, ErrNotLeader) {
			t.Errorf("error %v, want ErrNotLeader", err)
		}
		left(t, db, true)
	})
	t.Run("the name is in use again", func(t *testing.T) {
		db, _, _ := setup(t)
		if err := db.Owned().ClearDropped("events", func() bool { return true }); err != nil {
			t.Fatal(err)
		}
		left(t, db, true)
	})
	t.Run("without a log", func(t *testing.T) {
		db := openChangeLogTestDB(t)
		putEvents(t, db, event("a", "o", "1"))
		if err := db.PutItem("events2", eventsTable.KeySchema, event("a", "o", "1")); err != nil {
			t.Fatal(err)
		}
		if err := db.Owned().ClearDropped("events", unused); err != nil {
			t.Fatal(err)
		}
		left(t, db, false)
	})
	t.Run("in a range that is about to move", func(t *testing.T) {
		db, _, _ := setup(t)
		release := db.HoldRange(upperHalf)
		waiting := []*RangeBusyError{busy(t, db.Part(upper).ClearDropped("events", unused)), busy(t, db.Owned().ClearDropped("events", unused))}
		left(t, db, true)
		if err := db.Part(lower).ClearDropped("none", unused); err != nil {
			t.Errorf("the other half: %v", err)
		}
		release()
		for _, b := range waiting {
			<-b.Done
		}
		if err := db.Part(upper).ClearDropped("events", unused); err != nil {
			t.Fatal(err)
		}
		left(t, db, false)
	})
	t.Run("while the rows are being copied", func(t *testing.T) {
		db, _, _ := setup(t)
		watch := db.WatchRange(upperHalf)
		defer watch.Stop()
		if err := db.Owned().ClearDropped("events", unused); err != nil {
			t.Fatal(err)
		}
		left(t, db, false)
		if _, emptied := watch.Take(); !slices.Equal(emptied, []string{"events"}) {
			t.Errorf("the copy knows that %v lost their rows", emptied)
		}
	})
	t.Run("another shard has a part", func(t *testing.T) {
		db, _, _ := setup(t)
		if err := db.SetOwnership(ownsLowerHalf(t), 1); err != nil {
			t.Fatal(err)
		}
		for _, want := range []Part{upper, {Ranges: []placement.TokenRange{{}}}} {
			var moved *NotOwnerError
			if err := db.Part(want).ClearDropped("events", unused); !errors.As(err, &moved) || moved.Ownership.Epoch() != 7 {
				t.Errorf("error %v, want a NotOwnerError with the placement", err)
			}
		}
		left(t, db, true)
		if err := db.Part(lower).ClearDropped("events", unused); err != nil {
			t.Fatal(err)
		}
		left(t, db, false)
	})
}

// TestDerivedRowsAfterALostLead loses the lead in the middle of writes and rebuilds. Another
// leader can have changed what they read by then, so they must not commit, even if this node
// leads again.
func TestDerivedRowsAfterALostLead(t *testing.T) {
	ctx := context.Background()
	db, cat := openDeriving(t)
	leader := lead(db, 1)
	tables := testDerived(types.Derivation{Created: 1, Generation: 1, Built: 1}, true)
	cat.set(1, tables...)
	const events = 3 * derivedBatchRows
	for i := range events {
		putEvents(t, db, event(fmt.Sprintf("e%04d", i), fmt.Sprint(i%9), "1"))
	}
	before := answers(t, db.Owned(), tables)
	notLeader := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrNotLeader) {
			t.Errorf("%s: error %v, want ErrNotLeader", what, err)
		}
	}
	lose := func(do func() error) error {
		// It leads again at once, in a later term.
		cat.asked = func() { leader.term.Add(1) }
		defer func() { cat.asked = nil }()
		return do()
	}
	first := types.Item{"id": streamS("e0000")}
	notLeader("put", lose(func() error { return db.PutItemWith(eventsTable, event("e0000", "x", "2"), PutOptions{}) }))
	notLeader("delete", lose(func() error { return db.DeleteItemWith(eventsTable, first, DeleteOptions{}) }))
	notLeader("batch", lose(func() error {
		return db.BatchWriteItem(eventsTable, []BatchOp{{Op: BatchOpPut, Item: event("e0000", "x", "2")}, {Op: BatchOpDelete, Key: types.Item{"id": streamS("e0001")}}})
	}))
	notLeader("update", lose(func() error {
		_, _, err := db.UpdateItemFunc(eventsTable, first, func(prior types.Item) (types.Item, error) { return event("e0000", "x", "2"), nil })
		return err
	}))
	notLeader("atomic update", lose(func() error {
		_, err := db.AtomicUpdate(eventsTable, first, AtomicOptions{Actions: []AtomicAction{{Kind: storage.AtomicActionIncrReturn, Attribute: "n", Value: streamN("1")}}})
		return err
	}))
	wantAnswers(t, "after the writes that failed", db.Owned(), tables, before)

	later := testDerived(types.Derivation{Created: 1, Generation: 2, Built: 1}, true)
	cat.set(2, later...)
	for _, table := range later {
		pages := 0
		if err := db.NoteCatalog(); err != nil {
			t.Fatal(err)
		}
		leader.applied = func(int64) {
			if pages++; pages == 2 {
				leader.term.Add(1)
			}
		}
		_, err := db.Owned().BuildDerived(ctx, table)
		leader.applied = nil
		notLeader("rebuild of "+table.Name, err)
		if pages != 2 {
			t.Errorf("rebuild of %s: %d batches", table.Name, pages)
		}
	}
	leader.follows.Store(true)
	_, err := db.Owned().BuildDerived(ctx, later[0])
	notLeader("rebuild on a follower", err)
	notLeader("forget on a follower", db.ForgetDerived(ctx, "all", 9))
	notLeader("clear on a follower", db.Owned().ClearDropped("events", func() bool { return false }))
	leader.follows.Store(false)
	for _, table := range later {
		if rows, err := db.Owned().BuildDerived(ctx, table); err != nil || rows != events {
			t.Fatalf("%s: %d rows, error %v", table, rows, err)
		}
	}
	kept := []*derived.Table{later[0], later[2], later[3]} // which is the newest depends on the rebuild
	wantAnswers(t, "after the rebuilds", db.Owned(), kept, answersOnly(before, kept))
}

// answersOnly returns those of some tables.
func answersOnly(all string, tables []*derived.Table) string {
	var out []string
	for _, one := range strings.Split(all, "; ") {
		if name, _, _ := strings.Cut(one, " "); slices.ContainsFunc(tables, func(t *derived.Table) bool { return t.Name == name }) {
			out = append(out, one)
		}
	}
	return strings.Join(out, "; ")
}

// TestSumsTakeOnlyNumbers: a write that a sum cannot take has no effect at all.
func TestSumsTakeOnlyNumbers(t *testing.T) {
	db, cat := openDeriving(t)
	tables := testDerived(types.Derivation{Created: 1, Generation: 1, Built: 1}, true)
	cat.set(1, tables...)
	putEvents(t, db, event("a", "o", "0.1"), event("b", "o", "0.2"), types.Item{"id": streamS("c"), "owner": streamS("o"), "n": {T: types.AttrNull}}, types.Item{"id": streamS("d"), "owner": streamS("o")})
	want := "totals 4:0.3"
	wantAnswers(t, "three tenths", db.Owned(), tables[2:3], want)
	text := types.Item{"id": streamS("a"), "owner": streamS("o"), "n": streamS("much")}
	for name, write := range map[string]func() error{
		"put": func() error { return db.PutItemWith(eventsTable, text, PutOptions{}) },
		"batch": func() error {
			return db.BatchWriteItem(eventsTable, []BatchOp{{Op: BatchOpPut, Item: event("e", "o", "1")}, {Op: BatchOpPut, Item: text}})
		},
		"update": func() error {
			_, _, err := db.UpdateItemFunc(eventsTable, types.Item{"id": streamS("a")}, func(types.Item) (types.Item, error) { return text, nil })
			return err
		},
	} {
		if err := write(); !errors.Is(err, storage.ErrNotNumber) {
			t.Errorf("%s: error %v, want ErrNotNumber", name, err)
		}
	}
	wantAnswers(t, "after writes that failed", db.Owned(), tables[2:3], want)
	if rows, err := db.ScanTable("events", 0); err != nil || len(rows) != 4 {
		t.Errorf("%d events, error %v, want 4", len(rows), err)
	}
	if _, ok := text["owner"]; !ok {
		t.Error("the write changed its item")
	}
}

// TestBatchWithTwoChangesOfARow: only the last one counts, also for the indexes.
func TestBatchWithTwoChangesOfARow(t *testing.T) {
	db, cat := openDeriving(t)
	tables := testDerived(types.Derivation{Created: 1, Generation: 1, Built: 1}, true)
	cat.set(1, tables...)
	td := eventsTable
	td.GSIs = []types.GSIDescriptor{{Name: "by_owner", KeySchema: types.KeySchema{PK: "owner"}}}
	cat.table = &td
	owned := func(owner string) string {
		t.Helper()
		rows, err := db.QueryByGSI(td, "by_owner", streamS(owner), QueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, row := range rows {
			out = append(out, row["id"].S+"/"+row["n"].N)
		}
		return strings.Join(out, " ")
	}
	entries := func() (n int) {
		for _, owner := range []string{"x", "y"} {
			it, err := db.Iter(storage.PrefixGSIByPK(td.Name, "by_owner", []byte(owner)))
			if err != nil {
				t.Fatal(err)
			}
			for ok := it.First(); ok; ok = it.Next() {
				n++
			}
			if err := it.Close(); err != nil {
				t.Fatal(err)
			}
		}
		return n
	}
	put := func(id, owner, n string) BatchOp { return BatchOp{Op: BatchOpPut, Item: event(id, owner, n)} }
	del := func(id string) BatchOp { return BatchOp{Op: BatchOpDelete, Key: types.Item{"id": streamS(id)}} }
	for _, step := range []struct {
		name       string
		ops        []BatchOp
		x, y, want string
	}{
		{"two owners", []BatchOp{put("a", "x", "1"), put("a", "y", "2")}, "", "a/2", "all a/2; newest a/2; totals 0:0 1:2; owners a/2"},
		{"there and back", []BatchOp{put("a", "x", "3"), put("a", "y", "4"), put("b", "x", "5")}, "b/5", "a/4", "all b/5 a/4; newest b/5 a/4; totals 1:5 1:4; owners b/5 a/4"},
		{"a put, then a deletion", []BatchOp{put("a", "x", "6"), del("a")}, "b/5", "", "all b/5; newest b/5; totals 1:5 0:0; owners b/5"},
		{"a deletion, then a put", []BatchOp{del("b"), put("b", "y", "7")}, "", "b/7", "all b/7; newest b/7; totals 0:0 1:7; owners b/7"},
	} {
		if err := db.BatchWriteItem(td, step.ops); err != nil {
			t.Fatal(err)
		}
		if x, y := owned("x"), owned("y"); x != step.x || y != step.y {
			t.Errorf("%s: the index has x: %q, y: %q, want %q and %q", step.name, x, y, step.x, step.y)
		}
		if n, want := entries(), len(strings.Fields(step.x+" "+step.y)); n != want { // a reader does not see the others
			t.Errorf("%s: the index has %d entries, want %d", step.name, n, want)
		}
		wantAnswers(t, step.name, db.Owned(), tables, step.want)
	}
}

// TestForgetDuringWrites removes the rows of dropped tables while clients write to new ones
// with the same names, which get rows with the same keys.
func TestForgetDuringWrites(t *testing.T) {
	const items, writers = 600, 8
	for round := range 6 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			db, cat := openDeriving(t)
			first := testDerived(types.Derivation{Created: 1, Generation: 1, Built: 1}, true)
			cat.set(1, first...)
			id := func(i int) string { return fmt.Sprintf("e%03d", i) }
			for i := range items {
				putEvents(t, db, event(id(i), fmt.Sprint(i%3), "1"))
			}
			second := testDerived(types.Derivation{Created: 2, Generation: 2}, true)
			cat.set(2, second...)
			var writing sync.WaitGroup
			for w := range writers {
				writing.Go(func() {
					for i := w; i < items; i += writers {
						if err := db.PutItemWith(eventsTable, event(id(i), fmt.Sprint(i%3), "2"), PutOptions{}); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			time.Sleep(time.Duration(round) * time.Millisecond)
			for _, table := range second {
				if err := db.ForgetDerived(context.Background(), table.Name, 2); err != nil {
					t.Error(err)
				}
			}
			writing.Wait()
			const third = items / 3
			sums := func(when string, each int) {
				sum := fmt.Sprintf("%d:%d", third, each*third)
				wantAnswers(t, when, db.Owned(), second[2:3], fmt.Sprintf("totals %s %s %s", sum, sum, sum))
			}
			sums("the sums", 2)
			for _, table := range []*derived.Table{second[0], second[3]} {
				if n := len(strings.Fields(answers(t, db.Owned(), []*derived.Table{table}))) - 1; n != items {
					t.Errorf("%s has %d rows, want %d", table, n, items)
				}
			}
			if n := stored(t, db, second, func(row storage.Derived) bool { return row.Generation < 2 }); n > 0 {
				t.Errorf("%d rows of the dropped tables are left", n)
			}
			// These know what to take away from a sum only if what the ones before added is there.
			for i := range items {
				putEvents(t, db, event(id(i), fmt.Sprint(i%3), "5"))
			}
			sums("the sums after more changes", 5)
		})
	}
}

// TestRefreshLeavesOutExpiredRows: the readers of a table with a text index do not see an
// item from the moment that it expires. The refresh of a view must not show it either.
func TestRefreshLeavesOutExpiredRows(t *testing.T) {
	db, td := textDB(t)
	cat := &testCatalog{}
	db.SetDerivedTables(cat)
	now := time.Now().Unix()
	for key, expiry := range map[string]int64{"1": now + 3600, "2": now - 1, "3": now + 3600} {
		if err := db.PutItemWith(td, textEvent("a", key, "message", expiry), PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	view := derived.View(types.MaterializedViewDescriptor{
		Name: "copy", BaseTable: td.Name, KeySchema: td.KeySchema,
		RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeOnDemand}, Derivation: types.Derivation{Created: 1, Generation: 2},
	}, td.KeySchema)
	cat.set(2, view)
	if rows, err := db.Owned().BuildDerived(context.Background(), view); err != nil || rows != 2 {
		t.Errorf("the refresh writes %d rows (%v), want 2", rows, err)
	}
	if n := stored(t, db, []*derived.Table{view}, func(storage.Derived) bool { return true }); n != 2 {
		t.Errorf("the view has %d rows, want 2", n)
	}
}

// TestLargeRebuild has batches too large for the memtable: the store writes each to a file
// of its own. If it cannot, it takes no more writes, and does not open again either.
func TestLargeRebuild(t *testing.T) {
	for _, test := range []struct {
		what       string
		tuning     PebbleTuning
		rows, size int
	}{
		{"one row", PebbleTuning{}, 1, 3 << 20},
		{"many rows", PebbleTuning{MemTableSizeBytes: 256 << 10}, 2*derivedBatchRows + 1, 1 << 10},
	} {
		t.Run(test.what, func(t *testing.T) {
			ctx, path := context.Background(), t.TempDir()
			open := func() *DB {
				t.Helper()
				db, err := Open(Options{Path: path, Tuning: test.tuning})
				if err != nil {
					t.Fatal(err)
				}
				return db
			}
			db := open()
			tables := testDerived(types.Derivation{Created: 1, Generation: 1}, true)
			var rows []string
			for i := range test.rows {
				e := event(fmt.Sprintf("e%04d", i), "x", "1")
				e["text"] = streamS(strings.Repeat("t", test.size))
				putEvents(t, db, e)
				rows = append(rows, e["id"].S+"/1")
			}
			for _, table := range tables {
				if n, err := db.Owned().BuildDerived(ctx, table); err != nil || n != int64(test.rows) {
					t.Fatalf("%s: %d rows, error %v", table, n, err)
				}
			}
			written := make(chan error, 1)
			go func() {
				_, err := db.CompactRange([]byte("a"), []byte("z"), false)
				written <- err
			}()
			select {
			case err := <-written:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("the store cannot write its rows to a file")
			}
			all := "all " + strings.Join(rows, " ")
			wantAnswers(t, "after the rebuild", db.Owned(), tables[:1], all)
			if _, err := db.Owned().BuildDerived(ctx, tables[0]); err != nil { // only in the log this time
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = open()
			defer func() { _ = db.Close() }()
			wantAnswers(t, "after a restart", db.Owned(), tables[:1], all)
		})
	}
}

// TestRebuildWhileRowsMove gives the upper half of the partitions away in the middle of a
// rebuild of three batches. The second one has rows of both halves, the third one only of
// the upper half. Like the write of such a row, a batch must fail then, or wait if the move
// is not over.
func TestRebuildWhileRowsMove(t *testing.T) {
	raw, err := encodeOwnership(ownsLowerHalf(t))
	requireLockTestSuccess(t, err)
	give := func(db *DB) {
		b := db.Batch()
		defer b.Close()
		requireLockTestSuccess(t, b.Set(storage.OwnershipKey, raw, nil))
		requireLockTestSuccess(t, db.ApplyCommittedBatch(b.Repr(), nil))
	}
	const events = 3 * derivedBatchRows
	for _, kind := range []int{0, 2} { // a view with a row for each event, and one with sums
		for _, when := range []string{"before the batch enters the log", "before the batch is applied", "not yet"} {
			table := testDerived(types.Derivation{Created: 2, Generation: 2}, true)[kind]
			t.Run(table.Name+", "+when, func(t *testing.T) {
				db, cat := openDeriving(t)
				leader := lead(db, 1)
				cat.set(1)
				var lower int64
				for i := range events {
					id := fmt.Sprintf("e%04d", i)
					putEvents(t, db, event(id, "x", "1"))
					if !upperHalf.Contains(storage.TokenForPK([]byte(id))) {
						lower++
					}
				}
				cat.set(2, table)
				requireLockTestSuccess(t, db.NoteCatalog())

				var batches atomic.Int64
				held := make(chan func(), 1)
				leader.before = func(entry []byte) {
					derivedRow, _ := storage.PrefixDerived(table.Name)
					if !bytes.Contains(entry, derivedRow) {
						return
					}
					switch n := batches.Add(1); {
					case n == 3 && when == "before the batch is applied":
						give(db) // no later batch would find out
					case n == 1 && when == "not yet":
						go func() { held <- db.HoldRange(upperHalf) }()
						for db.gate.TryRLock() { // until it waits for this batch, before all others
							db.gate.RUnlock()
							time.Sleep(time.Millisecond)
						}
					}
				}
				leader.applied = func(int64) {
					if batches.Load() == 1 && when == "before the batch enters the log" {
						give(db)
					}
				}
				type result struct {
					rows int64
					err  error
				}
				built := make(chan result, 1)
				go func() {
					rows, err := db.Owned().BuildDerived(context.Background(), table)
					built <- result{rows, err}
				}()
				if when == "not yet" {
					release := <-held
					select {
					case r := <-built:
						t.Fatalf("the rebuild did not wait: %+v", r)
					case <-time.After(50 * time.Millisecond):
					}
					if n := batches.Load(); n != 1 {
						t.Errorf("%d batches before the end of the move", n)
					}
					release()
					if r := <-built; r.err != nil || r.rows != events {
						t.Errorf("the rebuild: %+v", r)
					}
					return
				}
				want := int64(3)
				if when == "before the batch enters the log" {
					want = 1
				}
				if r := <-built; !errors.Is(r.err, ErrNotOwner) || batches.Load() != want {
					t.Fatalf("the rebuild ended with %+v after %d batches, want ErrNotOwner and %d", r, batches.Load(), want)
				}
				if rows, err := db.Owned().BuildDerived(context.Background(), table); err != nil || rows != lower {
					t.Errorf("the next rebuild has %d rows, error %v, want %d", rows, err, lower)
				}
				if kind == 2 {
					wantAnswers(t, "after the next rebuild", db.Owned(), []*derived.Table{table}, fmt.Sprintf("totals %d:%d", lower, lower))
				}
			})
		}
	}
}

// TestBuildWaitsForOldWrites: a write that began before the catalog had a view does not know of it, and can end only
// after the build has begun. The view must have its row, too.
func TestBuildWaitsForOldWrites(t *testing.T) {
	db, cat := openDeriving(t)
	leader := lead(db, 1)
	cat.set(1)
	putEvents(t, db, event("a", "o", "1"))
	var held atomic.Bool
	inLog, goOn := make(chan struct{}), make(chan struct{})
	leader.before = func([]byte) {
		if held.CompareAndSwap(false, true) {
			close(inLog)
			<-goOn
		}
	}
	wrote := make(chan error, 1)
	go func() { wrote <- db.PutItemWith(eventsTable, event("late", "o", "2"), PutOptions{}) }()
	<-inLog
	tables := slices.Delete(testDerived(types.Derivation{Created: 2, Generation: 2}, true), 1, 2) // a build does not know which row is the newest
	cat.set(2, tables...)
	built := make(chan error, 1)
	go func() {
		var errs []error
		for _, table := range tables {
			_, err := db.Owned().BuildDerived(context.Background(), table)
			errs = append(errs, err)
		}
		built <- errors.Join(errs...)
	}()
	select {
	case err := <-built:
		t.Errorf("the build did not wait for the write (%v)", err)
		built <- nil
	case <-time.After(50 * time.Millisecond):
	}
	close(goOn)
	if err := errors.Join(<-wrote, <-built); err != nil {
		t.Fatal(err)
	}
	wantAnswers(t, "after the first build", db.Owned(), tables, "all a/1 late/2; totals 2:3; owners a/1 late/2")
}

// TestWritesFollowTheTableAsItIs: a node learns a change of a table from another one, and can
// have read the older description just before a write. The rows would never expire, or be
// missing in an index or a stream.
func TestWritesFollowTheTableAsItIs(t *testing.T) {
	was, is := eventsTable, eventsTable
	is.TTLAttribute = "n"
	is.GSIs = []types.GSIDescriptor{{Name: "by_owner", KeySchema: types.KeySchema{PK: "owner"}}}
	is.StreamSpecification = &types.StreamSpecification{StreamEnabled: true, StreamViewType: "NEW_AND_OLD_IMAGES"}
	item, key := event("a", "o", "5"), types.Item{"id": streamS("a")}
	puts := map[string]func(db *DB) error{
		"PutItemWith": func(db *DB) error { return db.PutItemWith(was, item, PutOptions{}) },
		"PutItemFunc": func(db *DB) error {
			_, err := db.PutItemFunc(was, item, PutOptions{}, nil)
			return err
		},
		"UpdateItemFunc": func(db *DB) error {
			_, _, err := db.UpdateItemFunc(was, key, func(types.Item) (types.Item, error) { return item, nil })
			return err
		},
		"AtomicUpdate": func(db *DB) error {
			_, err := db.AtomicUpdate(was, key, AtomicOptions{Actions: []AtomicAction{
				{Kind: AtomicActionSet, Attribute: "owner", Value: item["owner"]}, {Kind: AtomicActionSet, Attribute: "n", Value: item["n"]},
			}})
			return err
		},
		"BatchWriteItem": func(db *DB) error {
			return db.BatchWriteItem(was, []BatchOp{{Op: BatchOpPut, Item: item}, {Op: BatchOpDelete, Key: types.Item{"id": streamS("b")}}})
		},
	}
	deletes := map[string]func(db *DB) error{
		"DeleteItemWith": func(db *DB) error { return db.DeleteItemWith(was, key, DeleteOptions{}) },
		"DeleteItemFunc": func(db *DB) error {
			_, err := db.DeleteItemFunc(was, key, nil)
			return err
		},
		"BatchWriteItem": func(db *DB) error { return db.BatchWriteItem(was, []BatchOp{{Op: BatchOpDelete, Key: key}}) },
		"a sweep": func(db *DB) error {
			sweep := ttlSweep{r: NewReaper(db, nil, nil, ReaperConfig{}), td: was, now: time.Now()}
			victims, err := sweep.r.collectVictims(context.Background(), was, uint64(sweep.now.Unix()))
			if err != nil {
				return err
			}
			return sweep.group(context.Background(), victims, [][]byte{storage.KeyPrimary("events", []byte("a"), nil)})
		},
	}
	has := func(t *testing.T, db *DB, what string, rows int) {
		t.Helper()
		count := func(lower, upper []byte) (n int) {
			it, err := db.Iter(lower, upper)
			if err != nil {
				t.Fatal(err)
			}
			defer it.Close()
			for ok := it.First(); ok; ok = it.Next() {
				n++
			}
			return n
		}
		got := [3]int{count(storage.PrefixPrimaryAll("events")), count(storage.PrefixGSIByPK("events", "by_owner", []byte("o"))), count(storage.PrefixTTLBefore("events", 1<<40))}
		if got != [3]int{rows, rows, rows} {
			t.Errorf("%s: %d rows, %d entries of the index, %d of the TTL; want %d of each", what, got[0], got[1], got[2], rows)
		}
	}
	for put, do := range puts {
		for del, undo := range deletes {
			t.Run(put+", "+del, func(t *testing.T) {
				db := openChangeLogTestDBWithOptions(t, Options{ChangeLogMode: ChangeLogModeStreamsOnly})
				cat := &testCatalog{table: &is}
				db.SetDerivedTables(cat)
				if err := do(db); err != nil {
					t.Fatal(err)
				}
				has(t, db, "after "+put, 1)
				if err := undo(db); err != nil {
					t.Fatal(err)
				}
				has(t, db, "after "+del, 0)
				records := 2
				if put == "BatchWriteItem" {
					records++ // of the row that is not there
				}
				if got, err := db.CurrentChangeIndex(); err != nil || got > uint64(records) || got < 2 {
					t.Errorf("the stream has %d records, %v; want 2", got, err)
				}
			})
		}
	}
}

// TestSweepAfterAnotherTTL: the old pointers say when a row expires by an attribute that does
// not count any more. The value of the new one is not even a time in some rows.
func TestSweepAfterAnotherTTL(t *testing.T) {
	db := openChangeLogTestDBWithOptions(t, Options{})
	td := eventsTable
	td.TTLAttribute = "n"
	if err := db.PutItemWith(td, event("a", "o", "5"), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, attribute := range []string{"owner", ""} { // a text; no TTL
		now := td
		now.TTLAttribute = attribute
		sweep := ttlSweep{r: NewReaper(db, nil, nil, ReaperConfig{}), td: now, now: time.Now()}
		if err := sweep.r.sweepTable(context.Background(), now, sweep.now); err != nil {
			t.Fatalf("TTL %q: %v", attribute, err)
		}
		if left, err := sweep.r.collectVictims(context.Background(), now, uint64(sweep.now.Unix())); err != nil || len(left) > 0 {
			t.Errorf("TTL %q: %d pointers are left, %v", attribute, len(left), err)
		}
		if _, err := db.GetItem("events", td.KeySchema, types.Item{"id": streamS("a")}); err != nil {
			t.Errorf("TTL %q: the row is gone: %v", attribute, err)
		}
	}
}

// TestBetween reads for a visitor that keeps the rows until they are taken. When a read ends,
// no row may be left with it, whether the visitor wanted them all or not. The read ends with
// what the one that takes them says.
func TestBetween(t *testing.T) {
	db, cat := openDeriving(t)
	tables := testDerived(types.Derivation{Created: 1, Generation: 1, Built: 1}, true)
	cat.set(1, tables...)
	inMemory := types.TableDescriptor{Name: "memory", KeySchema: eventsTable.KeySchema, StorageClass: types.StorageClassMemory}
	for i := range 40 {
		item := event(fmt.Sprintf("%02d", i), fmt.Sprintf("%02d", i%20), "1")
		putEvents(t, db, item)
		if err := db.PutItemWith(inMemory, item, PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	type read func(r PartReader, visit func() (more bool)) error
	table := func(name string) read {
		return func(r PartReader, visit func() bool) error {
			return r.VisitTableCtx(context.Background(), name, func(_, _ []byte) (bool, error) { return visit(), nil })
		}
	}
	rows := map[string]int{"events": 40, "memory": 40, "all": 40, "newest": 20, "totals": 20, "owners": 40}
	reads := map[string]read{"events": table("events"), "memory": table("memory")}
	for _, d := range tables {
		reads[d.Name] = func(r PartReader, visit func() bool) error {
			return r.VisitDerived(context.Background(), d, nil, nil, false, func([]byte, storage.Derived) (bool, error) { return visit(), nil })
		}
	}
	for name, read := range reads {
		for _, want := range []int{1, 7, rows[name]} {
			kept, taken := 0, 0
			err := read(db.Owned().Between(func() error {
				taken += kept
				kept = 0
				return nil
			}), func() bool {
				kept++
				return taken+kept < want
			})
			if err != nil || taken != want || kept != 0 {
				t.Errorf("%s: %d rows are taken and %d left, want %d; %v", name, taken, kept, want, err)
			}
		}
		full := errors.New("no more room")
		if err := read(db.Owned().Between(func() error { return full }), func() bool { return true }); !errors.Is(err, full) {
			t.Errorf("%s: the read ends with %v, want %v", name, err, full)
		}
	}
}
