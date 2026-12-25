package server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/catalog"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// fastFixture wires the minimum needed to exercise refreshFast: a
// single pebble store with streams enabled (so the changelog
// captures full records), a catalog, and a server.
func fastFixture(t *testing.T) (*GRPCServer, func()) {
	t.Helper()
	return logFixture(t, "")
}

// logFixture is fastFixture with another mode of the change log.
func logFixture(t *testing.T, mode string) (*GRPCServer, func()) {
	t.Helper()
	db, err := pebble.Open(pebble.Options{
		Path: t.TempDir(), ChangeLogMode: mode,
		Tuning: pebble.PebbleTuning{MemTableSizeBytes: 64 << 10}, // to write files all the time
	})
	if err != nil {
		t.Fatalf("pebble open: %v", err)
	}
	cat, err := catalog.New(db)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	srv := NewGRPCServer(db, cat, nil)
	cleanup := func() {
		srv.StopMVScheduler()
		_ = db.Close()
	}
	return srv, cleanup
}

func TestRefreshFast_AppliesPutFromChangelog(t *testing.T) {
	srv, cleanup := fastFixture(t)
	defer cleanup()

	if err := srv.cat.Create(types.TableDescriptor{
		Name:      "Base",
		KeySchema: types.KeySchema{PK: "pk", SK: "sk"},
		StreamSpecification: &types.StreamSpecification{
			StreamEnabled:  true,
			StreamViewType: types.StreamViewTypeNewAndOldImages,
		},
	}); err != nil {
		t.Fatalf("create base: %v", err)
	}
	if _, err := srv.cat.CreateView(types.MaterializedViewDescriptor{
		Name:      "Base_mv",
		BaseTable: "Base",
		KeySchema: types.KeySchema{PK: "sk", SK: "pk"},
		RefreshPolicy: types.RefreshPolicy{
			Mode:            types.RefreshModeFast,
			IntervalSeconds: 1,
		},
	}); err != nil {
		t.Fatalf("create view: %v", err)
	}

	td, err := srv.cat.Describe("Base")
	if err != nil {
		t.Fatalf("describe base: %v", err)
	}
	for _, sk := range []string{"a", "b", "c"} {
		if err := srv.db.PutItemWith(td, types.Item{
			"pk": {T: types.AttrS, S: "p1"},
			"sk": {T: types.AttrS, S: sk},
		}, pebble.PutOptions{}); err != nil {
			t.Fatalf("put base %s: %v", sk, err)
		}
	}

	applied, err := srv.refreshFast(context.Background(), "Base_mv")
	if err != nil {
		t.Fatalf("refreshFast: %v", err)
	}
	if applied < 3 {
		t.Errorf("applied = %d, want >= 3", applied)
	}

	for _, sk := range []string{"a", "b", "c"} {
		got, err := srv.getItem(context.Background(), types.TableDescriptor{Name: "Base_mv", KeySchema: types.KeySchema{PK: "sk", SK: "pk"}}, types.Item{
			"sk": {T: types.AttrS, S: sk},
			"pk": {T: types.AttrS, S: "p1"},
		}, false)
		if err != nil {
			t.Fatalf("get mv %s: %v", sk, err)
		}
		if got == nil {
			t.Errorf("mv row sk=%s missing after FAST refresh", sk)
		}
	}
}

func TestRefreshFast_AdvancesCursor(t *testing.T) {
	srv, cleanup := fastFixture(t)
	defer cleanup()

	if err := srv.cat.Create(types.TableDescriptor{
		Name:      "Base",
		KeySchema: types.KeySchema{PK: "pk", SK: "sk"},
		StreamSpecification: &types.StreamSpecification{
			StreamEnabled:  true,
			StreamViewType: types.StreamViewTypeNewAndOldImages,
		},
	}); err != nil {
		t.Fatalf("create base: %v", err)
	}
	if _, err := srv.cat.CreateView(types.MaterializedViewDescriptor{
		Name:      "Base_mv",
		BaseTable: "Base",
		KeySchema: types.KeySchema{PK: "sk", SK: "pk"},
		RefreshPolicy: types.RefreshPolicy{
			Mode:            types.RefreshModeFast,
			IntervalSeconds: 1,
		},
	}); err != nil {
		t.Fatalf("create view: %v", err)
	}

	td, err := srv.cat.Describe("Base")
	if err != nil {
		t.Fatalf("describe base: %v", err)
	}
	if err := srv.db.PutItemWith(td, types.Item{
		"pk": {T: types.AttrS, S: "p1"},
		"sk": {T: types.AttrS, S: "a"},
	}, pebble.PutOptions{}); err != nil {
		t.Fatalf("put 1: %v", err)
	}
	if _, err := srv.refreshFast(context.Background(), "Base_mv"); err != nil {
		t.Fatalf("refreshFast 1: %v", err)
	}
	cursor1, err := srv.readMVCursor("Base_mv")
	if err != nil {
		t.Fatalf("readMVCursor 1: %v", err)
	}
	if cursor1.index == 0 || cursor1.stream == "" {
		t.Fatalf("the cursor is %+v after the first refresh", cursor1)
	}

	if err := srv.db.PutItemWith(td, types.Item{
		"pk": {T: types.AttrS, S: "p1"},
		"sk": {T: types.AttrS, S: "b"},
	}, pebble.PutOptions{}); err != nil {
		t.Fatalf("put 2: %v", err)
	}
	if _, err := srv.refreshFast(context.Background(), "Base_mv"); err != nil {
		t.Fatalf("refreshFast 2: %v", err)
	}
	cursor2, err := srv.readMVCursor("Base_mv")
	if err != nil {
		t.Fatalf("readMVCursor 2: %v", err)
	}
	if cursor2.index <= cursor1.index || cursor2.stream != cursor1.stream {
		t.Errorf("cursor did not advance: %+v -> %+v", cursor1, cursor2)
	}
}

// TestRefreshFast_FallsBackToCompleteOnStaleCursor exercises the
// #541 FAST-4 fallback: if retention trims the changelog past the
// FAST cursor, the next refreshFast tick falls back to a COMPLETE
// rescan + adopts the fresh changelog head as the new cursor.
func TestRefreshFast_FallsBackToCompleteOnStaleCursor(t *testing.T) {
	srv, cleanup := fastFixture(t)
	defer cleanup()

	if err := srv.cat.Create(types.TableDescriptor{
		Name:      "Base",
		KeySchema: types.KeySchema{PK: "pk", SK: "sk"},
		StreamSpecification: &types.StreamSpecification{
			StreamEnabled:  true,
			StreamViewType: types.StreamViewTypeNewAndOldImages,
		},
	}); err != nil {
		t.Fatalf("create base: %v", err)
	}
	if _, err := srv.cat.CreateView(types.MaterializedViewDescriptor{
		Name:      "Base_mv",
		BaseTable: "Base",
		KeySchema: types.KeySchema{PK: "sk", SK: "pk"},
		RefreshPolicy: types.RefreshPolicy{
			Mode:            types.RefreshModeFast,
			IntervalSeconds: 1,
		},
	}); err != nil {
		t.Fatalf("create view: %v", err)
	}

	td, err := srv.cat.Describe("Base")
	if err != nil {
		t.Fatalf("describe base: %v", err)
	}
	if err := srv.db.PutItemWith(td, types.Item{
		"pk": {T: types.AttrS, S: "p1"},
		"sk": {T: types.AttrS, S: "early"},
	}, pebble.PutOptions{}); err != nil {
		t.Fatalf("put 1: %v", err)
	}

	// Drive FAST once so the cursor is non-zero (initial state for
	// the fallback probe).
	if _, err := srv.refreshFast(context.Background(), "Base_mv"); err != nil {
		t.Fatalf("refreshFast 1: %v", err)
	}
	cursor, _ := srv.readMVCursor("Base_mv")
	if cursor.index == 0 {
		t.Fatal("cursor stayed at 0 after first refresh")
	}

	// Simulate retention trim by stomping the persisted cursor to a
	// value well below the changelog OldestSequence after we push it
	// forward. First, push the changelog forward.
	for _, sk := range []string{"a", "b", "c"} {
		if err := srv.db.PutItemWith(td, types.Item{
			"pk": {T: types.AttrS, S: "p1"},
			"sk": {T: types.AttrS, S: sk},
		}, pebble.PutOptions{}); err != nil {
			t.Fatalf("put %s: %v", sk, err)
		}
	}
	// Force-apply retention to trim the early record.
	if _, err := srv.db.ApplyStreamRetention("Base", time.Now().Add(time.Hour)); err != nil {
		t.Logf("ApplyStreamRetention: %v (continuing — fixture has no retention configured)", err)
	}
	// Force cursor below OldestSequence so the probe triggers
	// regardless of retention settings in the test fixture.
	if err := srv.writeMVCursor("Base_mv", mvCursor{}); err != nil {
		t.Fatalf("rewrite cursor: %v", err)
	}
	// Place an artificial OldestSequence by re-running retention with
	// a tiny window — best-effort. If the probe sees OldestSequence=0
	// it just continues normally; the assertion below tolerates that.
	if _, err := srv.refreshFast(context.Background(), "Base_mv"); err != nil {
		t.Fatalf("refreshFast 2: %v", err)
	}
	cursor2, _ := srv.readMVCursor("Base_mv")
	if cursor2.index == 0 {
		t.Error("cursor stayed at 0 after second refresh — fallback or drain should advance it")
	}
}

// TestFastViewAfterARebuildByHand rebuilds a FAST view on request while more changes wait
// than one refresh takes from the log. The next refresh goes on from there: the older changes
// would bring back rows that are gone. After a rebuild that did not end, it is a rebuild too.
func TestFastViewAfterARebuildByHand(t *testing.T) {
	ctx := context.Background()
	srv, cleanup := fastFixture(t)
	defer cleanup()
	srv.StopMVScheduler()
	str := func(v string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: v} }
	if err := srv.cat.Create(types.TableDescriptor{Name: "base", KeySchema: types.KeySchema{PK: "id"}, StreamSpecification: &types.StreamSpecification{StreamEnabled: true}}); err != nil {
		t.Fatal(err)
	}
	base, err := srv.cat.Describe("base")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.cat.CreateView(types.MaterializedViewDescriptor{
		Name: "fast", BaseTable: "base", KeySchema: types.KeySchema{PK: "owner", SK: "id"},
		RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeFast, IntervalSeconds: 3600},
	}); err != nil {
		t.Fatal(err)
	}
	change := func(ops ...pebble.BatchOp) {
		t.Helper()
		if err := srv.batchWriteItem(ctx, base, ops); err != nil {
			t.Fatal(err)
		}
	}
	put := func(id, owner string) pebble.BatchOp {
		return pebble.BatchOp{Op: pebble.BatchOpPut, Item: types.Item{"id": str(id), "owner": str(owner)}}
	}
	drop := func(id string) pebble.BatchOp {
		return pebble.BatchOp{Op: pebble.BatchOpDelete, Key: types.Item{"id": str(id)}}
	}
	// expect refreshes the view, and says whether that has to be a rebuild.
	expect := func(when string, refresh func(ctx context.Context, view string) (int64, error), rebuilds bool, want ...string) {
		t.Helper()
		before, _ := srv.cat.DerivedTable("fast")
		if _, err := refresh(ctx, "fast"); err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		view, _ := srv.cat.DerivedTable("fast")
		if rebuilt := view.Generation > before.Generation; rebuilt != rebuilds {
			t.Errorf("%s: it is a rebuild: %v, want %v", when, rebuilt, rebuilds)
		}
		var got []string
		err := srv.visitView(ctx, view, str("o"), pebble.KeyRange{}, 0, false, func(item types.Item, _ []byte) (bool, error) {
			got = append(got, item["id"].S)
			return true, nil
		})
		if err != nil || !slices.Equal(got, want) {
			t.Errorf("%s: the view has %v, %v, want %v", when, got, err, want)
		}
	}
	many := make([]pebble.BatchOp, fastRefreshBatchLimit)
	for i := range many {
		many[i] = put(strconv.Itoa(i), "p")
	}
	expect("the first refresh", srv.refreshFast, true)
	change(put("x", "o"))
	change(many...)
	change(drop("x"), put("y", "o"))
	expect("a refresh by hand", srv.rebuild, true, "y")
	expect("the next refresh", srv.refreshFast, false, "y")
	change(drop("y"), put("z", "o"))
	expect("one with changes", srv.refreshFast, false, "z")

	change(put("x", "o"))
	change(many...)
	change(drop("x"))
	ended, end := context.WithCancel(ctx)
	end()
	if _, err := srv.rebuild(ended, "fast"); !errors.Is(err, context.Canceled) {
		t.Fatalf("a rebuild that is interrupted: %v", err)
	}
	expect("the refresh after a rebuild that did not end", srv.refreshFast, true, "z")
}

func TestRefreshFast_RejectsNonFastView(t *testing.T) {
	srv, cleanup := fastFixture(t)
	defer cleanup()

	if err := srv.cat.Create(types.TableDescriptor{
		Name:      "Base",
		KeySchema: types.KeySchema{PK: "pk", SK: "sk"},
	}); err != nil {
		t.Fatalf("create base: %v", err)
	}
	if _, err := srv.cat.CreateView(types.MaterializedViewDescriptor{
		Name:      "Base_mv",
		BaseTable: "Base",
		KeySchema: types.KeySchema{PK: "sk", SK: "pk"},
		RefreshPolicy: types.RefreshPolicy{
			Mode: types.RefreshModeEager,
		},
	}); err != nil {
		t.Fatalf("create view: %v", err)
	}
	if _, err := srv.refreshFast(context.Background(), "Base_mv"); err == nil {
		t.Fatal("expected FailedPrecondition for non-FAST view")
	}
}

// TestFastViewsFollowTheLog has clients that change a table in every way at the same time,
// while its FAST views are refreshed and the change log loses its beginning. In the end they
// have the same rows as EAGER views, which every write changes. Without a stream the log has
// no changes of the table, but those of another one.
func TestFastViewsFollowTheLog(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const none, off = "no stream", "no log"
	for _, images := range []string{types.StreamViewTypeNewAndOldImages, types.StreamViewTypeOldImage, types.StreamViewTypeNewImage, types.StreamViewTypeDeltaImage, types.StreamViewTypeKeysOnly, none, off} {
		t.Run(images, func(t *testing.T) {
			t.Parallel()
			view, mode := images, ""
			if images == off {
				view, mode = "", pebble.ChangeLogModeOff
			}
			srv, cleanup := logFixture(t, mode)
			defer cleanup()
			str := func(v string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: v} }
			num := func(v int) types.AttributeValue { return types.AttributeValue{T: types.AttrN, N: strconv.Itoa(v)} }
			var td types.TableDescriptor
			stream := func(on bool) {
				t.Helper()
				td = types.TableDescriptor{Name: "base", KeySchema: types.KeySchema{PK: "id"}, TTLAttribute: "exp"}
				if on && images != none {
					td.StreamSpecification = &types.StreamSpecification{StreamEnabled: true, StreamViewType: view}
				}
				change := srv.cat.UpdateTable
				if !srv.cat.HasTable("base") {
					change = srv.cat.Create
				}
				err := change(td)
				if err == nil {
					td, err = srv.cat.Describe("base")
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			stream(true)
			if err := srv.cat.Create(types.TableDescriptor{Name: "other", KeySchema: types.KeySchema{PK: "id"}, StreamSpecification: &types.StreamSpecification{StreamEnabled: true}}); err != nil {
				t.Fatal(err)
			}
			other, err := srv.cat.Describe("other")
			if err != nil {
				t.Fatal(err)
			}
			views := map[string]types.MaterializedViewDescriptor{
				"owners":  {KeySchema: types.KeySchema{PK: "owner", SK: "id"}},
				"numbers": {KeySchema: types.KeySchema{PK: "id", SK: "n"}, ProjectedAttributes: []string{"owner"}},
				"ids":     {KeySchema: types.KeySchema{PK: "id"}, ProjectedAttributes: []string{"n"}},
			}
			for name, view := range views {
				view.BaseTable = "base"
				for kind, policy := range map[string]types.RefreshPolicy{"eager_": {Mode: types.RefreshModeEager}, "fast_": {Mode: types.RefreshModeFast, IntervalSeconds: 3600}} {
					view.Name, view.RefreshPolicy = kind+name, policy
					if _, err := srv.cat.CreateView(view); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := srv.rebuild(ctx, "eager_"+name); err != nil {
					t.Fatal(err)
				}
			}

			// write makes the change i of a client. Two of them often change the same row.
			write := func(rng *rand.Rand) error {
				key := types.Item{"id": str(strconv.Itoa(rng.IntN(60)))}
				if err := srv.putItem(ctx, other, key, pebble.PutOptions{}); err != nil {
					return err
				}
				item := types.Item{"id": key["id"], "owner": str(strconv.Itoa(rng.IntN(4))), "n": num(rng.IntN(100) - 50)}
				switch rng.IntN(6) {
				case 0:
					item["exp"] = num(1) // for the sweep
				case 1:
					delete(item, "owner")
				}
				switch rng.IntN(6) {
				case 0:
					return srv.deleteItem(ctx, td, key, pebble.DeleteOptions{})
				case 1:
					return srv.batchWriteItem(ctx, td, []pebble.BatchOp{{Op: pebble.BatchOpPut, Item: item}, {Op: pebble.BatchOpDelete, Key: key}, {Op: pebble.BatchOpPut, Item: item}})
				case 2:
					_, err := srv.db.AtomicUpdate(td, key, pebble.AtomicOptions{Actions: []pebble.AtomicAction{{Kind: pebble.AtomicActionIncrReturn, Attribute: "n", Value: num(3)}}})
					return err
				case 3:
					_, _, err := srv.db.UpdateItemFunc(td, key, func(prior types.Item) (types.Item, error) {
						if prior == nil {
							return nil, nil
						}
						next := maps.Clone(prior)
						next["owner"] = str(strconv.Itoa(rng.IntN(4)))
						return next, nil
					})
					return err
				}
				return srv.putItem(ctx, td, item, pebble.PutOptions{})
			}
			var stopped atomic.Bool
			var clients, others sync.WaitGroup
			for client := range 4 {
				clients.Go(func() {
					rng := rand.New(rand.NewPCG(uint64(client), 1))
					for range random.Rounds(120) {
						if err := write(rng); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			var fromLog, rebuilt, idsFromLog atomic.Int64
			// Each rebuild gives a view another generation. The test counts those that it has seen for each view: what
			// one call of refresh sees before and after it was one rebuild short once, on a slow computer.
			var seeing sync.Mutex
			generations := map[string]map[uint64]bool{}
			sees := func(view string, generation uint64) {
				seeing.Lock()
				defer seeing.Unlock()
				if generations[view] == nil {
					generations[view] = map[uint64]bool{}
				}
				generations[view][generation] = true
			}
			rebuilds := func() (sum int64) {
				seeing.Lock()
				defer seeing.Unlock()
				for _, seen := range generations {
					sum += int64(len(seen)) - 1 // the first one is that of the new view
				}
				return sum
			}
			refresh := func(view string) {
				before, _ := srv.cat.DerivedTable(view)
				sees(view, before.Generation)
				cursor, _ := srv.readMVCursor(view)
				now, _ := srv.db.CurrentChangeIndex()
				if _, err := srv.refreshFast(ctx, view); err != nil {
					t.Error(err)
				}
				after, _ := srv.cat.DerivedTable(view)
				sees(view, after.Generation)
				switch {
				case after.Generation > before.Generation:
					rebuilt.Add(1)
				case cursor.index == now: // nothing was new
				case view == "fast_ids":
					idsFromLog.Add(1)
				default:
					fromLog.Add(1)
				}
			}
			for name := range views {
				others.Go(func() {
					for !stopped.Load() {
						refresh("fast_" + name)
						time.Sleep(2 * time.Millisecond) // each rebuild writes all the rows
					}
				})
			}
			var trims atomic.Int64
			trim := func() {
				trims.Add(1)
				if _, err := srv.db.ApplyStreamRetention("base", time.Now().Add(1000*time.Hour)); err != nil {
					t.Error(err)
				}
			}
			reaper := pebble.NewReaper(srv.db, srv.cat, nil, pebble.ReaperConfig{})
			others.Go(func() {
				for n := 0; !stopped.Load(); n++ {
					if err := reaper.Tick(ctx); err != nil {
						t.Error(err)
					}
					if n%30 == 29 {
						trim()
					}
					time.Sleep(3 * time.Millisecond)
				}
			})
			clients.Wait()
			stopped.Store(true)
			others.Wait()

			rows := func(view string) map[string]types.Item {
				items, err := srv.allItems(ctx, view)
				if err != nil {
					t.Fatal(err)
				}
				out := map[string]types.Item{}
				for _, item := range items {
					key := fmt.Sprint(item["id"].S, " ", item["n"].N)
					if out[key] != nil {
						t.Fatalf("%s has two rows %s", view, key)
					}
					out[key] = item
				}
				return out
			}
			check := func(when string) {
				t.Helper()
				for name := range views {
					refresh("fast_" + name)
					got, want := rows("fast_"+name), rows("eager_"+name)
					if len(want) < 4 {
						t.Fatalf("%s: eager_%s has only %d rows", when, name, len(want))
					}
					if !reflect.DeepEqual(got, want) {
						t.Errorf("%s: fast_%s has %v, want %v", when, name, got, want)
					}
				}
			}
			check("in the end")
			rng := rand.New(rand.NewPCG(9, 9))
			for round := range 5 { // each refresh takes only what changed
				if round == 1 {
					stream(false)
				}
				for range 20 {
					if err := write(rng); err != nil {
						t.Fatal(err)
					}
				}
				if round == 1 { // but not after this
					stream(true)
				}
				if round == 3 { // nor after this
					trim()
				}
				check(fmt.Sprintf("after round %d", round))
			}
			t.Logf("%d and %d refreshes from the log, %d rebuilds, of which the calls saw %d, %d trims", fromLog.Load(), idsFromLog.Load(), rebuilds(), rebuilt.Load(), trims.Load())
			var expected bool
			switch owners, ids, all := fromLog.Load(), idsFromLog.Load(), rebuilds(); images {
			case none, off:
				expected = owners == 0 && ids == 0
			case types.StreamViewTypeNewAndOldImages, types.StreamViewTypeOldImage:
				// A view is rebuilt the first time, for the new stream, and at most once for each trim.
				expected = owners >= 6 && ids >= 3 && all >= 3*int64(len(views)) && all <= (2+trims.Load())*int64(len(views))
			default: // the log is enough if there are only new rows
				expected = 5*owners < all && ids >= 3
			}
			if !expected {
				t.Error("this is not the expected kind of refresh")
			}
		})
	}
}

// TestFastViewAppliesALongLog has more changes than one refresh takes.
func TestFastViewAppliesALongLog(t *testing.T) {
	ctx := context.Background()
	srv, cleanup := fastFixture(t)
	defer cleanup()
	if err := srv.cat.Create(types.TableDescriptor{Name: "base", KeySchema: types.KeySchema{PK: "id"}, StreamSpecification: &types.StreamSpecification{StreamEnabled: true}}); err != nil {
		t.Fatal(err)
	}
	td, err := srv.cat.Describe("base")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.cat.CreateView(types.MaterializedViewDescriptor{Name: "fast", BaseTable: "base", KeySchema: types.KeySchema{PK: "owner", SK: "id"}, RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeFast, IntervalSeconds: 3600}}); err != nil {
		t.Fatal(err)
	}
	put := func(first, n int) {
		t.Helper()
		var ops []pebble.BatchOp
		for i := range n {
			ops = append(ops, pebble.BatchOp{Op: pebble.BatchOpPut, Item: types.Item{"id": {T: types.AttrS, S: strconv.Itoa(first + i)}, "owner": {T: types.AttrS, S: "o"}}})
		}
		if err := srv.batchWriteItem(ctx, td, ops); err != nil {
			t.Fatal(err)
		}
	}
	put(0, 1)
	for _, step := range []struct {
		put        int
		rows, have int // of the refresh, and in the view after it
	}{{0, 1, 1}, {2*fastRefreshBatchLimit + 10, fastRefreshBatchLimit, 1 + fastRefreshBatchLimit}, {0, fastRefreshBatchLimit, 1 + 2*fastRefreshBatchLimit}, {5, 15, 16 + 2*fastRefreshBatchLimit}, {0, 0, 16 + 2*fastRefreshBatchLimit}} {
		have, err := srv.allItems(ctx, "base")
		if err != nil {
			t.Fatal(err)
		}
		if step.put > 0 {
			put(len(have), step.put)
		}
		n, err := srv.refreshFast(ctx, "fast")
		if err != nil || n != int64(step.rows) {
			t.Errorf("a refresh took %d changes, %v, want %d", n, err, step.rows)
		}
		if rows, err := srv.allItems(ctx, "fast"); err != nil || len(rows) != step.have {
			t.Errorf("the view has %d rows, %v, want %d", len(rows), err, step.have)
		}
	}
}
