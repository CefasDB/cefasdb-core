package cluster

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	"github.com/CefasDb/cefasdb/pkg/types"
	hraft "github.com/hashicorp/raft"
)

// A mover is one of the ways to give a part of a shard to a new one.
type mover struct {
	name     string
	plan     func(shard uint32) placement.PlacementPlanRequest
	finalize func(m *Manager, from, to uint32, epoch uint64) (moverResult, error)
	phase    func(m *Manager, from, to uint32) (string, error)
}

type moverResult struct {
	phase          string
	copied, tables int64
	deleted        int64
	verification   SplitVerification
}

func movers() []mover {
	return []mover{
		{
			name: "split",
			plan: func(shard uint32) placement.PlacementPlanRequest {
				return placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: shard}
			},
			finalize: func(m *Manager, from, to uint32, epoch uint64) (moverResult, error) {
				r, err := m.FinalizeSplit(context.Background(), SplitFinalizeRequest{ParentShardID: from, ChildShardID: to, ExpectedEpoch: epoch, TimeoutMS: 5000})
				return moverResult{r.Phase, r.CopiedKeys, r.CopiedCatalogKeys, r.DeletedKeys, r.Verification}, err
			},
			phase: func(m *Manager, from, to uint32) (string, error) {
				state, _, err := m.SplitFinalizeState(from, to)
				return string(state.Phase), err
			},
		},
		{
			name: "range move",
			// The middle half of a shard's range, so that two pieces stay.
			plan: func(shard uint32) placement.PlacementPlanRequest {
				width := (uint64(1) << 63) / 4
				start := uint64(shard)<<63 + width
				end := start + 2*width
				return placement.PlacementPlanRequest{Operation: placement.PlacementOperationRangeMove, ShardID: shard, RangeStart: &start, RangeEnd: &end}
			},
			finalize: func(m *Manager, from, to uint32, epoch uint64) (moverResult, error) {
				r, err := m.FinalizeRangeMove(context.Background(), RangeMoveFinalizeRequest{SourceShardID: from, TargetShardID: to, ExpectedEpoch: epoch, TimeoutMS: 5000})
				return moverResult{r.Phase, r.CopiedKeys, r.CopiedCatalogKeys, r.DeletedKeys, r.Verification}, err
			},
			phase: func(m *Manager, from, to uint32) (string, error) {
				state, _, err := m.RangeMoveFinalizeState(from, to)
				return string(state.Phase), err
			},
		},
	}
}

func (mv mover) start(t *testing.T, m *Manager, shard uint32) (plan placement.PlacementPlan, to uint32) {
	t.Helper()
	plan, to, err := mv.tryStart(m, shard)
	if err != nil {
		t.Fatal(err)
	}
	return plan, to
}

func (mv mover) tryStart(m *Manager, shard uint32) (plan placement.PlacementPlan, to uint32, err error) {
	if plan, err = m.PlanPlacement(mv.plan(shard)); err != nil {
		return plan, 0, err
	}
	_, err = m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan, ExpectedEpoch: plan.BeforeEpoch})
	return plan, uint32(len(plan.After.Shards) - 1), err
}

// testRows is a table with indexes, and the version of each row that a client has
// a confirmation for. Different goroutines may use different rows.
type testRows struct {
	td types.TableDescriptor
	// nodes are those of the cluster. A client goes on to the next one if the first
	// does not lead the shard.
	nodes []*Manager
	// partial are nodes without a replica of some shard. They can lead the others.
	partial []*Manager
	// patience is how long it goes on, if not as long as usual.
	patience time.Duration

	mu       sync.Mutex
	versions map[string]int // 0: deleted
}

func newTestRows(t *testing.T, name string, nodes ...*Manager) *testRows {
	t.Helper()
	r := testRowsOf(name, nodes...)
	eventually(t, "create the table", func() error {
		var err error
		for _, m := range nodes {
			shard0, _ := m.Shard(0)
			var cat *catalog.Catalog
			if cat, err = catalog.New(shard0.Storage); err != nil {
				return err
			}
			if err = cat.Create(r.td); err == nil {
				return nil
			}
		}
		return err
	})
	return r
}

// testRowsOf is newTestRows for a table that is there already.
func testRowsOf(name string, nodes ...*Manager) *testRows {
	return &testRows{nodes: nodes, versions: make(map[string]int), td: types.TableDescriptor{
		Name:         name,
		KeySchema:    types.KeySchema{PK: "id"},
		TTLAttribute: "exp",
		GSIs: []types.GSIDescriptor{
			{Name: "by_kind", KeySchema: types.KeySchema{PK: "kind"}},
			{Name: "all_by_kind", KeySchema: types.KeySchema{PK: "kind"}, Projection: types.IndexProjection{Mode: "ALL"}},
		},
	}}
}

func eventually(t *testing.T, what string, do func() error) {
	t.Helper()
	var err error
	for until := time.Now().Add(20 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		if err = do(); err == nil {
			return
		}
	}
	t.Fatalf("%s: %v", what, err)
}

const testKinds = 3

func testRow(id string, version int) types.Item {
	s := func(v string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: v} }
	n := func(v int) types.AttributeValue { return types.AttributeValue{T: types.AttrN, N: fmt.Sprint(v)} }
	return types.Item{"id": s(id), "kind": s(fmt.Sprintf("kind-%d", version%testKinds)), "v": n(version), "exp": n(4_000_000_000 + version)}
}

func versionOf(item types.Item) int {
	v := 0
	_, _ = fmt.Sscan(item["v"].N, &v)
	return v
}

// onLeader runs do on the leader of a partition, like a client that goes on to
// another node when one is not it.
func (r *testRows) onLeader(id string, do func(db *pebble.DB) error) error {
	var err error
	for until := time.Now().Add(cmp.Or(r.patience, 15*time.Second)); time.Now().Before(until); time.Sleep(5 * time.Millisecond) {
		for _, m := range slices.Concat(r.nodes, r.partial) {
			err = m.Route(context.Background(), []byte(id), func(sh *Shard) error {
				if err := sh.Storage.ReadBarrierCtx(context.Background(), time.Second); err != nil {
					return err
				}
				return do(sh.Storage)
			})
			if err == nil || errors.Is(err, types.ErrItemNotFound) {
				return err
			}
		}
		// Right after its start, Raft can be too busy on a slow computer to take a request in time.
		if len(r.nodes) == 1 && !Moving(err) && !errors.Is(err, hraft.ErrEnqueueTimeout) {
			return err
		}
	}
	return err
}

// write puts a version of a row, or deletes the row with version 0. A write that
// fails can have had an effect, but writing the same version again has no other.
func (r *testRows) write(id string, version int) error {
	err := r.onLeader(id, func(db *pebble.DB) error {
		if version == 0 {
			return db.DeleteItemWith(r.td, testRow(id, 0), pebble.DeleteOptions{})
		}
		return db.PutItemWith(r.td, testRow(id, version), pebble.PutOptions{})
	})
	if err != nil {
		return fmt.Errorf("write %s version %d: %w", id, version, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.versions[id] = version
	return nil
}

// writeBatch puts a version of some rows at once, on the node m.
func (r *testRows) writeBatch(m *Manager, ids []string, version int) error {
	pks := make([][]byte, len(ids))
	for i, id := range ids {
		pks[i] = []byte(id)
	}
	err := m.RouteEach(context.Background(), pks, func(sh *Shard, of []int) error {
		ops := make([]pebble.BatchOp, len(of))
		for i, n := range of {
			ops[i] = pebble.BatchOp{Op: pebble.BatchOpPut, Item: testRow(ids[n], version)}
		}
		return sh.Storage.BatchWriteItem(r.td, ops)
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range ids {
		r.versions[id] = version
	}
	return nil
}

// read returns the version of a row, 0 without the row.
func (r *testRows) read(id string) (version int, err error) {
	err = r.onLeader(id, func(db *pebble.DB) error {
		item, err := db.GetItem(r.td.Name, r.td.KeySchema, testRow(id, 0))
		version = versionOf(item)
		return err
	})
	if errors.Is(err, types.ErrItemNotFound) {
		return 0, nil
	}
	return version, err
}

func (r *testRows) confirmed() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.versions)
}

// scan reads every row through the parts of the cluster, on one node: from the
// table (index ""), or from a GSI. A row that it finds twice is an error.
func (r *testRows) scan(m *Manager, index string, parallel bool) (map[string]int, error) {
	found := make(map[string]int)
	var mu sync.Mutex
	kinds := testKinds
	if index == "" {
		kinds = 1
	}
	for kind := range kinds {
		err := m.EachPart(context.Background(), parallel, func(ctx context.Context, sh *Shard, part pebble.Part) error {
			visit := func(_, row []byte) (bool, error) {
				item, err := storage.DecodeItem(row)
				if err != nil {
					return false, err
				}
				mu.Lock()
				defer mu.Unlock()
				id := item["id"].S
				if v, dup := found[id]; dup {
					return false, fmt.Errorf("a scan of %q finds row %s twice, with the versions %d and %d", index, id, v, versionOf(item))
				}
				found[id] = versionOf(item)
				return true, nil
			}
			if index == "" {
				return sh.Storage.Part(part).VisitTableCtx(ctx, r.td.Name, visit)
			}
			return sh.Storage.Part(part).VisitGSICtx(ctx, r.td, index, testRow("", kind)["kind"], pebble.KeyRange{}, visit)
		})
		if err != nil {
			return nil, err
		}
	}
	return found, nil
}

// check compares what the clients see with what they wrote.
func (r *testRows) check(t *testing.T, when string) {
	t.Helper()
	want := r.confirmed()
	for id, version := range want {
		if got, err := r.read(id); err != nil || got != version {
			t.Fatalf("%s: row %s has version %d, error %v, want %d", when, id, got, err, version)
		}
	}
	maps.DeleteFunc(want, func(_ string, version int) bool { return version == 0 })
	for i, m := range r.nodes {
		for _, index := range []string{"", "by_kind", "all_by_kind"} {
			for _, parallel := range []bool{false, true} {
				if len(r.nodes) > 1 { // a follower is a little behind
					eventually(t, when, func() error {
						if got, err := r.scan(m, index, parallel); err != nil || !maps.Equal(got, want) {
							return fmt.Errorf("node %d: a scan of %q returns %d rows, error %v, want %d%s", i, index, len(got), err, len(want), otherVersions(got, want))
						}
						return nil
					})
					continue
				}
				if got, err := r.scan(m, index, parallel); err != nil || !maps.Equal(got, want) {
					t.Fatalf("%s: a scan of %q returns the rows %v, error %v, want %v", when, index, got, err, want)
				}
			}
		}
	}
}

// otherVersions names some rows of which a scan finds another version.
func otherVersions(got, want map[string]int) string {
	some := ""
	for id, version := range want {
		if v, ok := got[id]; ok && v != version && len(some) < 200 {
			some += fmt.Sprintf("; %s has version %d, want %d", id, v, version)
		}
	}
	return some
}

// checkStores checks that each store has the rows of its shard and no others, nor
// their index entries.
func (r *testRows) checkStores(t *testing.T, when string) {
	t.Helper()
	for i, m := range r.nodes {
		want := make(map[uint32]int)
		v := m.now.Load()
		for id, version := range r.confirmed() {
			sh, err := v.owner(storage.TokenForPK([]byte(id)))
			if err != nil {
				t.Fatal(err)
			}
			if version != 0 {
				want[sh.ID] += 4 // the row, two GSI entries, and one of the TTL index
			}
		}
		for _, sh := range v.shards {
			if sh.Storage == nil {
				continue
			}
			eventually(t, when, func() error {
				got, err := countKeys(sh.Storage, func() ([]byte, []byte) { return storage.PrefixTable(r.td.Name) })
				if err != nil {
					return err
				}
				if int(got) != want[sh.ID] {
					return fmt.Errorf("node %d: shard %d (%s) has %d keys of the table, want %d", i, sh.ID, sh.State, got, want[sh.ID])
				}
				return nil
			})
		}
	}
}

// change writes each row, deletes some, and brings some back.
func (r *testRows) change(t *testing.T, version int) {
	t.Helper()
	for i := range 60 {
		v := version
		if (i+version)%7 == 0 {
			v = 0
		}
		if err := r.write(fmt.Sprintf("row-%d", i), v); err != nil {
			t.Fatal(err)
		}
	}
}

// recreate drops the table and creates it again, as a server that leads shard 0 does.
func (r *testRows) recreate(m *Manager) error {
	defer m.LockTables()()
	shard0, _ := m.Shard(0)
	cat, err := catalog.New(shard0.Storage)
	if err != nil {
		return err
	}
	if err := cat.DropSharded(r.td.Name); err != nil && !errors.Is(err, types.ErrTableNotFound) { // or an attempt before has dropped it
		return err
	}
	r.mu.Lock()
	for id := range r.versions {
		r.versions[id] = 0
	}
	r.mu.Unlock()
	err = m.EachPart(context.Background(), true, func(_ context.Context, sh *Shard, part pebble.Part) error {
		return sh.Storage.Part(part).ClearDropped(r.td.Name, func() bool { return false })
	})
	if err != nil {
		return fmt.Errorf("delete the rows: %w", err)
	}
	return cat.Create(r.td)
}

var handoverSteps = []string{phaseCopying, "some copied", "held", phaseCopied, phaseVerified, phasePublishing, "granted", "sealed", phasePublished, phaseCleanup, phaseDone}

// TestDropDuringAHandover drops a table at each step of a handover, and creates it again
// as it was. The new table must have no row of the old one, on no shard.
func TestDropDuringAHandover(t *testing.T) {
	for _, mv := range movers() {
		for _, step := range handoverSteps {
			for _, from := range []uint32{0, 1} {
				t.Run(fmt.Sprintf("%s/%s/shard %d", mv.name, step, from), func(t *testing.T) {
					t.Parallel()
					m := openShards(t, 2)
					rows := newTestRows(t, "events", m)
					rows.change(t, 1)
					plan, to := mv.start(t, m, from)
					rows.change(t, 2)
					recreated, began := make(chan error, 1), false
					m.testStep = func(at string) error {
						if at == step && !began {
							began = true
							go func() { recreated <- rows.recreate(m) }()
						}
						if began && at != "held" && at != "granted" && at != "sealed" { // when nobody can change a table
							recreated <- <-recreated
						}
						if at == phaseCopied {
							rows.change(t, 3) // so that there is something to copy later
						}
						return nil
					}
					if _, err := mv.finalize(m, from, to, plan.AfterEpoch); err != nil {
						t.Fatal(err)
					}
					if !began {
						t.Fatal("there was no such step")
					}
					if err := <-recreated; err != nil {
						t.Fatal(err)
					}
					rows.check(t, "after the handover")
					rows.checkStores(t, "after the handover")
					rows.change(t, 4)
					rows.check(t, "after the handover and more writes")
					rows.checkStores(t, "after the handover and more writes")
				})
			}
		}
	}
}

// checkView checks that a view with a row for each row of the table has their versions.
func (r *testRows) checkView(t *testing.T, cat *catalog.Catalog, name, when string) {
	t.Helper()
	view, ok := cat.DerivedTable(name)
	if !ok {
		t.Fatalf("%s: there is no view %s", when, name)
	}
	got := map[string]int{}
	var mu sync.Mutex
	err := r.nodes[0].EachPart(context.Background(), true, func(ctx context.Context, sh *Shard, part pebble.Part) error {
		return sh.Storage.Part(part).VisitDerived(ctx, view, nil, nil, false, func(_ []byte, row storage.Derived) (bool, error) {
			item, err := storage.DecodeItem(row.Row)
			mu.Lock()
			defer mu.Unlock()
			got[item["id"].S] = versionOf(item)
			return true, err
		})
	})
	want := r.confirmed()
	maps.DeleteFunc(want, func(_ string, version int) bool { return version == 0 })
	if err != nil || !maps.Equal(got, want) {
		t.Errorf("%s: the view has %d rows, error %v, want %d: %v, want %v", when, len(got), err, len(want), got, want)
	}
}

// TestFirstBuildDuringAHandover begins the first build of a view that an earlier version made
// at each step of a handover. That version kept the rows in another way, so nobody sees what
// was there before the build: the rows that move must not be of that time.
func TestFirstBuildDuringAHandover(t *testing.T) {
	for _, mv := range movers() {
		for _, step := range handoverSteps {
			for _, ends := range []string{"at once", "later"} { // if another shard takes longer
				t.Run(fmt.Sprintf("%s/%s/ends %s", mv.name, step, ends), func(t *testing.T) {
					t.Parallel()
					m := openShards(t, 2)
					rows := newTestRows(t, "events", m)
					shard0, _ := m.Shard(0)
					open := func() *catalog.Catalog {
						t.Helper()
						cat, err := catalog.New(shard0.Storage)
						if err != nil {
							t.Fatal(err)
						}
						return cat
					}
					view, err := open().CreateView(types.MaterializedViewDescriptor{
						Name: "kinds", BaseTable: "events", KeySchema: types.KeySchema{PK: "kind", SK: "id"}, RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeEager},
					})
					if err != nil {
						t.Fatal(err)
					}
					view.Derivation = types.Derivation{}
					raw, err := json.Marshal(view)
					if err != nil {
						t.Fatal(err)
					}
					if err := shard0.Storage.Set(storage.KeyMaterializedView(view.Name), raw); err != nil {
						t.Fatal(err)
					}
					cat := open()
					m.OnOpen(func(sh *Shard) { sh.Storage.SetDerivedTables(cat) })
					rows.change(t, 1)
					for i := range 20 { // nobody else changes these
						if err := rows.write(fmt.Sprintf("still-%d", i), 1); err != nil {
							t.Fatal(err)
						}
					}
					plan, to := mv.start(t, m, 1)
					rows.change(t, 2)

					var table *derived.Table
					build := func() (err error) {
						unlock := m.LockTables()
						table, err = cat.StartRebuild(view.Name)
						unlock()
						if err != nil {
							return err
						}
						err = m.EachPart(context.Background(), true, func(ctx context.Context, sh *Shard, part pebble.Part) error {
							_, err := sh.Storage.Part(part).BuildDerived(ctx, table)
							return err
						})
						if err == nil && ends == "at once" {
							err = cat.EndRebuild(table, 0, nil)
						}
						return err
					}
					built, began := make(chan error, 1), false
					m.testStep = func(at string) error {
						if at == step && !began {
							began = true
							go func() { built <- build() }()
						}
						if began && at != "held" && at != "granted" && at != "sealed" { // when nobody can begin a build
							built <- <-built
						}
						if at == phaseCopied {
							rows.change(t, 3) // so that there is something to copy later
						}
						return nil
					}
					if _, err := mv.finalize(m, 1, to, plan.AfterEpoch); err != nil {
						t.Fatal(err)
					}
					if !began {
						t.Fatal("there was no such step")
					}
					if err := <-built; err != nil {
						t.Fatal(err)
					}
					if ends == "later" {
						if err := cat.EndRebuild(table, 0, nil); err != nil {
							t.Fatal(err)
						}
					}
					rows.checkView(t, cat, view.Name, "after the handover and the build")
					rows.change(t, 4)
					rows.checkView(t, cat, view.Name, "after more writes")
				})
			}
		}
	}
}

// TestHandoverStopsAnywhere stops a handover once at each step, then finishes it or
// gives it up, in the same process or after a restart. The rows must be right at
// every moment, also those written meanwhile.
func TestHandoverStopsAnywhere(t *testing.T) {
	turningPoint := slices.Index(handoverSteps, "sealed")
	n := 0
	for _, mv := range movers() {
		for i, step := range handoverSteps {
			for _, from := range []uint32{0, 1} {
				for _, restart := range []bool{false, true} {
					for _, giveUp := range []bool{false, true} {
						if giveUp && mv.name != "split" {
							continue
						}
						if n++; !random.Case(n, 3) {
							continue
						}
						name := fmt.Sprintf("%s/%s/shard %d/restart %v/give up %v", mv.name, step, from, restart, giveUp)
						t.Run(name, func(t *testing.T) {
							t.Parallel()
							testHandoverStop(t, mv, step, from, restart, giveUp, i >= turningPoint)
						})
					}
				}
			}
		}
	}
}

func testHandoverStop(t *testing.T, mv mover, step string, from uint32, restart, giveUp, moved bool) {
	cfg := Config{Root: t.TempDir(), Shards: 2, SelfID: "n1", LogOutput: io.Discard}
	open := func() *Manager {
		m, err := Open(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		return m
	}
	m := open()
	rows := newTestRows(t, "events", m)
	other := newTestRows(t, "empty", m)
	rows.change(t, 1)
	plan, to := mv.start(t, m, from)
	rows.change(t, 2)
	rows.check(t, "before the handover")

	stopped := false
	m.testStep = func(at string) error {
		if at == phaseCopied {
			rows.change(t, 7) // while the handover compares the rows
		}
		if at != step || stopped {
			return nil
		}
		stopped = true
		return errors.New("stopped by the test")
	}
	if _, err := mv.finalize(m, from, to, plan.AfterEpoch); err == nil || !stopped {
		t.Fatalf("the first attempt ends with the error %v, stopped = %v", err, stopped)
	}
	rows.check(t, "after the first attempt")
	rows.change(t, 3)
	rows.check(t, "after the first attempt and more writes")
	epoch := m.RoutingEpoch()

	if restart {
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		m = open()
		rows.nodes, other.nodes = []*Manager{m}, []*Manager{m}
		rows.check(t, "after the restart")
		rows.change(t, 4)
		if m.RoutingEpoch() < epoch {
			t.Fatalf("the restart brings back epoch %d, after %d", m.RoutingEpoch(), epoch)
		}
	}

	if step == phasePublishing || step == "granted" {
		// Only the handover itself knows where the rows are.
		if _, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 1 - from}); err != nil {
			t.Fatal(err)
		} else if _, err := applySplit(m, 1-from); !errors.Is(err, placement.ErrInvalidPlacementPlan) {
			t.Fatalf("another change starts after a handover that stopped in phase %q: error %v", step, err)
		}
	}

	if giveUp {
		result, err := m.RollbackSplit(context.Background(), SplitRollbackRequest{ParentShardID: from, ChildShardID: to})
		if moved {
			if !errors.Is(err, placement.ErrInvalidPlacementPlan) {
				t.Fatalf("give up a split that is done: error %v", err)
			}
		} else {
			if err != nil {
				t.Fatal(err)
			}
			cat := m.Placement()
			if cat.Shards[from].State != placement.ShardStateActive || cat.Shards[to].State != placement.ShardStateDecommissioned || cat.Epoch != result.AfterEpoch || cat.Epoch <= epoch {
				t.Fatalf("after giving up: epoch %d (result %d, before %d), shards %+v", cat.Epoch, result.AfterEpoch, epoch, cat.Shards)
			}
			child, _ := m.Shard(to)
			for name, bounds := range map[string]func() ([]byte, []byte){"rows": storage.PrefixTables, "descriptors": storage.PrefixCatalog} {
				if n, err := countKeys(child.Storage, bounds); err != nil || n != 0 {
					t.Fatalf("the child keeps %d %s, error %v", n, name, err)
				}
			}
			rows.check(t, "after giving up")
			rows.change(t, 5)
			rows.check(t, "after giving up and more writes")
			rows.checkStores(t, "after giving up")
			if _, err := mv.finalize(m, from, to, 0); !errors.Is(err, placement.ErrInvalidPlacementPlan) {
				t.Fatalf("finish a split that was given up: error %v", err)
			}
			_, to = mv.start(t, m, from) // another try, with another shard
		}
	}

	result, err := mv.finalize(m, from, to, 0)
	if err != nil {
		t.Fatalf("the next attempt: %v", err)
	}
	if result.phase != phaseDone || !result.verification.Verified || result.tables != 2 {
		t.Fatalf("result %+v", result)
	}
	if phase, err := mv.phase(m, from, to); err != nil || phase != phaseDone {
		t.Fatalf("the saved phase is %q, error %v", phase, err)
	}
	rows.check(t, "after the handover")
	rows.checkStores(t, "after the handover")
	rows.change(t, 6)
	rows.check(t, "after the handover and more writes")
	rows.checkStores(t, "after the handover and more writes")
	other.check(t, "the empty table")

	// It is done: once more changes nothing.
	epoch = m.RoutingEpoch()
	if again, err := mv.finalize(m, from, to, 0); err != nil || again != result || m.RoutingEpoch() != epoch {
		t.Fatalf("once more: result %+v, error %v, epoch %d, want %+v and epoch %d", again, err, m.RoutingEpoch(), result, epoch)
	}
	if _, err := mv.finalize(m, from, to, 1); !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("once more with an old epoch: error %v", err)
	}
	// And the next one can start, from the new shard.
	grandchild, err := applySplit(m, to)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.FinalizeSplit(context.Background(), SplitFinalizeRequest{ParentShardID: to, ChildShardID: grandchild}); err != nil {
		t.Fatal(err)
	}
	rows.check(t, "after a split of the new shard")
	rows.checkStores(t, "after a split of the new shard")
}

func applySplit(m *Manager, shard uint32) (child uint32, err error) {
	plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: shard})
	if err != nil {
		return 0, err
	}
	_, err = m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan})
	return uint32(len(plan.After.Shards) - 1), err
}

// TestHandoverVerifies loses a row of the new shard behind the back of a handover.
func TestHandoverVerifies(t *testing.T) {
	for _, mv := range movers() {
		t.Run(mv.name, func(t *testing.T) {
			m := openShards(t, 2)
			rows := newTestRows(t, "events", m)
			rows.change(t, 1)
			_, to := mv.start(t, m, 1)
			m.testStep = func(step string) error {
				if step != "held" {
					return nil
				}
				target, _ := m.Shard(to)
				for id := range rows.confirmed() {
					token := storage.TokenForPK([]byte(id))
					n, err := target.Storage.DropRange(context.Background(), pebble.MovedTable{TableDescriptor: rows.td}, placement.TokenRange{Start: token, End: token + 1})
					if err != nil || n > 0 {
						return err
					}
				}
				return errors.New("the new shard has no row to lose")
			}
			_, err := mv.finalize(m, 1, to, 0)
			if !errors.Is(err, placement.ErrInvalidPlacementPlan) || !strings.Contains(err.Error(), "verification failed") {
				t.Fatalf("error %v", err)
			}
			if phase, err := mv.phase(m, 1, to); err != nil || phase != phaseVerifyFailed {
				t.Fatalf("the saved phase is %q, error %v", phase, err)
			}
			rows.check(t, "after the failure")

			m.testStep = nil
			result, err := mv.finalize(m, 1, to, 0)
			if err != nil || !result.verification.Verified {
				t.Fatalf("the next attempt: %+v, error %v", result, err)
			}
			rows.check(t, "after the next attempt")
			rows.checkStores(t, "after the next attempt")
		})
	}
}

// TestHandoverDuringTraffic moves rows between shards again and again while clients
// write, read and scan. A read must see the last confirmed write, and a scan each
// row that nobody deletes meanwhile.
func TestHandoverDuringTraffic(t *testing.T) {
	m := openShards(t, 2)
	rows := newTestRows(t, "events", m)
	runTraffic(t, rows, func() {
		splits := []struct {
			mv   mover
			from uint32
		}{{movers()[1], 0}, {movers()[1], 1}, {movers()[0], 2}, {movers()[0], 3}, {movers()[0], 4}}
		for _, next := range splits {
			plan, to := next.mv.start(t, m, next.from)
			if _, err := next.mv.finalize(m, next.from, to, plan.AfterEpoch); err != nil {
				t.Error(err)
				return
			}
		}
	})
	rows.checkStores(t, "at the end")
}

// TestHandoverOutrunsTheWrites moves rows that clients change much faster than the
// handover copies them. It must slow the clients down, or it never ends.
func TestHandoverOutrunsTheWrites(t *testing.T) {
	for _, mv := range movers() {
		t.Run(mv.name, func(t *testing.T) {
			t.Parallel()
			m := openShards(t, 1)
			rows := newTestRows(t, "events", m)
			plan, to := mv.start(t, m, 0)
			moving := plan.After.Shards[to].Ranges[0]
			const writers, batches, batch = 4, 10, 100
			var ids []string
			for i := 0; len(ids) < writers*batches*batch; i++ {
				if id := fmt.Sprintf("row-%d", i); moving.Contains(storage.TokenForPK([]byte(id))) {
					ids = append(ids, id)
				}
			}
			var clients sync.WaitGroup
			var stop atomic.Bool
			var writes, slowest atomic.Int64
			for w := range writers {
				clients.Go(func() {
					for n := 0; !stop.Load(); n++ {
						first := (w*batches + n%batches) * batch
						began := time.Now()
						if err := rows.writeBatch(m, ids[first:first+batch], 1+n); err != nil {
							t.Error(err)
							return
						}
						writes.Add(batch)
						slowest.Store(max(slowest.Load(), int64(time.Since(began))))
					}
				})
			}
			for writes.Load() < int64(len(ids)) {
				time.Sleep(time.Millisecond)
			}
			// All rows change while the handover copies half of them.
			const pause = 100 * time.Millisecond
			m.testStep = func(step string) error {
				if step == "some copied" {
					for until, before := time.Now().Add(pause), writes.Load(); time.Now().Before(until) && writes.Load() < before+int64(len(ids))/4; {
						time.Sleep(time.Millisecond)
					}
				}
				return nil
			}
			moved := make(chan error, 1)
			began, before := time.Now(), writes.Load()
			go func() {
				_, err := mv.finalize(m, 0, to, plan.AfterEpoch)
				moved <- err
			}()
			select {
			case err := <-moved:
				t.Logf("moved in %v, %d writes meanwhile, the slowest took %v", time.Since(began).Round(time.Millisecond), writes.Load()-before, time.Duration(slowest.Load()).Round(time.Millisecond))
				if err != nil {
					t.Error(err)
				}
			case <-time.After(15 * time.Second):
				t.Errorf("no end in sight after %d writes", writes.Load()-before)
			}
			stop.Store(true)
			clients.Wait()
			if !t.Failed() {
				rows.check(t, "after the move")
				rows.checkStores(t, "after the move")
			}
		})
	}
}

// runTraffic runs move while clients use the rows, and then checks these.
func runTraffic(t *testing.T, rows *testRows, move func()) {
	t.Helper()
	const writers, each = 8, 40
	id := func(w, i int) string { return fmt.Sprintf("w%d-%d", w, i) }
	for w := range writers {
		for i := range each {
			if err := rows.write(id(w, i), 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	done := make(chan struct{})
	var clients sync.WaitGroup
	var writes, reads, scans atomic.Int64
	running := func() bool {
		select {
		case <-done:
			return false
		default:
			return !t.Failed()
		}
	}
	for w := range writers {
		clients.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), 7))
			last := make(map[string]int)
			for version := 2; running(); version++ {
				row := id(w, rng.IntN(each))
				v := version
				if row[len(row)-1] == '3' && rng.IntN(3) == 0 {
					v = 0 // only some rows ever go away
				}
				if err := rows.write(row, v); err != nil {
					t.Error(err)
					return
				}
				last[row] = v
				writes.Add(1)
				row = id(w, rng.IntN(each))
				want, known := last[row]
				if !known {
					want = 1
				}
				if got, err := rows.read(row); err != nil || got != want {
					t.Errorf("row %s has version %d, error %v, want %d", row, got, err, want)
					return
				}
				reads.Add(1)
			}
		})
	}
	for s, index := range []string{"", "by_kind", "all_by_kind"} {
		clients.Go(func() {
			for n := 0; running(); n++ {
				before := rows.confirmed()
				got, err := rows.scan(rows.nodes[(s+n)%len(rows.nodes)], index, n%2 == 0)
				if err != nil {
					// The kind of a row can change between the reads of two kinds.
					if index == "" || !strings.Contains(err.Error(), "twice") {
						t.Error(err)
						return
					}
					continue
				}
				scans.Add(1)
				if index != "" || len(rows.nodes) > 1 {
					continue
				}
				for row, version := range before {
					if row[len(row)-1] != '3' && got[row] < version {
						t.Errorf("a scan returns row %s with version %d, want %d or later", row, got[row], version)
						return
					}
				}
			}
		})
	}
	move()
	close(done)
	clients.Wait()
	t.Logf("%d writes, %d reads, %d scans", writes.Load(), reads.Load(), scans.Load())
	if t.Failed() {
		t.FailNow()
	}
	rows.check(t, "at the end")
}
