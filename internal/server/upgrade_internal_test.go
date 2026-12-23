package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/catalog"
	clusterhttp "github.com/CefasDb/cefasdb/internal/server/http/cluster"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestViewsOfAnEarlierVersion opens a store with views and an index that an earlier version
// made, which kept their rows in another way. Nobody may read them before all rows are there.
// The scheduler builds each of them at once, but not one that is paused.
func TestViewsOfAnEarlierVersion(t *testing.T) {
	const rows = 600
	ctx := context.Background()
	path := t.TempDir()
	open := func() (*pebble.DB, *catalog.Catalog) {
		t.Helper()
		db, err := pebble.Open(pebble.Options{Path: path})
		if err != nil {
			t.Fatal(err)
		}
		cat, err := catalog.New(db)
		if err != nil {
			t.Fatal(err)
		}
		return db, cat
	}
	db, cat := open()
	base := types.TableDescriptor{Name: "base", KeySchema: types.KeySchema{PK: "id"}, StreamSpecification: &types.StreamSpecification{StreamEnabled: true}}
	if err := cat.Create(base); err != nil {
		t.Fatal(err)
	}
	str := func(v string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: v} }
	for i := range rows {
		if err := db.PutItemWith(base, types.Item{"id": str(fmt.Sprint(i)), "owner": str(fmt.Sprint(i % 7))}, pebble.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	store := func(key []byte, descriptor any) {
		t.Helper()
		raw, err := json.Marshal(descriptor)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "derivation") {
			t.Fatalf("an earlier version does not write %s", raw)
		}
		if err := db.Set(key, raw); err != nil {
			t.Fatal(err)
		}
	}
	const day = 24 * 60 * 60
	keys := types.KeySchema{PK: "owner", SK: "id"}
	names := []string{"owners"}
	for name, policy := range map[string]types.RefreshPolicy{
		"eager": {Mode: types.RefreshModeEager}, "daily": {Mode: types.RefreshModeScheduled, IntervalSeconds: day},
		"seldom": {Mode: types.RefreshModeOnDemand}, "fast": {Mode: types.RefreshModeFast, IntervalSeconds: day}, "paused": {Mode: types.RefreshModeEager},
	} {
		mv, err := cat.CreateView(types.MaterializedViewDescriptor{Name: name, BaseTable: "base", KeySchema: keys, RefreshPolicy: policy})
		if err != nil {
			t.Fatal(err)
		}
		mv.Derivation, mv.LastRefreshAtUnix, mv.Status = types.Derivation{}, time.Now().Unix(), types.MVStatusActive
		if name == "paused" {
			mv.Status = types.MVStatusPaused
		} else {
			names = append(names, name)
		}
		store(storage.KeyMaterializedView(name), mv)
	}
	gi, err := cat.CreateGlobalIndex(types.GlobalIndexDescriptor{Name: "owners", BaseTable: "base", IndexedColumn: "owner"})
	if err != nil {
		t.Fatal(err)
	}
	gi.Derivation, gi.Status = types.Derivation{}, types.GlobalIndexStatusActive
	store(storage.KeyGlobalIndex("owners"), gi)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, cat = open()
	srv := NewGRPCServer(db, cat, nil)
	defer func() { _ = db.Close() }()
	srv.StopMVScheduler() // which looks only after a second
	scheduler := newMVScheduler(srv, time.Hour)
	found := func(name string) (int, error) {
		table, err := srv.derivedTable(name)
		if err != nil {
			return 0, err
		}
		n := 0
		for owner := range 7 {
			err := srv.visitView(ctx, table, str(fmt.Sprint(owner)), pebble.KeyRange{}, 0, false, func(types.Item, []byte) (bool, error) {
				n++
				return true, nil
			})
			if err != nil {
				return n, err
			}
		}
		return n, nil
	}
	hidden := func(when string, names ...string) {
		t.Helper()
		for _, name := range names {
			if n, err := found(name); !errors.Is(err, types.ErrNotBuilt) {
				t.Errorf("%s, %s has %d rows, error %v, want ErrNotBuilt", when, name, n, err)
			}
		}
	}
	hidden("before the build", append(names, "paused")...)
	for _, name := range names { // builds that did not end
		if _, err := cat.StartRebuild(name); err != nil {
			t.Fatal(err)
		}
	}
	hidden("during the build", names...)
	due := scheduler.due()
	if len(due) != len(names) {
		t.Errorf("%d tables are due, want %d", len(due), len(names))
	}
	for _, build := range due {
		build(ctx)
	}
	for _, name := range names {
		if n, err := found(name); n != rows || err != nil {
			t.Errorf("%s has %d rows, error %v, want %d", name, n, err, rows)
		}
	}
	if n := len(scheduler.due()); n != 0 {
		t.Errorf("%d tables are due again", n)
	}
	hidden("while it is paused", "paused")
	if _, err := srv.rebuild(ctx, "paused"); err != nil {
		t.Fatal(err)
	}
	if n, err := found("paused"); n != rows || err != nil {
		t.Errorf("the paused view has %d rows, error %v, want %d", n, err, rows)
	}
}

// group is a Raft group that this node leads, with the URLs of the others.
type group struct {
	Cluster
	others map[string]string
}

func (group) IsLeader() bool                     { return true }
func (g group) PeerHTTPAddrs() map[string]string { return g.others }
func (group) SelfID() string                     { return "n2" }
func (group) BindAddr() string                   { return "" }
func (group) LeaderHTTPAddr() string             { return "" }

// TestUpgradeOfOneRaftGroup: with a single Raft group the leader learns over HTTP whether
// another node runs an earlier version. Up to then it creates tables like that version, and
// builds no views.
func TestUpgradeOfOneRaftGroup(t *testing.T) {
	ctx := context.Background()
	srv, cleanup := fastFixture(t)
	defer cleanup()
	srv.StopMVScheduler()
	var answer atomic.Pointer[http.HandlerFunc]
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { (*answer.Load())(w, r) }))
	defer node.Close()
	srv.cluster = group{others: map[string]string{"n2": node.URL + "/"}}
	says := func(status int, body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
	}
	tables := 0
	expect := func(when string, then http.HandlerFunc, upgraded, remembered bool) {
		t.Helper()
		answer.Store(&then)
		if got := srv.learnUpgraded(ctx); got != upgraded {
			t.Errorf("%s: learnUpgraded is %v", when, got)
		}
		tables++
		created, err := srv.createTable(ctx, types.TableDescriptor{Name: fmt.Sprintf("t%d", tables), KeySchema: types.KeySchema{PK: "id", SK: "n"}})
		if err != nil || created.KeySchema.Ordered != upgraded {
			t.Errorf("%s: a new table is %+v, error %v", when, created.KeySchema, err)
		}
		view := fmt.Sprintf("v%d", tables)
		if _, err := srv.cat.CreateView(types.MaterializedViewDescriptor{Name: view, BaseTable: created.Name, KeySchema: types.KeySchema{PK: "n", SK: "id"}, RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeOnDemand}}); err != nil {
			t.Fatal(err)
		}
		_, err = srv.rebuild(ctx, view)
		if refused := status.Code(err) == codes.FailedPrecondition && strings.Contains(err.Error(), "node n2 runs an earlier version"); err != nil && !refused || refused == upgraded {
			t.Errorf("%s: refresh of a view: %v", when, err)
		}
		if known, err := srv.db.Has(storage.KeyUpgraded()); known != remembered || err != nil {
			t.Errorf("%s: the store says that all nodes are upgraded: %v, %v", when, known, err)
		}
	}
	earlier := says(http.StatusOK, `{"mode":"raft","isLeader":false,"selfId":"n2","bindAddr":"127.0.0.1:1"}`)
	expect("a node runs an earlier version", earlier, false, false)
	expect("the URL leads to another node", says(http.StatusOK, `{"mode":"raft","selfId":"n1"}`), true, false)
	expect("the URL leads elsewhere", says(http.StatusNotFound, "not here"), true, false)
	expect("the node is upgraded", clusterhttp.New(srv.cluster, nil, nil, nil).HandleStatus, true, true)
	expect("nobody asks again", earlier, true, true)
}
