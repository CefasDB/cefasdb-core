package server_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/server"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// sqlNode is a server that takes SQL over gRPC and HTTP.
type sqlNode struct {
	grpc *server.GRPCServer
	http *http.ServeMux
	cat  *catalog.Catalog
	mgr  *cluster.Manager // nil: one store and no cluster
}

func newSQLNode(t *testing.T, shards int, strategy string) sqlNode {
	t.Helper()
	var node sqlNode
	var db *pebble.DB
	if shards == 0 {
		var err error
		if db, err = pebble.Open(pebble.Options{Path: t.TempDir()}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
	} else {
		root := t.TempDir()
		cat := placement.DefaultPlacement(shards, "n1", nil, nil, placement.NodeCapacity{}, strategy)
		if err := placement.SavePlacementFile(filepath.Join(root, "placement.json"), cat); err != nil {
			t.Fatal(err)
		}
		mgr, err := cluster.Open(context.Background(), cluster.Config{Root: root, Shards: shards, SelfID: "n1"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = mgr.Close() })
		shard0, _ := mgr.Shard(0)
		node.mgr, db = mgr, shard0.Storage
	}
	cat, err := catalog.New(db)
	if err != nil {
		t.Fatal(err)
	}
	httpServer := server.New(db, cat)
	node.cat, node.grpc, node.http = cat, server.NewGRPCServer(db, cat, nil), http.NewServeMux()
	if node.mgr != nil {
		node.grpc.AttachManager(node.mgr)
		httpServer.AttachManager(node.mgr)
	}
	httpServer.Routes(node.http)
	return node
}

// sqlAnswer is what a statement returned, as text: gRPC and HTTP must agree.
type sqlAnswer struct {
	failed   bool
	affected int
	rows     []string
}

func (n sqlNode) overGRPC(stmt string) (sqlAnswer, error) {
	resp, err := n.grpc.Sql(context.Background(), &cefaspb.SqlRequest{Query: stmt})
	if err != nil {
		return sqlAnswer{failed: true}, err
	}
	out := sqlAnswer{affected: int(resp.GetAffectedRows())}
	for _, row := range resp.GetRows() {
		var cols []string
		for name, av := range row.GetAttributes() {
			cols = append(cols, name+"="+av.GetS()+av.GetN())
		}
		slices.Sort(cols)
		out.rows = append(out.rows, strings.Join(cols, " "))
	}
	return out, nil
}

func (n sqlNode) overHTTP(t *testing.T, stmt string) (sqlAnswer, error) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"query": stmt})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	n.http.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/Sql", strings.NewReader(string(body))))
	if rec.Code != http.StatusOK {
		return sqlAnswer{failed: true}, fmt.Errorf("status %d: %s", rec.Code, rec.Body)
	}
	var resp struct {
		AffectedRows int
		Rows         []map[string]struct{ S, N string }
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	out := sqlAnswer{affected: resp.AffectedRows}
	for _, row := range resp.Rows {
		var cols []string
		for name, av := range row {
			cols = append(cols, name+"="+av.S+av.N)
		}
		slices.Sort(cols)
		out.rows = append(out.rows, strings.Join(cols, " "))
	}
	return out, nil
}

func (n sqlNode) mustSQL(t *testing.T, stmt string) sqlAnswer {
	t.Helper()
	got, err := n.overGRPC(stmt)
	if err != nil {
		t.Fatalf("%s: %v", stmt, err)
	}
	return got
}

func (n sqlNode) startSplit(t *testing.T, shard uint32) placement.PlacementPlan {
	t.Helper()
	plan, err := n.mgr.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: shard})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.mgr.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan, ExpectedEpoch: plan.BeforeEpoch}); err != nil {
		t.Fatal(err)
	}
	return plan
}

func (n sqlNode) finishSplit(t *testing.T, shard uint32, plan placement.PlacementPlan) {
	t.Helper()
	if _, err := n.mgr.FinalizeSplit(context.Background(), cluster.SplitFinalizeRequest{
		ParentShardID: shard, ChildShardID: uint32(len(plan.After.Shards) - 1), ExpectedEpoch: plan.AfterEpoch,
	}); err != nil {
		t.Fatal(err)
	}
}

func shardOf(t *testing.T, mgr *cluster.Manager, pk string) uint32 {
	t.Helper()
	id, err := mgr.Router().ShardForPK([]byte(pk))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (n sqlNode) getItem(t *testing.T, id, seq string) string {
	t.Helper()
	resp, err := n.grpc.GetItem(context.Background(), &cefaspb.GetItemRequest{
		Table: "events", Key: map[string]*cefaspb.AttributeValue{"id": pbString(id), "seq": pbString(seq)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%s/%s found=%v status=%s note=%s", id, seq, resp.GetFound(), resp.GetItem()["status"].GetS(), resp.GetItem()["note"].GetS())
}

var eventsTable = types.TableDescriptor{
	Name:         "events",
	KeySchema:    types.KeySchema{PK: "id", SK: "seq"},
	TTLAttribute: "expires",
	GSIs: []types.GSIDescriptor{
		{Name: "by_status", KeySchema: types.KeySchema{PK: "status", SK: "seq"}},
		// The projected row does not have the table's key.
		{Name: "by_note", KeySchema: types.KeySchema{PK: "note", SK: "seq"}, Projection: types.IndexProjection{Mode: "INCLUDE", Include: []string{"tag"}}},
	},
	SpatialIndexes: []types.SpatialIndexDescriptor{{Name: "by_place", Kind: pebble.SpatialKindGeohash, Attributes: []string{"lat", "lon"}, Precision: 4}},
}

// randomSQL returns a statement on eventsTable, whether it writes, and whether
// its rows have an order.
func randomSQL(rng *rand.Rand) (stmt string, write, ordered bool) {
	pick := func(options ...string) string { return options[rng.IntN(len(options))] }
	status, note := pick("open", "closed", "late"), pick("n0", "n1", "n2")
	id, seq := fmt.Sprintf("u%d", rng.IntN(15)), fmt.Sprint(rng.IntN(8))
	key := fmt.Sprintf("id = '%s' AND seq = '%s'", id, seq)
	order := pick("", " ORDER BY seq", " ORDER BY seq DESC") + pick("", " LIMIT 1", " LIMIT 4", " LIMIT 9")
	columns := pick("*", "seq, tag", "COUNT(*)")
	switch rng.IntN(10) {
	case 0, 1, 2:
		return fmt.Sprintf("INSERT INTO events (id, seq, status, note, tag, lat, lon, expires) VALUES ('%s', '%s', '%s', '%s', '%s-%s', %d, %d, %s)%s",
			id, seq, status, note, id, seq, rng.IntN(4), rng.IntN(4), pick("1", "9999999999", "9999999999", "9999999999"), pick("", " IF NOT EXISTS", " RETURNING *")), true, true
	case 3:
		return fmt.Sprintf("UPDATE events SET status = '%s', note = '%s' WHERE %s%s%s", status, note, key,
			pick("", " IF status = 'open'"), pick("", " RETURNING OLD", " RETURNING NEW")), true, true
	case 4:
		return "DELETE FROM events WHERE " + key + pick("", " IF status = 'open'") + pick("", " RETURNING OLD"), true, true
	case 5:
		return "SELECT " + columns + " FROM events WHERE " + key, false, true
	case 6:
		return "SELECT " + columns + " FROM events WHERE id = '" + id + "'" + pick("", " AND seq >= '3'", " AND status = 'open'") + order, false, true
	case 7:
		return "SELECT " + columns + " FROM events USE INDEX (by_status) WHERE status = '" + status + "'" + pick("", " AND seq < '6'", " AND note = 'n1'") + order, false, true
	case 8:
		return "SELECT " + columns + " FROM events USE INDEX (by_note) WHERE note = '" + note + "'" + pick("", " AND seq >= '2'", " AND status = 'open'") + order, false, true
	}
	return pick(
		"SELECT * FROM events ALLOW SCAN LIMIT 1000",
		"SELECT COUNT(*) FROM events ALLOW SCAN WHERE status = '"+status+"'",
		"SELECT id, seq FROM events USE INDEX (by_place) WHERE ST_Within(lat, BBox(-0.5, -0.5, 1.5, 1.5))",
		fmt.Sprintf("SELECT COUNT(*) FROM events USE INDEX (by_place) WHERE ST_Within(lat, BBox(-0.5, -0.5, 2.5, 2.5)) LIMIT %d", 1+rng.IntN(60)),
	), false, false
}

// TestSQLAnswersDoNotDependOnShards runs the same random statements on one store
// without a cluster and on several clusters, over gRPC and HTTP. One of the
// clusters splits shards meanwhile.
func TestSQLAnswersDoNotDependOnShards(t *testing.T) {
	t.Parallel()
	want := newSQLNode(t, 0, "")
	splitting := newSQLNode(t, 3, placement.PlacementStrategyTokenRange)
	nodes := map[string]sqlNode{
		"one shard":        newSQLNode(t, 1, placement.PlacementStrategyTokenRange),
		"five shards":      newSQLNode(t, 5, placement.PlacementStrategyTokenRange),
		"modulo placement": newSQLNode(t, 3, placement.PlacementStrategyLegacyModulo),
		"splitting":        splitting,
	}
	var split placement.PlacementPlan
	steps := random.Rounds(600)
	during := map[int]func(){
		steps / 6:     func() { split = splitting.startSplit(t, 1) },
		steps / 2:     func() { splitting.finishSplit(t, 1, split) },
		steps * 2 / 3: func() { split = splitting.startSplit(t, 2) },
		steps * 5 / 6: func() {
			if _, err := splitting.mgr.RollbackSplit(context.Background(), cluster.SplitRollbackRequest{ParentShardID: 2, ChildShardID: 4}); err != nil {
				t.Fatal(err)
			}
		},
	}
	for _, node := range nodes {
		if err := node.cat.Create(eventsTable); err != nil {
			t.Fatal(err)
		}
	}
	if err := want.cat.Create(eventsTable); err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewPCG(random.Seed(), 2))
	for step := range steps {
		if do := during[step]; do != nil {
			do()
		}
		stmt, write, ordered := randomSQL(rng)
		expected, wantErr := want.overGRPC(stmt)
		if !write && wantErr != nil {
			t.Fatalf("%s: %v", stmt, wantErr)
		}
		if !ordered {
			slices.Sort(expected.rows)
		}
		overHTTP := rng.IntN(2) == 0
		var wg sync.WaitGroup
		for name, node := range nodes {
			wg.Go(func() {
				for _, http := range []bool{false, true} {
					if write && http != overHTTP {
						continue
					}
					var got sqlAnswer
					var err error
					if http {
						got, err = node.overHTTP(t, stmt)
					} else {
						got, err = node.overGRPC(stmt)
					}
					if !ordered {
						slices.Sort(got.rows)
					}
					if fmt.Sprint(got) != fmt.Sprint(expected) {
						t.Errorf("step %d, %s, HTTP %v: %s\n got: %v (error: %v)\nwant: %v (error: %v)", step, name, http, stmt, got, err, expected, wantErr)
					}
				}
			})
		}
		if wg.Wait(); t.Failed() {
			return
		}
	}
	// SQL writes are where the item API looks for them.
	for name, node := range nodes {
		for id := range 15 {
			for seq := range 8 {
				id, seq := fmt.Sprintf("u%d", id), fmt.Sprint(seq)
				if got, expected := node.getItem(t, id, seq), want.getItem(t, id, seq); got != expected {
					t.Errorf("%s: GetItem %s, want %s", name, got, expected)
				}
			}
		}
	}
}

// TestSQLWritesDuringSplit writes to rows that are moving, and finds them on the
// new shard after the split, and no longer on the old one.
func TestSQLWritesDuringSplit(t *testing.T) {
	node := newSQLNode(t, 2, placement.PlacementStrategyTokenRange)
	if err := node.cat.Create(eventsTable); err != nil {
		t.Fatal(err)
	}
	split := node.startSplit(t, 1)
	child := split.After.Shards[2].Ranges[0]
	want := map[string]string{}
	for i := range 60 {
		id := fmt.Sprintf("u%d", i)
		if !child.Contains(node.mgr.Router().TokenForPK([]byte(id))) {
			continue
		}
		stmts := []string{
			"INSERT INTO events (id, seq, status) VALUES ('%s', '1', 'open')",
			"UPDATE events SET status = 'closed' WHERE id = '%s' AND seq = '1'",
			"DELETE FROM events WHERE id = '%s' AND seq = '1'",
			"INSERT INTO events (id, seq, status) VALUES ('%s', '1', 'late') IF NOT EXISTS",
			"DELETE FROM events WHERE id = '%s' AND seq = '1' IF status = 'late'",
		}[:1+len(want)%5]
		for _, stmt := range stmts {
			stmt = fmt.Sprintf(stmt, id)
			var err error
			if len(want)%2 == 0 {
				_, err = node.overGRPC(stmt)
			} else {
				_, err = node.overHTTP(t, stmt)
			}
			if err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		want[id] = []string{"open", "closed", "", "late", ""}[len(stmts)-1]
	}
	if len(want) < 10 {
		t.Fatalf("only %d rows are moving", len(want))
	}
	node.finishSplit(t, 1, split)
	from, _ := node.mgr.Shard(1)
	to, _ := node.mgr.Shard(2)
	for id, status := range want {
		if got, expected := node.getItem(t, id, "1"), fmt.Sprintf("%s/1 found=%v status=%s note=", id, status != "", status); got != expected {
			t.Errorf("after the split: %s, want %s", got, expected)
		}
		key := types.Item{"id": {T: types.AttrS, S: id}, "seq": {T: types.AttrS, S: "1"}}
		if row, err := from.Storage.GetItem("events", eventsTable.KeySchema, key); !errors.Is(err, pebble.ErrNotOwner) {
			t.Errorf("the old shard still answers for %s: %v, error %v", id, row, err)
		}
		row, err := to.Storage.GetItem("events", eventsTable.KeySchema, key)
		if status == "" && !errors.Is(err, types.ErrItemNotFound) || status != "" && row["status"].S != status {
			t.Errorf("the new shard has %v for %s, error %v, want status %q", row, id, err, status)
		}
	}
}

func TestSQLPredicateThatCannotRun(t *testing.T) {
	for _, shards := range []int{0, 3} {
		node := newSQLNode(t, shards, placement.PlacementStrategyTokenRange)
		if err := node.cat.Create(eventsTable); err != nil {
			t.Fatal(err)
		}
		node.mustSQL(t, "INSERT INTO events (id, seq, status) VALUES ('u1', '1', 'open')")
		for _, from := range []string{"ALLOW SCAN WHERE", "USE INDEX (by_status) WHERE status = 'open' AND", "WHERE id = 'u1' AND"} {
			_, err := node.overGRPC("SELECT COUNT(*) FROM events " + from + " status > 5")
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("%d shards, %s: error %v, want InvalidArgument", shards, from, err)
			}
		}
	}
}

// TestSQLScanUsesTheLaneOfTheRequest checks that a scan waits with the requests
// of its own service level on every shard, not with the default ones.
func TestSQLScanUsesTheLaneOfTheRequest(t *testing.T) {
	node := newSQLNode(t, 3, placement.PlacementStrategyTokenRange)
	if err := node.cat.Create(eventsTable); err != nil {
		t.Fatal(err)
	}
	ctx := auth.WithServiceLevel(context.Background(), "batch")
	if _, err := node.grpc.Sql(ctx, &cefaspb.SqlRequest{Query: "SELECT COUNT(*) FROM events ALLOW SCAN"}); err != nil {
		t.Fatal(err)
	}
	for _, sh := range node.mgr.Shards() {
		levels := sh.Storage.LaneStats()[0].ServiceLevels
		if !slices.ContainsFunc(levels, func(l pebble.SLLaneSnapshot) bool { return l.Name == "batch" && l.Served > 0 }) {
			t.Errorf("shard %d read it as %+v", sh.ID, levels)
		}
	}
}

// TestSQLCreateAndDropTableOnEveryShard checks that a table made by SQL is
// complete for the placement audit, and that a drop leaves none of its rows.
func TestSQLCreateAndDropTableOnEveryShard(t *testing.T) {
	node := newSQLNode(t, 4, placement.PlacementStrategyTokenRange)
	audit := func() placement.PlacementAuditReport {
		report, err := node.mgr.AuditPlacement(context.Background(), placement.PlacementAuditRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	const create = "CREATE TABLE events (id STRING, PRIMARY KEY (id))"
	node.mustSQL(t, create)
	for i := range 40 {
		node.mustSQL(t, fmt.Sprintf("INSERT INTO events (id) VALUES ('u%d')", i))
	}
	if got := audit(); got.ScannedPrimaryKeys != 40 || len(got.Issues) > 0 {
		t.Fatalf("the audit found %d rows, want 40, and issues %+v", got.ScannedPrimaryKeys, got.Issues)
	}
	if _, err := node.overHTTP(t, "DROP TABLE events"); err != nil {
		t.Fatal(err)
	}
	if got := audit(); got.ScannedPrimaryKeys != 0 {
		t.Fatalf("%d rows are left after DROP TABLE", got.ScannedPrimaryKeys)
	}
	node.mustSQL(t, create)
}

// TestSQLWithShardsOnOtherNodes uses a cluster where no node has every shard: a
// statement must say so when it cannot see all the rows it asks for. It then
// splits a shard, which only the node that runs the split hears of.
func TestSQLWithShardsOnOtherNodes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	nodes := startMultiRaftServerNodes(t, 3, 4, 1)
	stop := map[*multiRaftServerNode]func(){}
	for _, node := range nodes {
		defer node.manager.Close()
		stop[node] = node.serveGRPC(t)
		defer stop[node]()
	}
	for shard := range uint32(4) {
		waitShardLeader(t, nodes, shard)
	}
	waitHints(t, nodes)
	// Every node has shard 0, and its leader can change while the cluster
	// starts. The other shards have one replica.
	onLeader := func(shard uint32, do func(leader *multiRaftServerNode) error) {
		t.Helper()
		var err error
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if err = do(waitShardLeader(t, nodes, shard)); err == nil {
				return
			}
		}
		t.Fatal(err)
	}
	sql := func(node *multiRaftServerNode, stmt string) (*cefaspb.SqlResponse, error) {
		return node.server.Sql(ctx, &cefaspb.SqlRequest{Query: stmt})
	}
	onLeader(0, func(leader *multiRaftServerNode) error {
		_, err := leader.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{
			Name:      "events",
			KeySchema: &cefaspb.KeySchema{Pk: "id"},
			Gsis: []*cefaspb.GSIDescriptor{
				{Name: "by_status", KeySchema: &cefaspb.KeySchema{Pk: "status"}},
				{Name: "ids", KeySchema: &cefaspb.KeySchema{Pk: "status"}, Projection: &cefaspb.IndexProjection{Mode: "INCLUDE", Include: []string{"id"}}},
			},
		}})
		return err
	})
	for _, node := range nodes {
		shard0, _ := node.manager.Shard(0)
		waitCatalogTable(t, node.id, shard0.Storage, "events")
	}

	const rows = 40
	for i := range rows {
		key := fmt.Sprintf("u%d", i)
		insert := fmt.Sprintf("INSERT INTO events (id, status) VALUES ('%s', 'open')", key)
		owner := shardOf(t, nodes[0].manager, key)
		onLeader(owner, func(leader *multiRaftServerNode) error {
			for _, node := range nodes {
				if _, err := sql(node, insert); owner != 0 && node != leader && err == nil {
					t.Fatalf("%s took the INSERT of %s, which belongs to shard %d on %s", node.id, key, owner, leader.id)
				}
			}
			_, err := sql(leader, insert)
			return err
		})
	}

	// A shard can have rows it does not own, for example those that a split has
	// not deleted yet.
	for i := range rows {
		key := fmt.Sprintf("u%d", i)
		if shardOf(t, nodes[0].manager, key) == 3 {
			continue
		}
		onLeader(3, func(leader *multiRaftServerNode) error {
			shard3, _ := leader.manager.Shard(3)
			return shard3.Storage.PutItemWith(types.TableDescriptor{Name: "events", KeySchema: types.KeySchema{PK: "id"}}, types.Item{
				"id": {T: types.AttrS, S: key}, "status": {T: types.AttrS, S: "open"},
			}, pebble.PutOptions{})
		})
	}

	check := func(when string) {
		t.Helper()
		// Followers of shard 0 apply its last writes a little later.
		time.Sleep(200 * time.Millisecond)
		for _, node := range nodes {
			got, err := sql(node, "SELECT COUNT(*) FROM events ALLOW SCAN WHERE status = 'open'")
			if err != nil || got.GetAffectedRows() != rows {
				t.Errorf("%s, %s: a scan counts %d rows (error: %v), want %d", when, node.id, got.GetAffectedRows(), err, rows)
			}
			got, err = sql(node, "SELECT * FROM events ALLOW SCAN LIMIT 25")
			if err != nil || len(got.GetRows()) != 25 {
				t.Errorf("%s, %s: a scan returns %d rows (error: %v), want 25", when, node.id, len(got.GetRows()), err)
			}
			got, err = sql(node, "SELECT COUNT(*) FROM events USE INDEX (by_status) WHERE status = 'open'")
			if err != nil || got.GetAffectedRows() != rows {
				t.Errorf("%s, %s: an index query counts %d rows (error: %v), want %d", when, node.id, got.GetAffectedRows(), err, rows)
			}
			got, err = sql(node, "SELECT COUNT(*) FROM events USE INDEX (ids) WHERE status = 'open' AND status <> 'late'")
			if err != nil || got.GetAffectedRows() != rows {
				t.Errorf("%s, %s: a query with a filter that the index lacks an attribute for counts %d rows (error: %v), want %d", when, node.id, got.GetAffectedRows(), err, rows)
			}
			found, unavailable := 0, 0
			for i := range rows {
				switch got, err := sql(node, fmt.Sprintf("SELECT * FROM events WHERE id = 'u%d'", i)); {
				case status.Code(err) == codes.Unavailable:
					unavailable++
				case err != nil || len(got.GetRows()) != 1:
					t.Errorf("%s, %s: SELECT of u%d: %v, error %v", when, node.id, i, got, err)
				default:
					found++
				}
			}
			if found == 0 || unavailable == 0 {
				t.Errorf("%s, %s found %d rows and refused %d, want some of each", when, node.id, found, unavailable)
			}
		}
	}
	check("before the split")

	// Shard 3 is on n0, which shard 0 also prefers as its leader: a node must
	// lead both to split it.
	var plan placement.PlacementPlan
	onLeader(0, func(leader *multiRaftServerNode) (err error) {
		if plan, err = leader.manager.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 3}); err != nil {
			return err
		}
		_, err = leader.manager.ApplyPlacement(ctx, placement.PlacementApplyRequest{Plan: plan, ExpectedEpoch: plan.BeforeEpoch})
		return err
	})
	onLeader(0, func(leader *multiRaftServerNode) error {
		done, err := leader.manager.FinalizeSplit(ctx, cluster.SplitFinalizeRequest{ParentShardID: 3, ChildShardID: 4, ExpectedEpoch: plan.AfterEpoch})
		if err == nil && done.DeletedKeys == 0 {
			t.Fatal("the split moved no rows")
		}
		return err
	})
	check("after the split")

	alone := nodes[1]
	for _, node := range nodes {
		if node != alone {
			stop[node]()
		}
	}
	for _, from := range []string{"ALLOW SCAN", "USE INDEX (by_status) WHERE status = 'open'"} {
		if got, err := sql(alone, "SELECT COUNT(*) FROM events "+from); status.Code(err) != codes.Unavailable {
			t.Errorf("%s while the other nodes do not answer: %v, error %v, want Unavailable", from, got, err)
		}
	}
}
