package server

import (
	"context"
	"slices"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/core/index"
	"github.com/CefasDb/cefasdb/internal/core/model"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/plugin"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// TestPluginIndexMaintenanceCallsPluginForWritePaths makes a query after each write: at the
// latest then, the plugin gets the old and the new row.
func TestPluginIndexMaintenanceCallsPluginForWritePaths(t *testing.T) {
	rec := &recordingMaintenanceIndexPlugin{}
	reg := plugin.NewRegistry()
	if err := reg.Register(rec); err != nil {
		t.Fatalf("register recorder: %v", err)
	}
	srv, cleanup := newPluginIndexMaintenanceServer(t, reg)
	defer cleanup()
	ctx := context.Background()
	createMaintenanceTable(t, ctx, srv, "MaintDocs", false)
	createMaintenanceIndex(t, ctx, srv, "MaintDocs", rec.Manifest().Name)
	query := func() {
		t.Helper()
		if err := srv.QueryIndex(&cefaspb.QueryIndexRequest{Table: "MaintDocs", IndexName: "maint_idx"}, candidateStream{ctx: ctx}); err != nil {
			t.Fatalf("query: %v", err)
		}
	}

	if _, err := srv.PutItem(ctx, &cefaspb.PutItemRequest{
		Table: "MaintDocs",
		Item: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "a"}},
			"v":  {Value: &cefaspb.AttributeValue_S{S: "one"}},
		},
	}); err != nil {
		t.Fatalf("put: %v", err)
	}
	query()
	if _, err := srv.UpdateItem(ctx, &cefaspb.UpdateItemRequest{
		Table: "MaintDocs",
		Key: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "a"}},
		},
		UpdateExpression: "SET v = :v",
		ExpressionAttributeValues: map[string]*cefaspb.AttributeValue{
			":v": {Value: &cefaspb.AttributeValue_S{S: "two"}},
		},
	}); err != nil {
		t.Fatalf("update: %v", err)
	}
	query()
	if _, err := srv.DeleteItem(ctx, &cefaspb.DeleteItemRequest{
		Table: "MaintDocs",
		Key: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "a"}},
		},
	}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	query()
	if _, err := srv.BatchWriteItem(ctx, &cefaspb.BatchWriteItemRequest{
		Table: "MaintDocs",
		Ops: []*cefaspb.BatchWriteOp{
			{
				Kind: cefaspb.BatchWriteOp_KIND_PUT,
				Item: map[string]*cefaspb.AttributeValue{
					"id": {Value: &cefaspb.AttributeValue_S{S: "b"}},
					"v":  {Value: &cefaspb.AttributeValue_S{S: "batch-b"}},
				},
			},
			{
				Kind: cefaspb.BatchWriteOp_KIND_PUT,
				Item: map[string]*cefaspb.AttributeValue{
					"id": {Value: &cefaspb.AttributeValue_S{S: "c"}},
					"v":  {Value: &cefaspb.AttributeValue_S{S: "batch-c"}},
				},
			},
		},
	}); err != nil {
		t.Fatalf("batch: %v", err)
	}
	query()
	if _, err := srv.TransactWriteItems(ctx, &cefaspb.TransactWriteItemsRequest{
		Ops: []*cefaspb.TransactWriteOp{
			{Op: &cefaspb.TransactWriteOp_Put_{Put: &cefaspb.TransactWriteOp_Put{
				Table: "MaintDocs",
				Item: map[string]*cefaspb.AttributeValue{
					"id": {Value: &cefaspb.AttributeValue_S{S: "d"}},
					"v":  {Value: &cefaspb.AttributeValue_S{S: "txn-d"}},
				},
			}}},
			{Op: &cefaspb.TransactWriteOp_Delete_{Delete: &cefaspb.TransactWriteOp_Delete{
				Table: "MaintDocs",
				Key: map[string]*cefaspb.AttributeValue{
					"id": {Value: &cefaspb.AttributeValue_S{S: "b"}},
				},
			}}},
		},
	}); err != nil {
		t.Fatalf("transact: %v", err)
	}
	query()
	atomic := NewAtomicServer(srv)
	if _, err := atomic.AtomicUpdate(ctx, &cefaspb.AtomicUpdateRequest{
		Table: "MaintDocs",
		Key: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "d"}},
		},
		Actions: []*cefaspb.AtomicAction{{
			Kind:      cefaspb.AtomicActionKind_ATOMIC_SET,
			Attribute: "v",
			Value:     &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_S{S: "atomic-d"}},
		}},
	}); err != nil {
		t.Fatalf("atomic: %v", err)
	}
	query()
	if _, err := srv.Sql(ctx, &cefaspb.SqlRequest{
		Query: "INSERT INTO MaintDocs (id, v) VALUES ('e', 'sql-insert')",
	}); err != nil {
		t.Fatalf("sql insert: %v", err)
	}
	query()
	if _, err := srv.Sql(ctx, &cefaspb.SqlRequest{
		Query: "UPDATE MaintDocs SET v = 'sql-update' WHERE id = 'e'",
	}); err != nil {
		t.Fatalf("sql update: %v", err)
	}
	query()
	if _, err := srv.Sql(ctx, &cefaspb.SqlRequest{
		Query: "DELETE FROM MaintDocs WHERE id = 'e'",
	}); err != nil {
		t.Fatalf("sql delete: %v", err)
	}
	query()

	updates, deletes := rec.snapshot()
	if len(updates) != 8 {
		t.Fatalf("updates = %d, want 8: %+v", len(updates), updates)
	}
	if len(deletes) != 3 {
		t.Fatalf("deletes = %d, want 3: %+v", len(deletes), deletes)
	}
	if updates[1].oldItem["v"].S != "one" || updates[1].newItem["v"].S != "two" {
		t.Fatalf("UpdateItem delta = %+v", updates[1])
	}
	if deletes[0]["v"].S != "two" {
		t.Fatalf("DeleteItem old image = %+v", deletes[0])
	}
	if updates[5].oldItem["v"].S != "txn-d" || updates[5].newItem["v"].S != "atomic-d" {
		t.Fatalf("AtomicUpdate delta = %+v", updates[5])
	}
	if updates[7].oldItem["v"].S != "sql-insert" || updates[7].newItem["v"].S != "sql-update" {
		t.Fatalf("SQL UPDATE delta = %+v", updates[7])
	}
	if deletes[2]["v"].S != "sql-update" {
		t.Fatalf("SQL DELETE old image = %+v", deletes[2])
	}
}

// TestPluginIndexWithoutARow writes a row that the plugin does not take. It is stored, and
// so the write must not fail. The others stay in the index.
func TestPluginIndexWithoutARow(t *testing.T) {
	srv, cleanup := newPluginIndexMaintenanceServer(t, testANNRegistry(t))
	defer cleanup()
	ctx := context.Background()
	table := "OtherDims"
	createMaintenanceTable(t, ctx, srv, table, false) // it does not say how long the vectors are
	createMaintenanceANNIndex(t, ctx, srv, table)
	put := func(id string, vector ...float64) {
		t.Helper()
		if _, err := srv.PutItem(ctx, &cefaspb.PutItemRequest{Table: table, Item: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: id}}, "emb": testPBVec(vector...),
		}}); err != nil {
			t.Fatalf("put %s: %v", id, err)
		}
	}
	rebuilt := func(want int64) {
		t.Helper()
		got, err := srv.RebuildIndex(ctx, &cefaspb.RebuildIndexRequest{Table: table, Name: "emb_ann"})
		if err != nil || got.GetItemsIndexed() != want {
			t.Fatalf("the index has %d rows (%v), want %d", got.GetItemsIndexed(), err, want)
		}
	}
	put("a", 1, 0, 0)
	put("b", 1, 0.01, 0)
	assertTopKIDs(t, ctx, srv, table, testPBVec(1, 0, 0), "a", "b")
	put("a", 1, 0)
	assertTopKIDs(t, ctx, srv, table, testPBVec(1, 0, 0), "b")
	got, err := srv.GetItem(ctx, &cefaspb.GetItemRequest{Table: table, Key: map[string]*cefaspb.AttributeValue{"id": {Value: &cefaspb.AttributeValue_S{S: "a"}}}})
	if err != nil || len(got.GetItem()["emb"].GetV().GetValues()) != 2 {
		t.Fatalf("the row is %v (%v)", got.GetItem(), err)
	}
	rebuilt(1)
	assertTopKIDs(t, ctx, srv, table, testPBVec(1, 0, 0), "b")
	put("a", 1, 0, 0)
	assertTopKIDs(t, ctx, srv, table, testPBVec(1, 0, 0), "a", "b")
	rebuilt(2)

	// A new index must be able to take all rows.
	put("c", 1)
	desc := annDescriptorPB(table)
	desc.Name = "another"
	if _, err := srv.CreateIndex(ctx, &cefaspb.CreateIndexRequest{Descriptor_: desc}); status.Code(err) != codes.Internal {
		t.Fatalf("an index that cannot have the row c: %v", err)
	}
	if _, err := srv.DescribeIndex(ctx, &cefaspb.DescribeIndexRequest{Table: table, Name: "another"}); status.Code(err) != codes.NotFound {
		t.Fatalf("the index is there: %v", err)
	}
	put("c", 0, 1, 0)
	if _, err := srv.CreateIndex(ctx, &cefaspb.CreateIndexRequest{Descriptor_: desc}); err != nil {
		t.Fatalf("the index can have all rows now: %v", err)
	}
}

// candidateStream is a query of a peer.
type candidateStream struct {
	grpc.ServerStream
	ctx context.Context
	got *[]*cefaspb.IndexCandidate
}

func (s candidateStream) Context() context.Context { return s.ctx }
func (s candidateStream) Send(c *cefaspb.IndexCandidate) error {
	*s.got = append(*s.got, c)
	return nil
}

func TestANNPluginIndexMaintenanceForGRPCAndBatch(t *testing.T) {
	srv, cleanup := newPluginIndexMaintenanceServer(t, testANNRegistry(t))
	defer cleanup()
	ctx := context.Background()
	table := "MaintANNDocs"
	createMaintenanceTable(t, ctx, srv, table, true)
	createMaintenanceANNIndex(t, ctx, srv, table)

	if _, err := srv.PutItem(ctx, &cefaspb.PutItemRequest{
		Table: table,
		Item: map[string]*cefaspb.AttributeValue{
			"id":  {Value: &cefaspb.AttributeValue_S{S: "a"}},
			"emb": testPBVec(1, 0, 0),
		},
	}); err != nil {
		t.Fatalf("put ann: %v", err)
	}
	assertTopKIDs(t, ctx, srv, table, testPBVec(1, 0, 0), "a")

	if _, err := srv.UpdateItem(ctx, &cefaspb.UpdateItemRequest{
		Table: table,
		Key: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "a"}},
		},
		UpdateExpression: "SET emb = :emb",
		ExpressionAttributeValues: map[string]*cefaspb.AttributeValue{
			":emb": testPBVec(0, 1, 0),
		},
	}); err != nil {
		t.Fatalf("update ann: %v", err)
	}
	assertTopKIDs(t, ctx, srv, table, testPBVec(0, 1, 0), "a")

	if _, err := srv.DeleteItem(ctx, &cefaspb.DeleteItemRequest{
		Table: table,
		Key: map[string]*cefaspb.AttributeValue{
			"id": {Value: &cefaspb.AttributeValue_S{S: "a"}},
		},
	}); err != nil {
		t.Fatalf("delete ann: %v", err)
	}
	assertTopKIDs(t, ctx, srv, table, testPBVec(0, 1, 0))

	if _, err := srv.BatchWriteItem(ctx, &cefaspb.BatchWriteItemRequest{
		Table: table,
		Ops: []*cefaspb.BatchWriteOp{
			{
				Kind: cefaspb.BatchWriteOp_KIND_PUT,
				Item: map[string]*cefaspb.AttributeValue{
					"id":  {Value: &cefaspb.AttributeValue_S{S: "b"}},
					"emb": testPBVec(1, 0, 0),
				},
			},
			{
				Kind: cefaspb.BatchWriteOp_KIND_PUT,
				Item: map[string]*cefaspb.AttributeValue{
					"id":  {Value: &cefaspb.AttributeValue_S{S: "c"}},
					"emb": testPBVec(0, 1, 0),
				},
			},
		},
	}); err != nil {
		t.Fatalf("batch ann: %v", err)
	}
	assertTopKIDs(t, ctx, srv, table, testPBVec(1, 0, 0), "b")
}

func TestANNPluginIndexMaintenanceForSQLDML(t *testing.T) {
	srv, cleanup := newPluginIndexMaintenanceServer(t, testANNRegistry(t))
	defer cleanup()
	ctx := context.Background()
	table := "MaintSQLANNDocs"
	createMaintenanceTable(t, ctx, srv, table, true)
	createMaintenanceANNIndex(t, ctx, srv, table)

	if _, err := srv.Sql(ctx, &cefaspb.SqlRequest{
		Query: "INSERT INTO MaintSQLANNDocs (id, emb) VALUES ('s', [1, 0, 0])",
	}); err != nil {
		t.Fatalf("sql insert ann: %v", err)
	}
	assertTopKIDs(t, ctx, srv, table, testPBVec(1, 0, 0), "s")

	if _, err := srv.Sql(ctx, &cefaspb.SqlRequest{
		Query: "UPDATE MaintSQLANNDocs SET emb = [0, 1, 0] WHERE id = 's'",
	}); err != nil {
		t.Fatalf("sql update ann: %v", err)
	}
	assertTopKIDs(t, ctx, srv, table, testPBVec(0, 1, 0), "s")

	if _, err := srv.Sql(ctx, &cefaspb.SqlRequest{
		Query: "DELETE FROM MaintSQLANNDocs WHERE id = 's'",
	}); err != nil {
		t.Fatalf("sql delete ann: %v", err)
	}
	assertTopKIDs(t, ctx, srv, table, testPBVec(0, 1, 0))
}

type recordedMaintenanceUpdate struct {
	oldItem model.Item
	newItem model.Item
}

type recordingMaintenanceIndexPlugin struct {
	mu      sync.Mutex
	updates []recordedMaintenanceUpdate
	deletes []model.Item
}

func (p *recordingMaintenanceIndexPlugin) Manifest() plugin.Manifest {
	return plugin.Manifest{Name: "recordmaint", Kind: plugin.KindIndex, Version: "1"}
}

func (p *recordingMaintenanceIndexPlugin) Build(index.Descriptor, func(func(model.Item) bool)) error {
	return nil
}

func (p *recordingMaintenanceIndexPlugin) Update(_ index.Descriptor, oldItem, newItem model.Item) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.updates = append(p.updates, recordedMaintenanceUpdate{
		oldItem: oldItem,
		newItem: newItem,
	})
	return nil
}

func (p *recordingMaintenanceIndexPlugin) Delete(_ index.Descriptor, key model.Item) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deletes = append(p.deletes, key)
	return nil
}

func (p *recordingMaintenanceIndexPlugin) Query(index.Descriptor, plugin.IndexQuery) (plugin.CandidateSet, error) {
	return emptyMaintenanceCandidateSet{}, nil
}

func (p *recordingMaintenanceIndexPlugin) Estimate(index.Descriptor, plugin.IndexQuery) (int, error) {
	return 0, nil
}

func (p *recordingMaintenanceIndexPlugin) snapshot() ([]recordedMaintenanceUpdate, []model.Item) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.updates), slices.Clone(p.deletes)
}

type emptyMaintenanceCandidateSet struct{}

func (emptyMaintenanceCandidateSet) Next() (plugin.Candidate, bool) { return plugin.Candidate{}, false }
func (emptyMaintenanceCandidateSet) Err() error                     { return nil }
func (emptyMaintenanceCandidateSet) Close() error                   { return nil }

func newPluginIndexMaintenanceServer(t *testing.T, reg *plugin.Registry) (*GRPCServer, func()) {
	t.Helper()
	db, err := pebble.Open(pebble.Options{Path: t.TempDir()})
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	cat, err := catalog.New(db)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	srv := NewGRPCServer(db, cat, nil)
	srv.AttachPluginRegistry(reg)
	return srv, func() {
		_ = db.Close()
	}
}

func createMaintenanceTable(t *testing.T, ctx context.Context, srv *GRPCServer, table string, vector bool) {
	t.Helper()
	td := &cefaspb.TableDescriptor{
		Name:      table,
		KeySchema: &cefaspb.KeySchema{Pk: "id"},
	}
	if vector {
		td.AttributeDefinitions = []*cefaspb.AttributeDefinition{{
			Name: "emb", Type: "V", VectorDimensions: 3,
		}}
	}
	if _, err := srv.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: td}); err != nil {
		t.Fatalf("create table %s: %v", table, err)
	}
}

func createMaintenanceIndex(t *testing.T, ctx context.Context, srv *GRPCServer, table, pluginName string) {
	t.Helper()
	if _, err := srv.CreateIndex(ctx, &cefaspb.CreateIndexRequest{
		Descriptor_: &cefaspb.PluginIndexDescriptor{
			Table:      table,
			Name:       "maint_idx",
			PluginName: pluginName,
			KeySchema:  &cefaspb.KeySchema{Pk: "id"},
		},
	}); err != nil {
		t.Fatalf("create maintenance index: %v", err)
	}
}

func createMaintenanceANNIndex(t *testing.T, ctx context.Context, srv *GRPCServer, table string) {
	t.Helper()
	if _, err := srv.CreateIndex(ctx, &cefaspb.CreateIndexRequest{
		Descriptor_: annDescriptorPB(table),
	}); err != nil {
		t.Fatalf("create ann index: %v", err)
	}
}

func assertTopKIDs(t *testing.T, ctx context.Context, srv *GRPCServer, table string, target *cefaspb.AttributeValue, want ...string) {
	t.Helper()
	resp, err := srv.TopK(ctx, &cefaspb.TopKRequest{
		Table:  table,
		Field:  "emb",
		Target: target,
		K:      int32(maxInt(1, len(want))),
	})
	if err != nil {
		t.Fatalf("topk %s: %v", table, err)
	}
	if len(resp.GetRows()) != len(want) {
		t.Fatalf("topk rows = %d, want %d: %+v", len(resp.GetRows()), len(want), resp.GetRows())
	}
	for i, id := range want {
		if got := resp.GetRows()[i].GetItem().GetAttributes()["id"].GetS(); got != id {
			t.Fatalf("topk[%d] id = %q, want %q; rows=%+v", i, got, id, resp.GetRows())
		}
	}
}
