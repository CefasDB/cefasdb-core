package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/core/index"
	"github.com/CefasDb/cefasdb/internal/core/query"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/plugin/builtin/cosine"
	"github.com/CefasDb/cefasdb/internal/plugin/builtin/euclidean"
	"github.com/CefasDb/cefasdb/internal/plugin/builtin/geohash"
	"github.com/CefasDb/cefasdb/internal/plugin/builtin/haversine"
	"github.com/CefasDb/cefasdb/internal/plugin/builtin/vectorlsh"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	"github.com/CefasDb/cefasdb/pkg/plugin"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// modelPlugin is an index that a plugin keeps in memory, one for the rows of each store.
type modelPlugin struct {
	name     string
	base     *modelTable
	plugin   string
	field    string
	settings map[string]any
	distance plugin.DistancePlugin // of an index of vectors
}

func newModelPlugins(events, notes *modelTable) []*modelPlugin {
	return []*modelPlugin{
		// Few bits, so that a query finds some rows and not others.
		{name: "events_emb", base: events, plugin: "ann", field: "emb", distance: cosine.Op{},
			settings: map[string]any{"dim": 3, "metric": "cosine", "sketches": 2, "bits_per_sketch": 3}},
		{name: "events_loc", base: events, plugin: "geohash", field: "loc", settings: map[string]any{"precision": 5}},
		{name: "notes_emb", base: notes, plugin: "ann", field: "emb", distance: euclidean.Op{},
			settings: map[string]any{"dim": 3, "metric": "euclidean", "sketches": 3, "bits_per_sketch": 4}},
	}
}

func vector(values ...float64) types.AttributeValue {
	return types.AttributeValue{T: types.AttrVec, Vec: values}
}

func place(lat, lon float64) types.AttributeValue {
	return types.AttributeValue{T: types.AttrM, M: types.Item{"lat": num(fmt.Sprintf("%.4f", lat)), "lon": num(fmt.Sprintf("%.4f", lon))}}
}

// randomPlace is one of a few km around a corner where four cells meet.
func randomPlace(rng *rand.Rand) (lat, lon float64) {
	return 45 + rng.Float64()/20 - 0.025, 45 + rng.Float64()/20 - 0.025
}

func (m *derivedModel) createPlugin(t *testing.T, x *modelPlugin) {
	t.Helper()
	config := map[string]any{"field": x.field}
	for name, value := range x.settings {
		config[name] = value
	}
	var keys *cefaspb.KeySchema
	if x.base.name == "notes" { // those of the table count, not these
		keys = &cefaspb.KeySchema{Pk: x.field}
	}
	m.once(t, "create "+x.name, codes.AlreadyExists, func(n *multiRaftServerNode) error {
		_, err := n.server.CreateIndex(context.Background(), &cefaspb.CreateIndexRequest{Descriptor_: &cefaspb.PluginIndexDescriptor{
			Table: x.base.name, Name: x.name, PluginName: x.plugin, PluginConfig: []byte(toJSON(config)), KeySchema: keys,
		}})
		return err
	})
	x.base.odd = true
}

// search returns the rows that one index of all rows finds, in the order of an answer.
func (x *modelPlugin) search(rows []types.Item, binds types.Item) (out []types.Item, err error) {
	desc := index.Descriptor{Table: "t", Name: "x", KeySchema: x.base.keys}
	config := map[string]any{"field": x.field}
	var p plugin.IndexPlugin = geohash.NewPlugin()
	names := []string{"precision"}
	if x.plugin == "ann" {
		p, names = vectorlsh.NewPlugin(), []string{"dim", "sketches", "bits_per_sketch"}
	}
	for _, name := range names {
		config[name] = x.settings[name]
	}
	if desc.PluginConfig, err = json.Marshal(config); err != nil {
		return nil, err
	}
	for _, row := range rows {
		_ = p.Update(desc, nil, row) // it leaves the odd vectors out
	}
	set, err := p.Query(desc, plugin.IndexQuery{Binds: binds})
	if err != nil {
		return nil, err
	}
	for c, ok := set.Next(); ok; c, ok = set.Next() {
		out = append(out, c.Key)
	}
	return out, set.Err()
}

// modelSearches return the rows with the vectors nearest to a target.
var modelSearches = map[string]func(n *multiRaftServerNode, x *modelPlugin, target types.AttributeValue, k int) ([]types.Item, error){
	"TopK": func(n *multiRaftServerNode, x *modelPlugin, target types.AttributeValue, k int) (out []types.Item, err error) {
		got, err := n.server.TopK(context.Background(), &cefaspb.TopKRequest{Table: x.base.name, Field: x.field, Target: attrPB(target), K: int32(k)})
		for _, row := range got.GetRows() {
			out = append(out, fromPB(row.GetItem().GetAttributes()))
		}
		return out, err
	},
	"SQL ANN": func(n *multiRaftServerNode, x *modelPlugin, target types.AttributeValue, k int) ([]types.Item, error) {
		got, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{
			Query: fmt.Sprintf("SELECT * FROM %s ORDER BY %s ANN OF %s LIMIT %d", x.base.name, x.field, literal(target), k)})
		return fromPBs(got.GetRows()), err
	},
	"Recommend": func(n *multiRaftServerNode, x *modelPlugin, target types.AttributeValue, k int) (out []types.Item, err error) {
		got, err := n.server.Recommend(context.Background(), &cefaspb.RecommendRequest{Table: x.base.name, Field: x.field, Target: attrPB(target),
			CandidateLimit: int32(k), Limit: int32(k), DisableDiversify: true})
		for _, row := range got.GetRows() {
			out = append(out, fromPB(row.GetItem().GetAttributes()))
		}
		return out, err
	},
}

func (m *derivedModel) checkPlugin(t *testing.T, node *multiRaftServerNode, x *modelPlugin, skip func() bool) {
	t.Helper()
	if x.plugin == "geohash" {
		for range 20 {
			if !skip() {
				m.checkPlaces(t, node, x)
			}
		}
		return
	}
	for api := range modelSearches {
		for range 10 {
			if !skip() {
				m.checkVectors(t, node, x, api, x.base.values[x.field](m.rng), 1+m.rng.IntN(30))
			}
		}
	}
}

var fixedVector = vector(5, -7, 3) // no other row has one so near to it

// checkFixedVectors looks for the rows with the vector above.
func (m *derivedModel) checkFixedVectors(t *testing.T, node *multiRaftServerNode, api string) {
	t.Helper()
	for _, x := range m.plugins {
		if x.field != "emb" {
			continue
		}
		rows := slices.DeleteFunc(x.base.all(), func(row types.Item) bool { return row["emb"].T == types.AttrNull })
		m.checkVectors(t, node, x, api, fixedVector, len(rows))
	}
}

// checkVectors compares the rows nearest to a vector.
func (m *derivedModel) checkVectors(t *testing.T, node *multiRaftServerNode, x *modelPlugin, api string, target types.AttributeValue, k int) {
	t.Helper()
	found, err := x.search(x.base.all(), types.Item{":vector": target})
	if err != nil {
		t.Fatal(err)
	}
	top, err := query.NewTopK(x.distance, x.field, target, k)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range found[:min(k, len(found))] {
		if err := top.Observe(row); err != nil {
			t.Fatal(err)
		}
	}
	var want []types.Item
	for _, row := range top.Result() {
		want = append(want, row.Item)
	}
	m.checkFound(t, api, fmt.Sprintf("the %d nearest to %v in %s on %s", k, target.Vec, x.name, node.id), want, len(want), func() ([]types.Item, error) {
		return modelSearches[strings.TrimPrefix(api, "strong ")](node, x, target, k)
	})
}

// places returns the rows around a center.
func (x *modelPlugin) places(node *multiRaftServerNode, center types.AttributeValue, radius float64, limit int) ([]types.Item, error) {
	out := &itemStream{}
	err := node.server.GeoAudience(&cefaspb.GeoAudienceRequest{Table: x.base.name, Index: x.name, Lat: number(center.M["lat"]), Lon: number(center.M["lon"]),
		RadiusMeters: radius, Limit: int32(limit)}, out)
	return fromPBs(out.items), err
}

// checkPlaces compares the rows of a region. If there are more than the limit, the answer
// can have any of them.
func (m *derivedModel) checkPlaces(t *testing.T, node *multiRaftServerNode, x *modelPlugin) {
	t.Helper()
	lat, lon := randomPlace(m.rng)
	radius, limit := float64(500+m.rng.IntN(2500)), m.rng.IntN(2)*(1+m.rng.IntN(8))
	center := place(lat, lon)
	want, err := x.search(x.base.all(), types.Item{":center": center})
	if err != nil {
		t.Fatal(err)
	}
	want = slices.DeleteFunc(want, func(row types.Item) bool {
		return distance(row[x.field], center) > radius
	})
	n := len(want)
	if limit > 0 {
		n = min(n, limit)
	}
	m.checkFound(t, "GeoAudience", fmt.Sprintf("%.0f m around %s, limit %d in %s on %s", radius, show(center.M), limit, x.name, node.id), want, n, func() ([]types.Item, error) {
		return x.places(node, center, radius, limit)
	})
}

func number(v types.AttributeValue) (out float64) {
	if _, err := fmt.Sscan(v.N, &out); err != nil {
		panic(err)
	}
	return out
}

func distance(a, b types.AttributeValue) float64 {
	return haversine.Distance(number(a.M["lat"]), number(a.M["lon"]), number(b.M["lat"]), number(b.M["lon"]))
}

func shown(rows []types.Item) (out []string) {
	for _, row := range rows {
		out = append(out, show(row))
	}
	return out
}

// checkFound compares an answer row by row. n is how many of the wanted rows it has.
func (m *derivedModel) checkFound(t *testing.T, api, what string, want []types.Item, n int, search func() ([]types.Item, error)) {
	t.Helper()
	m.used[api]++
	m.compare++
	m.soon(t, api, what, func() error {
		got, err := search()
		if err != nil {
			return err
		}
		if len(got) != n {
			return wrong(fmt.Errorf("%d rows, want %d; they are %v, of %v", len(got), n, shown(got), shown(want)))
		}
		left := shown(want)
		for i, row := range shown(got) {
			at := slices.Index(left, row)
			if at < 0 || at > 0 && n == len(want) {
				return wrong(fmt.Errorf("row %d of %d is %s, seen before: %v; the rows are %v", i, n, row, slices.Contains(shown(got[:i]), row), shown(want)))
			}
			left = slices.Delete(left, at, at+1)
		}
		return nil
	})
}

// newSearchModel has rows that were there before the indexes, and others that came later.
func newSearchModel(t *testing.T, c *testCluster) *derivedModel {
	t.Helper()
	m := newDerivedModel(t, random.Seed(), false, "", c.nodes...)
	m.views, m.indexes = nil, nil
	for range 100 {
		m.write(t)
	}
	m.createDerived(t)
	for range 50 { // with some rows that an index does not take
		m.write(t)
	}
	return m
}

// TestEveryNodeSearchesAllRows has nodes with the rows of two shards each.
func TestEveryNodeSearchesAllRows(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 7, 1, false)
	m := newSearchModel(t, c)
	m.exact = true // each shard has one replica, which is never behind
	m.check(t, 1)
	for _, x := range m.plugins {
		checkSearchOfOneShard(t, c, x)
	}
	for _, node := range c.nodes {
		if n := node.unnamed.Load(); n > 0 {
			t.Errorf("%d questions for %s are not about one shard", n, node.id)
		}
	}

	for _, x := range m.plugins {
		indexed := 0
		for _, node := range c.nodes {
			got, err := node.server.RebuildIndex(context.Background(), &cefaspb.RebuildIndexRequest{Table: x.base.name, Name: x.name})
			if err != nil {
				t.Fatal(err)
			}
			indexed += int(got.GetItemsIndexed())
		}
		want := len(x.base.rows)
		for _, row := range x.base.rows {
			if x.plugin == "ann" && len(row["emb"].Vec) == 2 {
				want--
			}
		}
		if indexed != want {
			t.Errorf("the nodes have %d rows in %s, want %d", indexed, x.name, want)
		}
	}
	m.check(t, 1)

	// Older nodes answer with the rows of all their shards.
	for _, node := range c.nodes {
		node.older.Store(true)
	}
	m.check(t, 1)

	// Some rows would be missing without a word.
	c.stop(c.nodes[2])
	for _, node := range c.nodes[:2] {
		for _, x := range m.plugins {
			if x.plugin == "geohash" {
				if got, err := x.places(node, place(45, 45), 3000, 0); err == nil || !notNow(err) {
					t.Errorf("%s: %d places without %s (%v)", node.id, len(got), c.nodes[2].id, err)
				}
				continue
			}
			for api, search := range modelSearches {
				if got, err := search(node, x, vector(1, 0, 0), 10); err == nil || !notNow(err) {
					t.Errorf("%s: %s finds %d rows without %s (%v)", node.id, api, len(got), c.nodes[2].id, err)
				}
			}
		}
	}
}

type candidateStream struct {
	grpc.ServerStream
	found []*cefaspb.IndexCandidate
}

func (s *candidateStream) Context() context.Context { return context.Background() }
func (s *candidateStream) Send(c *cefaspb.IndexCandidate) error {
	s.found = append(s.found, c)
	return nil
}

// checkSearchOfOneShard asks the nodes like a peer does, and like one of an older version.
func checkSearchOfOneShard(t *testing.T, c *testCluster, x *modelPlugin) {
	t.Helper()
	binds := map[string]*cefaspb.AttributeValue{":vector": attrPB(vector(1, 0, 0))}
	if x.plugin == "geohash" {
		binds = map[string]*cefaspb.AttributeValue{":center": attrPB(place(45, 45))}
	}
	ask := func(node *multiRaftServerNode, name string, shard *uint32, limit int32) ([]*cefaspb.IndexCandidate, error) {
		out := &candidateStream{}
		err := node.server.QueryIndex(&cefaspb.QueryIndexRequest{Table: x.base.name, IndexName: name, Binds: binds, ShardId: shard, Limit: limit}, out)
		return out.found, err
	}
	rows := 0
	for _, node := range c.nodes {
		own, shards := 0, 0
		for _, sh := range node.manager.Shards() {
			found, err := ask(node, x.name, &sh.ID, -1) // no limit
			if sh.Storage == nil || len(sh.Ranges) == 0 {
				if len(found) > 0 || err == nil && sh.Storage == nil {
					t.Errorf("%s has %d rows of shard %d (%v)", node.id, len(found), sh.ID, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s: shard %d: %v", node.id, sh.ID, err)
			}
			own, shards = own+len(found), shards+1
			for _, row := range found {
				pk, _ := storage.AttrCanonicalBytes(fromPB(row.GetKey())[x.base.keys.PK])
				if token := storage.TokenForPK(pk); !slices.ContainsFunc(sh.Ranges, func(r placement.TokenRange) bool { return r.Contains(token) }) {
					t.Errorf("%s: %s is not in shard %d", node.id, show(fromPB(row.GetKey())), sh.ID)
				}
			}
			if _, err := ask(node, "unknown", &sh.ID, 0); status.Code(err) != codes.Unavailable {
				t.Errorf("%s: an index that only the peer knows: %v", node.id, err)
			}
		}
		if all, err := ask(node, x.name, nil, 0); err != nil || len(all) != own || shards != 2 {
			t.Errorf("%s has %d rows in all its shards (%v), and %d in each of %d", node.id, len(all), err, own, shards)
		}
		rows += own
		if _, err := ask(node, "unknown", nil, 0); status.Code(err) != codes.NotFound {
			t.Errorf("%s: an unknown index: %v", node.id, err)
		}
	}
	if rows == 0 {
		t.Errorf("no node finds anything in %s", x.name)
	}
}

// TestSearchAsksAnotherReplica has a node whose answers to the others break off.
func TestSearchAsksAnotherReplica(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 4, 3, 2, false)
	m := newSearchModel(t, c)
	for _, node := range c.nodes {
		node.breaks.Store(true)
		m.check(t, 0.3)
		node.breaks.Store(false)
	}
}

// hookedIndex runs something between a query and its answer.
type hookedIndex struct {
	plugin.IndexPlugin
	answer func()
}

func (p hookedIndex) Query(desc index.Descriptor, q plugin.IndexQuery) (plugin.CandidateSet, error) {
	set, err := p.IndexPlugin.Query(desc, q)
	p.answer()
	return set, err
}

// TestShardSplitsDuringASearch gives half of the rows that a query has just found to another
// shard. They must not come twice.
func TestShardSplitsDuringASearch(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 1, 2, 1, false)
	var splits atomic.Bool
	registry := plugin.NewRegistry()
	for _, p := range []plugin.Plugin{vectorlsh.NewPlugin(), cosine.Op{}, euclidean.Op{}, hookedIndex{geohash.NewPlugin(), func() {
		if splits.CompareAndSwap(true, false) {
			c.change(t, "split", 1)
		}
	}}} {
		if err := registry.Register(p); err != nil {
			t.Fatal(err)
		}
	}
	c.nodes[0].server.AttachPluginRegistry(registry)
	m := newSearchModel(t, c)
	for range 3 {
		splits.Store(true)
		for range 5 {
			m.checkPlaces(t, c.nodes[0], m.plugins[1])
		}
		if splits.Load() {
			t.Fatal("the shard has not split")
		}
	}
}

// TestIndexesBelongToTheLeader asks another node to create an index. It may not know yet
// that there is one with this name.
func TestIndexesBelongToTheLeader(t *testing.T) {
	c := newTestCluster(t, 3, 2, 3, false)
	createEvents(t, c)
	c.lead(t, 0, c.nodes[1])
	req := &cefaspb.CreateIndexRequest{Descriptor_: &cefaspb.PluginIndexDescriptor{Table: "events", Name: "by_v", PluginName: "radix", PluginConfig: []byte(`{"field":"v"}`)}}
	unknown := &cefaspb.CreateIndexRequest{Descriptor_: &cefaspb.PluginIndexDescriptor{Table: "new", Name: "by_v", PluginName: "radix"}}
	for _, node := range []*multiRaftServerNode{c.nodes[0], c.nodes[2]} {
		for _, req := range []*cefaspb.CreateIndexRequest{req, unknown} {
			if _, err := node.server.CreateIndex(context.Background(), req); err == nil || !strings.Contains(err.Error(), "not leader") {
				t.Errorf("%s: an index of %s: %v", node.id, req.GetDescriptor_().GetTable(), err)
			}
		}
	}
	if _, err := c.nodes[1].server.CreateIndex(context.Background(), unknown); status.Code(err) != codes.NotFound {
		t.Errorf("an index of an unknown table: %v", err)
	}
	if _, err := c.nodes[1].server.CreateIndex(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodes[1].server.CreateIndex(context.Background(), req); status.Code(err) != codes.AlreadyExists {
		t.Errorf("the second index with this name: %v", err)
	}
	c.anywhere(t, "describe", func(*multiRaftServerNode) error { // soon every node knows it
		for _, node := range c.nodes {
			if _, err := node.server.DescribeIndex(context.Background(), &cefaspb.DescribeIndexRequest{Table: "events", Name: "by_v"}); err != nil {
				return err
			}
		}
		return nil
	})
}

// TestEveryNodeCountsAllRows asks the calls that read a whole table. No node has all of it.
func TestEveryNodeCountsAllRows(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 5, 1, false)
	ctx := context.Background()
	const table, rows, campaigns = "impressions", 90, 3 // hll keeps what it has seen by table and field
	c.anywhere(t, "create the table", func(n *multiRaftServerNode) error {
		_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: table, KeySchema: &cefaspb.KeySchema{Pk: "id"}}})
		return err
	})
	for i := range rows {
		item := pbItem{"id": pbString(fmt.Sprintf("i%d", i)), "user": attrPB(num(strconv.Itoa(i))), "campaign": pbString(fmt.Sprintf("c%d", i%campaigns)), "shown": attrPB(num("1"))}
		c.anywhere(t, "put a row", func(n *multiRaftServerNode) error {
			_, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: table, Item: item})
			return err
		})
	}
	for _, node := range c.nodes {
		if !slices.ContainsFunc(node.manager.Shards(), func(sh *cluster.Shard) bool { return !sh.HasReplica() }) {
			t.Fatalf("%s has every shard", node.id)
		}
		groups, err := node.server.Aggregate(ctx, &cefaspb.AggregateRequest{Table: table, GroupBy: []string{"campaign"}, Metrics: []string{"shown"}, MinGroupSize: 1})
		if err != nil {
			t.Fatalf("%s: %v", node.id, err)
		}
		if len(groups.GetRows()) != campaigns {
			t.Errorf("%s: %d groups, want %d", node.id, len(groups.GetRows()), campaigns)
		}
		for _, group := range groups.GetRows() {
			if group.GetMembers() != rows/campaigns || group.GetCounts()["shown"] != rows/campaigns {
				t.Errorf("%s: group %v, want %d members", node.id, group, rows/campaigns)
			}
		}
		for filter, want := range map[string]int64{"": rows, "campaign = :c": rows / campaigns} {
			req := &cefaspb.CohortCreateRequest{Table: table, Cohort: "all", Field: "user", Filter: filter}
			if filter != "" {
				req.Binds = pbItem{":c": pbString("c1")}
			}
			if got, err := node.server.CohortCreate(ctx, req); err != nil || got.GetMembers() != want {
				t.Errorf("%s: a cohort with filter %q has %d members (%v), want %d", node.id, filter, got.GetMembers(), err, want)
			}
		}
		if got, err := node.server.CohortEstimate(ctx, &cefaspb.CohortEstimateRequest{Table: table, Field: "user"}); err != nil || got.GetApproximateCount() < .8*rows || got.GetApproximateCount() > 1.2*rows {
			t.Errorf("%s: an estimate of %.0f users (%v), want about %d", node.id, got.GetApproximateCount(), err, rows)
		}
	}
}
