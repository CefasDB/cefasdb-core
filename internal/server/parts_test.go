package server_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// TestOrderOverManyPages reads a partition of a GSI, of a view and of a global index whose
// rows come from several shards, with many pages from each. No node has all the shards.
func TestOrderOverManyPages(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := newTestCluster(t, 4, 4, 3, false)
	c.anywhere(t, "create events", func(n *multiRaftServerNode) error {
		_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{
			Name: "events", KeySchema: &cefaspb.KeySchema{Pk: "id"},
			Gsis: []*cefaspb.GSIDescriptor{{Name: "by_owner", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "at"}}},
		}})
		return err
	})
	c.anywhere(t, "create the view", func(n *multiRaftServerNode) error {
		_, err := n.server.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: &cefaspb.MaterializedViewDescriptor{
			Name: "events_at", BaseTable: "events", KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "at"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER},
		}})
		return err
	})
	c.anywhere(t, "create the index", func(n *multiRaftServerNode) error {
		_, err := n.server.CreateGlobalIndex(ctx, &cefaspb.CreateGlobalIndexRequest{Descriptor_: &cefaspb.GlobalIndexDescriptor{
			Name: "events_owner", BaseTable: "events", IndexedColumn: "owner", ProjectedColumns: []string{"at"},
		}})
		return err
	})

	// Shard 1 has the first rows, shard 2 the last ones, and shard 3 has some everywhere.
	const perShard = 700
	var want []string // the times, in order
	ids := map[string]string{}
	ops := map[uint32][]*cefaspb.BatchWriteOp{} // a node takes only those of shards that it leads
	for i, of := 0, map[uint32]int{}; of[1] < perShard || of[2] < perShard || of[3] < perShard; i++ {
		id := fmt.Sprintf("e%d", i)
		token := storage.TokenForPK([]byte(id))
		shard := uint32(slices.IndexFunc(c.nodes[0].manager.Placement().Shards, func(sh placement.ShardPlacement) bool {
			return slices.ContainsFunc(sh.Ranges, func(r placement.TokenRange) bool { return r.Contains(token) })
		}))
		k := of[shard]
		if of[shard]++; k >= perShard {
			continue
		}
		at := fmt.Sprintf("%06d", map[uint32]int{1: 3*k + 1, 2: 6*perShard + 3*k + 2, 3: 12 * k}[shard])
		want, ids[at] = append(want, at), id
		item := eventItem("o", id, "1")
		item["at"] = pbString(at)
		ops[shard] = append(ops[shard], &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: item})
	}
	slices.Sort(want)
	for _, ofShard := range ops {
		for some := range slices.Chunk(ofShard, 100) {
			c.anywhere(t, "put", func(n *multiRaftServerNode) error {
				_, err := n.server.BatchWriteItem(ctx, &cefaspb.BatchWriteItemRequest{Table: "events", Ops: some})
				return err
			})
		}
	}

	times := func(items []*cefaspb.Item) (out []string) {
		for _, item := range items {
			out = append(out, item.GetAttributes()["at"].GetS())
		}
		return out
	}
	same := func(what string, want []string, read func() ([]string, error)) {
		t.Helper()
		var got []string
		var err error
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if got, err = read(); err == nil && slices.Equal(got, want) {
				return
			}
		}
		at := 0
		for at < len(got) && at < len(want) && got[at] == want[at] {
			at++
		}
		t.Errorf("%s: %d rows, want %d; the first difference is at %d (%v)", what, len(got), len(want), at, err)
	}
	upTo := func(rows []string, limit int) []string {
		if limit == 0 {
			return rows
		}
		return rows[:min(limit, len(rows))]
	}
	low, high := want[len(want)/5], want[len(want)*4/5]
	between := want[len(want)/5 : len(want)*4/5]
	after := want[len(want)/5+1 : len(want)*4/5+1] // the first one is left out, the last one is not
	var begins []string
	for _, at := range want {
		if strings.HasPrefix(at, "0012") {
			begins = append(begins, at)
		}
	}
	reversed := slices.Clone(want)
	slices.Reverse(reversed)
	byKey := slices.Clone(want) // a global index is in the order of the ids
	slices.SortFunc(byKey, func(a, b string) int { return strings.Compare(ids[a], ids[b]) })
	for i, node := range c.nodes {
		if i == 0 {
			var without int
			for _, sh := range node.manager.Shards() {
				if !sh.HasReplica() {
					without++
				}
			}
			if without == 0 {
				t.Error("the first node has every shard")
			}
		}
		if !random.Case(i, 2) {
			continue
		}
		for _, limit := range []int{0, 1, 40, 256, 257, 1500, 5000} {
			query := func(table, index, low, high string) func() ([]string, error) {
				req := &cefaspb.QueryRequest{Table: table, IndexName: index, PkValue: pbString("o"), Limit: int32(limit)}
				if low != "" {
					req.SkLow, req.SkHigh = pbString(low), pbString(high)
				}
				return func() ([]string, error) {
					out := &itemStream{}
					err := node.server.Query(req, out)
					return times(out.items), err
				}
			}
			sql := func(format string, args ...any) func() ([]string, error) {
				text := fmt.Sprintf(format, args...)
				if limit > 0 {
					text += fmt.Sprintf(" LIMIT %d", limit)
				}
				return func() ([]string, error) {
					got, err := node.server.Sql(ctx, &cefaspb.SqlRequest{Query: text})
					return times(got.GetRows()), err
				}
			}
			on := fmt.Sprintf(" on %s with limit %d", node.id, limit)
			same("the GSI"+on, upTo(want, limit), query("events", "by_owner", "", ""))
			same("a part of the GSI"+on, upTo(between, limit), query("events", "by_owner", low, high))
			same("the view"+on, upTo(want, limit), query("events_at", "", "", ""))
			same("a part of the view"+on, upTo(between, limit), query("events_at", "", low, high))
			same("the index"+on, upTo(byKey, limit), query("events", "events_owner", "", ""))
			same("the GSI backwards"+on, upTo(reversed, limit), sql("SELECT * FROM events USE INDEX (by_owner) WHERE owner = 'o' ORDER BY at DESC"))
			same("the view backwards"+on, upTo(reversed, limit), sql("SELECT * FROM events_at WHERE owner = 'o' ORDER BY at DESC"))
			for _, from := range []string{"events USE INDEX (by_owner)", "events_at"} {
				same("the range from "+from+on, upTo(after, limit), sql("SELECT * FROM %s WHERE owner = 'o' AND at > '%s' AND at <= '%s'", from, low, high))
				same("the prefix from "+from+on, upTo(begins, limit), sql("SELECT * FROM %s WHERE owner = 'o' AND begins_with(at, '0012')", from))
			}
		}
	}
}
