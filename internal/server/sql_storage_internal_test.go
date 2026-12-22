package server

import (
	"context"
	"fmt"
	"testing"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	cquery "github.com/CefasDb/cefasdb/internal/core/query"
	"github.com/CefasDb/cefasdb/internal/placement"
	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

type sameDistance struct{}

func (sameDistance) Name() string                                    { return "same" }
func (sameDistance) Supports(_, _ types.AttrType) bool               { return true }
func (sameDistance) Eval(_, _ types.AttributeValue) (float64, error) { return 0, nil }

// TestStatementWhenSplitEnds ends a split just before a statement, or in the
// middle of it. The parent then no longer has the rows that moved: a SELECT must
// read again, and a write must run once, on the right shard.
func TestStatementWhenSplitEnds(t *testing.T) {
	ctx := context.Background()
	const rows = 40
	for name, end := range map[string]func(*testing.T, *cluster.Manager, types.TableDescriptor, placement.PlacementCatalog){
		"on this node": func(t *testing.T, mgr *cluster.Manager, _ types.TableDescriptor, _ placement.PlacementCatalog) {
			if _, err := mgr.FinalizeSplit(ctx, cluster.SplitFinalizeRequest{ParentShardID: 1, ChildShardID: 2}); err != nil {
				t.Fatal(err)
			}
		},
		// What replication brings to this node's shards.
		"on another node": func(t *testing.T, mgr *cluster.Manager, td types.TableDescriptor, during placement.PlacementCatalog) {
			after := placement.NextCatalog(during)
			parent, child := &after.Shards[1], &after.Shards[2]
			parent.State, child.State = placement.ShardStateActive, placement.ShardStateActive
			parent.Ranges[0].End = child.Ranges[0].Start
			raw, err := placement.EncodePlacement(after)
			if err != nil {
				t.Fatal(err)
			}
			shard0, _ := mgr.Shard(0)
			from, _ := mgr.Shard(1)
			to, _ := mgr.Shard(2)
			if err := shard0.Storage.Set([]byte("cefas/cluster/placement"), raw); err != nil {
				t.Fatal(err)
			}
			all, err := from.Storage.ScanTable(td.Name, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range all {
				if !child.Ranges[0].Contains(mgr.Router().TokenForPK([]byte(row["id"].S))) {
					continue
				}
				if err := to.Storage.PutItemWith(td, row, pebble.PutOptions{}); err != nil {
					t.Fatal(err)
				}
				if err := from.Storage.DeleteItemWith(td, row, pebble.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			}
		},
	} {
		for _, c := range []struct {
			verb   string
			before bool
		}{{"SELECT", true}, {"SELECT", false}, {"UPDATE", true}, {"UPDATE", false}} {
			t.Run(fmt.Sprintf("%s/%s/before=%v", name, c.verb, c.before), func(t *testing.T) {
				mgr, err := cluster.Open(ctx, cluster.Config{Root: t.TempDir(), Shards: 2, SelfID: "n1"})
				if err != nil {
					t.Fatal(err)
				}
				defer mgr.Close()
				shard0, _ := mgr.Shard(0)
				cat, err := catalog.New(shard0.Storage)
				if err != nil {
					t.Fatal(err)
				}
				td := types.TableDescriptor{Name: "docs", KeySchema: types.KeySchema{PK: "id"}}
				if err := cat.Create(td); err != nil {
					t.Fatal(err)
				}
				run := func(ex *cefassql.Executor, stmt string) *cefassql.Result {
					t.Helper()
					plan, err := cefassql.Compile(stmt, cat)
					if err != nil {
						t.Fatal(err)
					}
					res, err := executeSQL(ctx, ex, shard0.Storage, mgr, cat, plan)
					if err != nil {
						t.Fatal(err)
					}
					return res
				}
				for i := range rows {
					run(&cefassql.Executor{}, fmt.Sprintf("INSERT INTO docs (id, n, emb) VALUES ('d%d', 0, [%d, 1])", i, i))
				}
				plan, err := mgr.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 1})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := mgr.ApplyPlacement(ctx, placement.PlacementApplyRequest{Plan: plan}); err != nil {
					t.Fatal(err)
				}

				moved := ""
				for i := range rows {
					if id := fmt.Sprintf("d%d", i); plan.After.Shards[2].Ranges[0].Contains(mgr.Router().TokenForPK([]byte(id))) {
						moved = id
					}
				}
				stmt := map[string]string{
					"SELECT": fmt.Sprintf("SELECT id FROM docs ORDER BY emb ANN OF [0, 1] LIMIT %d", rows),
					"UPDATE": "UPDATE docs SET n = n + 1 WHERE id = '" + moved + "'",
				}[c.verb]

				ended := false
				endSplit := func() {
					if !ended {
						ended = true
						end(t, mgr, td, plan.After)
					}
				}
				if c.before {
					endSplit()
				}
				res := run(&cefassql.Executor{
					// Runs after a SELECT picked the shards to read.
					DistanceResolver: func(string, string, types.AttributeValue) (cquery.DistanceOp, error) {
						endSplit()
						return sameDistance{}, nil
					},
					// Runs after the write.
					MutationHook: func(cefassql.ItemMutation) error {
						endSplit()
						return nil
					},
				}, stmt)
				if !ended {
					t.Fatal("the split did not end during the statement")
				}
				if c.verb == "SELECT" && len(res.Rows) != rows {
					t.Errorf("SELECT returned %d of %d rows", len(res.Rows), rows)
				}
				got := run(&cefassql.Executor{}, "SELECT n FROM docs WHERE id = '"+moved+"'")
				if want := map[string]string{"SELECT": "0", "UPDATE": "1"}[c.verb]; len(got.Rows) != 1 || got.Rows[0]["n"].N != want {
					t.Errorf("n of %s is %v, want %s", moved, got.Rows, want)
				}
			})
		}
	}
}
