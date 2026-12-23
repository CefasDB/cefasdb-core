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
	"github.com/CefasDb/cefasdb/pkg/types"
)

type sameDistance struct{}

func (sameDistance) Name() string                                    { return "same" }
func (sameDistance) Supports(_, _ types.AttrType) bool               { return true }
func (sameDistance) Eval(_, _ types.AttributeValue) (float64, error) { return 0, nil }

// openCore returns a core of several shards on one node.
func openCore(t *testing.T, shards int) *core {
	t.Helper()
	mgr, err := cluster.Open(context.Background(), cluster.Config{Root: t.TempDir(), Shards: shards, SelfID: "n1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close() })
	shard0, _ := mgr.Shard(0)
	cat, err := catalog.New(shard0.Storage)
	if err != nil {
		t.Fatal(err)
	}
	c := &core{db: shard0.Storage, cat: cat}
	c.attachManager(mgr)
	return c
}

// startSplit returns the shard that takes over rows of the given one, and what ends
// the split.
func (c *core) startSplit(t *testing.T, shard uint32) (child placement.ShardPlacement, end func()) {
	t.Helper()
	ctx := context.Background()
	plan, err := c.manager.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: shard})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.manager.ApplyPlacement(ctx, placement.PlacementApplyRequest{Plan: plan}); err != nil {
		t.Fatal(err)
	}
	child = plan.After.Shards[len(plan.After.Shards)-1]
	return child, func() {
		t.Helper()
		if _, err := c.manager.FinalizeSplit(ctx, cluster.SplitFinalizeRequest{ParentShardID: shard, ChildShardID: child.ID}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestSelectWhenSplitEnds ends a split just before a SELECT, or after that has
// picked the shards to read. The parent then no longer has the rows that moved.
func TestSelectWhenSplitEnds(t *testing.T) {
	const rows = 40
	for _, before := range []bool{true, false} {
		t.Run(fmt.Sprintf("before=%v", before), func(t *testing.T) {
			c := openCore(t, 2)
			if err := c.cat.Create(types.TableDescriptor{Name: "docs", KeySchema: types.KeySchema{PK: "id"}}); err != nil {
				t.Fatal(err)
			}
			run := func(ex *cefassql.Executor, stmt string) *cefassql.Result {
				t.Helper()
				plan, err := cefassql.Compile(stmt, c.cat)
				if err != nil {
					t.Fatal(err)
				}
				res, err := c.executeSQL(context.Background(), ex, plan)
				if err != nil {
					t.Fatal(err)
				}
				return res
			}
			for i := range rows {
				run(&cefassql.Executor{}, fmt.Sprintf("INSERT INTO docs (id, n, emb) VALUES ('d%d', 0, [%d, 1])", i, i))
			}
			_, end := c.startSplit(t, 1)
			ended := false
			endSplit := func() {
				if !ended {
					ended = true
					end()
				}
			}
			if before {
				endSplit()
			}
			res := run(&cefassql.Executor{
				// Runs after a SELECT picked the shards to read.
				DistanceResolver: func(string, string, types.AttributeValue) (cquery.DistanceOp, error) {
					endSplit()
					return sameDistance{}, nil
				},
			}, fmt.Sprintf("SELECT id FROM docs ORDER BY emb ANN OF [0, 1] LIMIT %d", rows))
			if !ended {
				t.Fatal("the split did not end during the statement")
			}
			seen := map[string]int{}
			for _, row := range res.Rows {
				seen[row["id"].S]++
			}
			if len(res.Rows) != rows || len(seen) != rows {
				t.Errorf("SELECT returned %d rows, %d different ones, want %d", len(res.Rows), len(seen), rows)
			}
		})
	}
}
