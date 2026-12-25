package sql_test

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestSelectMatchesReference runs random SELECTs and compares each answer
// with the obvious way to compute it: check every row against the whole
// WHERE, sort, cut at LIMIT. In the tables that are not ordered the sort keys
// have one length: their keys do not keep numbers, or index sort keys that are
// prefixes of others, in order.
func TestSelectMatchesReference(t *testing.T) {
	for _, source := range []string{
		"disk", "memory", "colliding partitions", "index", "few columns in an index", "scan",
		"ordered numbers", "ordered numbers in memory", "ordered numbers in an index", "ordered numbers of a scan",
		"ordered texts", "ordered texts in memory", "ordered texts in an index", "ordered texts of a scan",
	} {
		t.Run(source, func(t *testing.T) {
			if source == "colliding partitions" {
				defer storage.SetPKHashForTesting(func([]byte) uint64 { return 7 })()
			}
			db, cat, ex := newSQL(t)
			rng := rand.New(rand.NewSource(int64(random.Seed())))
			pick := func(options ...string) string { return options[rng.Intn(len(options))] }
			ordered := strings.HasPrefix(source, "ordered")
			td := types.TableDescriptor{Name: "ev", KeySchema: types.KeySchema{PK: "u", SK: "ts", Ordered: ordered}}
			from, scan, few := "ev", strings.HasSuffix(source, "scan"), strings.HasPrefix(source, "few")
			switch {
			case strings.HasSuffix(source, "memory"):
				td.StorageClass = types.StorageClassMemory
			case strings.HasSuffix(source, "index"):
				td.KeySchema = types.KeySchema{PK: "id", Ordered: ordered}
				td.GSIs = []types.GSIDescriptor{{Name: "ix", KeySchema: types.KeySchema{PK: "u", SK: "ts"}}}
				if few { // SELECT * has only those
					td.GSIs[0].Projection = types.IndexProjection{Mode: "INCLUDE", Include: []string{"n", "id"}}
				}
				from = "ev USE INDEX (ix)"
			case scan:
				from = "ev ALLOW SCAN"
			}
			if err := cat.Create(td); err != nil {
				t.Fatal(err)
			}
			// sortKey(i) is less than sortKey(i+1).
			sortKey := func(i int) types.AttributeValue {
				return types.AttributeValue{T: types.AttrS, S: fmt.Sprintf("%03d", i)}
			}
			prefixes := []string{"0", "01", "07", ""}
			switch {
			case strings.HasPrefix(source, "ordered numbers"):
				sortKey = func(i int) types.AttributeValue {
					return types.AttributeValue{T: types.AttrN, N: fmt.Sprintf(pick("%d", "%d.0", "%d.", "%de0", "%d00E-2"), i-40)}
				}
			case ordered:
				words := []string{"", "a", "b"}
				for len(words) < 80 {
					word := words[rng.Intn(len(words))] + pick("a", "b", "\x00", "\x03", "'", "é", "\U0010ffff")
					if !slices.Contains(words, word) {
						words = append(words, word)
					}
				}
				slices.Sort(words)
				sortKey = func(i int) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: words[i]} }
				prefixes = []string{"a", "b", "ab", "é", "", "\U0010ffff", "a\U0010ffff", "\x00"}
			}
			quoted := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
			var all []types.Item
			for i := 0; i < 80; i++ {
				row := types.Item{
					"id": {T: types.AttrS, S: fmt.Sprint(i)},
					"u":  {T: types.AttrS, S: pick("a", "b")},
					"ts": sortKey(i),
					"st": {T: types.AttrS, S: pick("x", "y", "z")},
				}
				if rng.Intn(4) > 0 {
					row["n"] = types.AttributeValue{T: types.AttrN, N: fmt.Sprint(rng.Intn(20))}
				}
				if err := db.PutItemWith(td, row, pebble.PutOptions{}); err != nil {
					t.Fatal(err)
				}
				all = append(all, row)
			}
			for i := 0; i < 2000; i++ {
				where := []string{"u = '" + pick("a", "b") + "'"}
				for rng.Intn(3) > 0 {
					ts := func() string {
						if v := sortKey(rng.Intn(80)); v.T == types.AttrS {
							return quoted(v.S)
						} else {
							return v.N
						}
					}
					where = append(where, pick(
						"ts "+pick("=", "<>", "<", "<=", ">", ">=")+" "+ts(),
						ts()+" "+pick("=", "<>", "<", "<=", ">", ">=")+" ts",
						"ts BETWEEN "+ts()+" AND "+ts(),
						"begins_with(ts, "+quoted(pick(prefixes...))+")",
						"st = 'x'", "NOT st = 'x'", "n > 10", "(st = 'x' OR n < 5)", "size(st) = 1", "st BETWEEN 'x' AND 'y'", "'y' >= st",
						"attribute_exists(n)", "attribute_not_exists(n)", "st <> 'x'", "u = 'a'"))
				}
				rng.Shuffle(len(where), func(i, j int) { where[i], where[j] = where[j], where[i] })
				desc, limit := rng.Intn(2) == 0, rng.Intn(6)
				count := rng.Intn(4) == 0
				query := pick("SELECT * ", "SELECT ts, n ")
				whole := query == "SELECT * "
				if count {
					query = "SELECT COUNT(*) "
				}
				query += "FROM " + from + " WHERE " + strings.Join(where, " AND ")
				if scan {
					desc, limit = false, limit+1
				} else if desc {
					query += " ORDER BY ts DESC"
				}
				if limit > 0 {
					query += fmt.Sprintf(" LIMIT %d", limit)
				}

				stmt, err := cefassql.Parse(query)
				if err != nil {
					t.Fatalf("%s: %v", query, err)
				}
				shown := func(row types.Item) string { return fmt.Sprintf("%q/%s", row["ts"].S+row["ts"].N, row["n"].N) }
				var want []string
				for _, row := range all {
					ok, err := cefassql.EvalBool(stmt.(*cefassql.SelectStmt).Where, row, nil)
					if err != nil {
						t.Fatalf("%s: %v", query, err)
					}
					if ok && few && whole {
						row = types.Item{"n": row["n"]}
					}
					if ok {
						want = append(want, shown(row))
					}
				}
				if desc {
					slices.Reverse(want)
				}
				matches := want
				if limit > 0 && len(want) > limit {
					want = want[:limit]
				}

				plan, err := cefassql.PlanStmt(stmt, cat)
				if err != nil {
					t.Fatalf("%s: %v", query, err)
				}
				res, err := ex.Execute(plan)
				if err != nil {
					t.Fatalf("%s: %v", query, err)
				}
				if count {
					if res.AffectedRows != len(want) || len(res.Rows) != 0 {
						t.Fatalf("%s = %d (%d rows), want %d", query, res.AffectedRows, len(res.Rows), len(want))
					}
					continue
				}
				var got []string
				for _, row := range res.Rows {
					if _, ok := row["st"]; ok != (whole && !few) {
						t.Fatalf("%s returned the columns of %v", query, row)
					}
					got = append(got, shown(row))
				}
				if scan { // no order: any distinct matches will do
					slices.Sort(got)
					distinct := len(slices.Compact(slices.Clone(got))) == len(got)
					for _, id := range got {
						distinct = distinct && slices.Contains(matches, id)
					}
					if len(got) != len(want) || !distinct {
						t.Fatalf("%s\n got %v\nwant %d of %v", query, got, len(want), matches)
					}
				} else if !slices.Equal(got, want) {
					t.Fatalf("%s\n got %v\nwant %v", query, got, want)
				}
			}
		})
	}
}
