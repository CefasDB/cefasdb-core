package sql_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// A spatial condition is one of the WHERE conditions, not a replacement for
// the others, for COUNT or for LIMIT.
func TestSpatialSelectAppliesWhereCountAndLimit(t *testing.T) {
	db, cat, ex := newSQL(t)
	td := types.TableDescriptor{
		Name:      "places",
		KeySchema: types.KeySchema{PK: "id"},
		SpatialIndexes: []types.SpatialIndexDescriptor{{
			Name: "by_loc", Kind: "geohash", Attributes: []string{"lat", "lon"}, Precision: 6,
		}},
	}
	if err := cat.Create(td); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ { // 0 to 4 are near the point, the odd ones are bars
		lat, kind := 40.7+float64(i)/1000, "cafe"
		if i == 5 {
			lat = 10
		}
		if i%2 == 1 {
			kind = "bar"
		}
		if err := db.PutItemWith(td, types.Item{
			"id":   {T: types.AttrS, S: fmt.Sprint(i)},
			"lat":  {T: types.AttrN, N: fmt.Sprint(lat)},
			"lon":  {T: types.AttrN, N: "-74.0"},
			"kind": {T: types.AttrS, S: kind},
		}, pebble.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	const near = "ST_DWithin(lat, Point(40.7, -74.0), 5000)"
	for query, want := range map[string]string{
		"SELECT id FROM places WHERE " + near:                                        "0 1 2 3 4",
		"SELECT id FROM places WHERE " + near + " AND kind = 'bar'":                  "1 3",
		"SELECT id FROM places WHERE id = '2' AND " + near:                           "2",
		"SELECT id FROM places WHERE " + near + " AND id = 'none'":                   "",
		"SELECT COUNT(*) FROM places WHERE " + near:                                  "count 5",
		"SELECT COUNT(*) FROM places WHERE " + near + " AND kind = 'bar'":            "count 2",
		"SELECT COUNT(*) FROM places WHERE " + near + " LIMIT 3":                     "count 3",
		"SELECT COUNT(*) FROM places WHERE " + near + " AND kind = 'cafe' LIMIT 100": "count 3",
	} {
		res := mustExec(t, ex, cat, query)
		var ids []string
		for _, row := range res.Rows {
			ids = append(ids, row["id"].S)
		}
		slices.Sort(ids)
		got := strings.Join(ids, " ")
		if strings.Contains(query, "COUNT") {
			got = fmt.Sprintf("count %d%s", res.AffectedRows, got)
		}
		if got != want {
			t.Errorf("%s = %q, want %q", query, got, want)
		}
	}
	if rows := mustExec(t, ex, cat, "SELECT id FROM places WHERE "+near+" AND kind = 'cafe' LIMIT 2").Rows; len(rows) != 2 {
		t.Errorf("LIMIT 2 returned %d rows", len(rows))
	}
}

// Conditions and orders that the engine cannot honour are errors: ignoring
// them gave wrong rows.
func TestSelectRejectsWhatItCannotHonour(t *testing.T) {
	_, cat, ex := newSQL(t)
	if err := cat.Create(types.TableDescriptor{
		Name:           "ev",
		KeySchema:      types.KeySchema{PK: "u", SK: "ts"},
		SpatialIndexes: []types.SpatialIndexDescriptor{{Name: "loc", Kind: "geohash", Attributes: []string{"lat", "lon"}, Precision: 6}},
	}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, ex, cat, "INSERT INTO ev (u, ts, lat, lon) VALUES ('a', '1', 1, 1)")
	const here = "ST_Within(lat, BBox(0.99, 0.99, 1.01, 1.01))"
	mustExec(t, ex, cat, "CREATE TABLE one (PRIMARY KEY (id))")
	mustExec(t, ex, cat, "INSERT INTO one (id) VALUES ('a')")
	for _, query := range []string{ // one row at most: any order will do
		"SELECT * FROM ev WHERE u = 'a' AND ts = '1' ORDER BY n",
		"SELECT * FROM ev WHERE u = 'a' AND ts = '1' AND lat = 1 ORDER BY n DESC",
		"SELECT * FROM one WHERE id = 'a' ORDER BY n",
	} {
		if rows := mustExec(t, ex, cat, query).Rows; len(rows) != 1 {
			t.Errorf("%s returned %d rows, want 1", query, len(rows))
		}
	}
	for query, want := range map[string]string{
		"SELECT * FROM ev WHERE u = 'a' ORDER BY n DESC":                "ORDER BY \"n\"",
		"SELECT * FROM ev WHERE " + here + " ORDER BY ts":               "ORDER BY",
		"SELECT * FROM ev WHERE " + here + " AND " + here:               "ST_WITHIN",
		"SELECT * FROM ev WHERE u = 'a' AND (ts = '2' OR " + here + ")": "ST_WITHIN",
		"SELECT * FROM ev ALLOW SCAN WHERE " + here + " LIMIT 1":        "ST_WITHIN",
	} {
		plan, err := cefassql.Compile(query, cat)
		if err == nil {
			_, err = ex.Execute(plan)
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want one about %s", query, err, want)
		}
	}
}

func TestSelectStopsWhenCanceled(t *testing.T) {
	db, cat, ex := newSQL(t)
	mustExec(t, ex, cat, "CREATE TABLE ev (PRIMARY KEY (u, ts))")
	td, err := cat.Describe("ev")
	if err != nil {
		t.Fatal(err)
	}
	var ops []pebble.BatchOp
	for i := 0; i < 1000; i++ {
		ops = append(ops, pebble.BatchOp{Op: pebble.BatchOpPut, Item: types.Item{
			"u": {T: types.AttrS, S: "a"}, "ts": {T: types.AttrS, S: fmt.Sprintf("%04d", i)},
		}})
	}
	if err := db.BatchWriteItem(td, ops); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, query := range []string{"SELECT COUNT(*) FROM ev WHERE u = 'a'", "SELECT COUNT(*) FROM ev ALLOW SCAN"} {
		plan, err := cefassql.Compile(query, cat)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ex.ExecuteContext(ctx, plan); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: err = %v, want canceled", query, err)
		}
	}
}
