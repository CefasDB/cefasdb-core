package sql_test

import (
	"maps"
	"reflect"
	"testing"

	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

func TestSQLCountStar(t *testing.T) {
	_, cat, ex := newSQL(t)
	mustExec(t, ex, cat, "CREATE TABLE t (PRIMARY KEY (uid, ts))")
	for _, ts := range []string{"1", "2", "3", "4", "5"} {
		mustExec(t, ex, cat, "INSERT INTO t (uid, ts) VALUES ('a', '"+ts+"')")
	}
	res := mustExec(t, ex, cat, "SELECT COUNT(*) FROM t WHERE uid = 'a'")
	if res.AffectedRows != 5 {
		t.Fatalf("count = %d, want 5", res.AffectedRows)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("count should not return rows: %+v", res.Rows)
	}
	res = mustExec(t, ex, cat, "SELECT COUNT(*) FROM t WHERE uid = 'a' AND ts BETWEEN '2' AND '4'")
	if res.AffectedRows != 3 {
		t.Fatalf("count with range = %d, want 3", res.AffectedRows)
	}
}

func TestSQLReturningInsertNew(t *testing.T) {
	_, cat, ex := newSQL(t)
	mustExec(t, ex, cat, "CREATE TABLE t (PRIMARY KEY (id))")
	res := mustExec(t, ex, cat, "INSERT INTO t (id, v) VALUES ('a', 'hello') RETURNING *")
	if len(res.Rows) != 1 || res.Rows[0]["v"].S != "hello" {
		t.Fatalf("RETURNING * on INSERT: %+v", res.Rows)
	}
}

func TestSQLReturningUpdateNewAndOld(t *testing.T) {
	_, cat, ex := newSQL(t)
	mustExec(t, ex, cat, "CREATE TABLE t (PRIMARY KEY (id))")
	mustExec(t, ex, cat, "INSERT INTO t (id, v) VALUES ('a', 'before')")
	res := mustExec(t, ex, cat, "UPDATE t SET v = 'after' WHERE id = 'a' RETURNING NEW")
	if len(res.Rows) != 1 || res.Rows[0]["v"].S != "after" {
		t.Fatalf("RETURNING NEW: %+v", res.Rows)
	}
	mustExec(t, ex, cat, "UPDATE t SET v = 'newer' WHERE id = 'a'")
	res = mustExec(t, ex, cat, "UPDATE t SET v = 'newest' WHERE id = 'a' RETURNING OLD")
	if len(res.Rows) != 1 || res.Rows[0]["v"].S != "newer" {
		t.Fatalf("RETURNING OLD: %+v", res.Rows)
	}
}

func TestSQLReturningDeleteOld(t *testing.T) {
	_, cat, ex := newSQL(t)
	mustExec(t, ex, cat, "CREATE TABLE t (PRIMARY KEY (id))")
	mustExec(t, ex, cat, "INSERT INTO t (id, v) VALUES ('a', 'gone')")
	res := mustExec(t, ex, cat, "DELETE FROM t WHERE id = 'a' RETURNING OLD")
	if len(res.Rows) != 1 || res.Rows[0]["v"].S != "gone" {
		t.Fatalf("RETURNING OLD on DELETE: %+v", res.Rows)
	}
}

func TestSQLPartiQLBind(t *testing.T) {
	_, cat, ex := newSQL(t)
	mustExec(t, ex, cat, "CREATE TABLE t (PRIMARY KEY (id))")
	// PartiQL-style placeholder substitution converts the statement
	// to plain cefas SQL before compile, so the parser handles ?
	// values transparently.
	bound, err := cefassql.BindPartiQL("INSERT INTO t (id, v) VALUES (?, ?)", []cefassql.PartiQLParameter{
		{S: strPtr("k1")}, {S: strPtr("hello")},
	})
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	mustExec(t, ex, cat, bound)
	res := mustExec(t, ex, cat, "SELECT * FROM t WHERE id = 'k1'")
	if res.Rows[0]["v"].S != "hello" {
		t.Fatalf("partiql bind did not store value: %+v", res.Rows[0])
	}
}

func strPtr(s string) *string { return &s }

// TestUpdateKeepsTheOldRow checks that a change of a list or a set changes only the attribute
// that it is for: not the old row, nor another list that began like it.
func TestUpdateKeepsTheOldRow(t *testing.T) {
	db, cat, ex := newSQL(t)
	td := types.TableDescriptor{Name: "t", KeySchema: types.KeySchema{PK: "id"}}
	if err := cat.Create(td); err != nil {
		t.Fatal(err)
	}
	text := func(s string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: s} }
	list := func(all ...string) types.AttributeValue {
		out := types.AttributeValue{T: types.AttrL}
		for _, s := range all {
			out.L = append(out.L, text(s))
		}
		return out
	}
	old := types.Item{
		"id": text("1"), "l": list("x", "y"),
		"tags": {T: types.AttrSS, SS: []string{"a", "b", "c"}}, "codes": {T: types.AttrNS, NS: []string{"1", "2", "3"}},
	}
	for stmt, changed := range map[string]types.Item{
		"DELETE tags 'a'": {"tags": {T: types.AttrSS, SS: []string{"b", "c"}}},
		"DELETE codes 2":  {"codes": {T: types.AttrNS, NS: []string{"1", "3"}}},
		"SET a = list_append(l, 'z'), b = list_append(a, '1'), c = list_append(a, '2'), l = list_prepend(l, '0')": {
			"a": list("x", "y", "z"), "b": list("x", "y", "z", "1"), "c": list("x", "y", "z", "2"), "l": list("0", "x", "y"),
		},
	} {
		if err := db.PutItemWith(td, old, pebble.PutOptions{}); err != nil {
			t.Fatal(err)
		}
		got := mustExec(t, ex, cat, "UPDATE t "+stmt+" WHERE id = '1' RETURNING OLD").Rows
		if len(got) != 1 || !reflect.DeepEqual(got[0], old) {
			t.Errorf("%s: the old row is %v, want %v", stmt, got, old)
		}
		want := maps.Clone(old)
		maps.Copy(want, changed)
		if got := mustExec(t, ex, cat, "SELECT * FROM t WHERE id = '1'").Rows; len(got) != 1 || !reflect.DeepEqual(got[0], want) {
			t.Errorf("%s: the row is %v, want %v", stmt, got, want)
		}
	}
}
