package pebble

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/spatial"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// sortValues are sort keys, of which some are equal. Neither the texts of the numbers nor the
// texts with something after them sort like the values.
var sortValues = []types.AttributeValue{
	streamN("-12"), streamN("-12.0"), streamN("-2"), streamN("0"), streamN("-0"), streamN("0.5"), streamN(".5"), streamN("1"), streamN("2"),
	streamN("3"), streamN("9"), streamN("10"), streamN("1e1"), streamN("12"), streamN("23"), streamN("123"),
	streamS(""), streamS("\x00"), streamS("\x02"), streamS("\x03"), streamS("10"), streamS("9"), streamS("a"), streamS("a\x00"), streamS("ab"), streamS("b"),
}

// orderedTable has every kind of key that a sort key is part of, except a text index.
func orderedTable(class string) types.TableDescriptor {
	return types.TableDescriptor{
		Name:         "ordered",
		StorageClass: class,
		KeySchema:    types.KeySchema{PK: "id", SK: "at", Ordered: true},
		TTLAttribute: "exp",
		GSIs: []types.GSIDescriptor{
			{Name: "by_kind", KeySchema: types.KeySchema{PK: "kind", SK: "n"}, Projection: types.IndexProjection{Mode: "ALL"}},
			{Name: "kinds", KeySchema: types.KeySchema{PK: "kind"}, Projection: types.IndexProjection{Mode: "ALL"}},
		},
		LSIs: []types.LSIDescriptor{{Name: "by_n", SK: "n", Projection: types.IndexProjection{Mode: "ALL"}}},
		SpatialIndexes: []types.SpatialIndexDescriptor{
			{Name: "by_location", Kind: SpatialKindGeohash, Attributes: []string{"lat", "lon"}, Precision: 3},
			{Name: "by_xy", Kind: SpatialKindZorder, Attributes: []string{"lat", "lon"}, Ranges: []types.NumRange{{Lo: 0, Hi: 100}, {Lo: 0, Hi: 100}}},
		},
	}
}

// valueText is the same for equal values, and for no others.
func valueText(v types.AttributeValue) string {
	if v.T == types.AttrN {
		if n, ok := new(big.Rat).SetString(v.N); ok {
			return "N" + n.RatString()
		}
	}
	return fmt.Sprintf("%d%q", v.T, v.S)
}

// orderedRows knows the rows of an ordered table.
type orderedRows struct {
	td   types.TableDescriptor
	rng  *rand.Rand
	rows map[string]types.Item
}

func rowText(item types.Item) string { return valueText(item["id"]) + valueText(item["at"]) }

func (m *orderedRows) value() types.AttributeValue { return sortValues[m.rng.IntN(len(sortValues))] }

func (m *orderedRows) row(expired bool) types.Item {
	item := types.Item{
		"id": streamS(fmt.Sprintf("id-%d", m.rng.IntN(5))), "at": m.value(), "exp": streamN("4000000000"), "v": streamN(fmt.Sprint(m.rng.IntN(1000))),
		"lat": streamN(fmt.Sprint(m.rng.IntN(80))), "lon": streamN(fmt.Sprint(m.rng.IntN(80))),
	}
	if m.rng.IntN(5) > 0 {
		item["n"] = m.value()
	}
	if m.rng.IntN(5) > 0 {
		item["kind"] = streamS(fmt.Sprintf("k%d", m.rng.IntN(3)))
	}
	if expired && m.rng.IntN(6) == 0 {
		item["exp"] = streamN("1000000000")
	}
	return item
}

func (m *orderedRows) randomRange() (r KeyRange) {
	if m.rng.IntN(4) > 0 {
		r.Low = m.value()
	}
	if m.rng.IntN(4) > 0 {
		r.High = m.value()
	}
	r.ExcludeLow, r.IncludeHigh, r.Desc = m.rng.IntN(2) == 0, m.rng.IntN(2) == 0, m.rng.IntN(2) == 0
	return r
}

// want returns the rows that a query must find, in order: those with a value of an attribute
// that have a sort key in a range.
func (m *orderedRows) want(attribute string, value types.AttributeValue, sortKey string, r KeyRange) (out []types.Item) {
	for _, row := range m.rows {
		sk, ok := row[sortKey]
		if ok && valueText(row[attribute]) == valueText(value) && r.Has(sk) {
			out = append(out, row)
		}
	}
	slices.SortFunc(out, func(a, b types.Item) int {
		order, err := storage.CompareOrdered(a[sortKey], b[sortKey])
		if order == 0 && err == nil {
			order, err = storage.CompareOrdered(a["at"], b["at"])
		}
		if err != nil {
			panic(err)
		}
		if r.Desc {
			order = -order
		}
		return order
	})
	return out
}

// check compares the answers of a store with the rows that match some random queries.
func (m *orderedRows) check(t *testing.T, db *DB) {
	t.Helper()
	visit := func(limit int, read func(RowVisitor) error) []types.Item {
		t.Helper()
		items, err := collectRows(limit, read)
		if err != nil {
			t.Fatal(err)
		}
		return items
	}
	// ties: rows with one sort key can come in any order.
	compare := func(what string, got, want []types.Item, limit int, sortKey string, ties bool) {
		t.Helper()
		all := want
		if limit > 0 && len(want) > limit {
			want = want[:limit]
		}
		show := func(items []types.Item, keys ...string) (out []string) {
			for _, item := range items {
				var text []string
				for _, key := range keys {
					text = append(text, valueText(item[key]))
				}
				out = append(out, strings.Join(text, " "))
			}
			return out
		}
		keys := []string{sortKey}
		if !ties {
			keys = append(keys, "at", "v")
		}
		if g, w := show(got, keys...), show(want, keys...); !slices.Equal(g, w) {
			t.Fatalf("%s:\n got %v\nwant %v", what, g, w)
		}
		seen := map[string]bool{}
		for _, item := range got {
			if id := rowText(item); seen[id] || !slices.ContainsFunc(all, func(w types.Item) bool { return rowText(w) == id && w["v"].N == item["v"].N }) {
				t.Fatalf("%s: %v is there twice, or should not be there", what, item)
			} else {
				seen[id] = true
			}
		}
	}
	for range 40 {
		id, kind, limit := streamS(fmt.Sprintf("id-%d", m.rng.IntN(6))), streamS(fmt.Sprintf("k%d", m.rng.IntN(4))), m.rng.IntN(6)
		r := m.randomRange()
		got := visit(limit, func(v RowVisitor) error { return db.VisitPartition(m.td.Name, m.td.KeySchema, id, r, v) })
		compare(fmt.Sprintf("%v in %v limit %d", id.S, r, limit), got, m.want("id", id, "at", r), limit, "at", false)
		got = visit(limit, func(v RowVisitor) error { return db.VisitGSI(m.td, "by_kind", kind, r, v) })
		compare(fmt.Sprintf("GSI %v in %v limit %d", kind.S, r, limit), got, m.want("kind", kind, "n", r), limit, "n", true)
		got = visit(0, func(v RowVisitor) error { return db.VisitGSI(m.td, "kinds", kind, KeyRange{}, v) })
		if want := m.want("kind", kind, "at", KeyRange{}); len(got) != len(want) {
			t.Fatalf("GSI without a sort key: %d rows of %v, want %d", len(got), kind.S, len(want))
		}
		r = KeyRange{Low: r.Low, High: r.High}
		got, err := db.QueryByLSI(m.td, "by_n", id, QueryOptions{SKLow: r.Low, SKHigh: r.High, Limit: limit})
		requireLockTestSuccess(t, err)
		compare(fmt.Sprintf("LSI %v in %v limit %d", id.S, r, limit), got, m.want("id", id, "n", r), limit, "n", false)
		got, err = db.QueryByPKRange(m.td.Name, m.td.KeySchema, id, r.Low, r.High, limit)
		requireLockTestSuccess(t, err)
		compare(fmt.Sprintf("%v in %v limit %d", id.S, r, limit), got, m.want("id", id, "at", r), limit, "at", false)

		key := types.Item{"id": id, "at": m.value()}
		item, err := db.GetItem(m.td.Name, m.td.KeySchema, key)
		want, ok := m.rows[rowText(key)]
		if ok != (err == nil) || !ok && !errors.Is(err, types.ErrItemNotFound) || item["v"].N != want["v"].N {
			t.Fatalf("the item %v is %v, %v, want %v", key, item, err, want)
		}
	}
	side := float64(m.rng.IntN(80))
	zr := spatial.ZRange{Lo: 0, Hi: 100}
	for index, q := range map[string]SpatialQuery{
		"by_location": {BBox: &spatial.BBox{MaxLat: side, MaxLon: side}},
		"by_xy":       {Z: &spatial.ZBBox{Lo: []uint32{0, 0}, Hi: []uint32{zr.Normalize(side), zr.Normalize(side)}}},
	} {
		items, err := db.SpatialQueryItems(m.td, index, q)
		requireLockTestSuccess(t, err)
		found := map[string]bool{}
		for _, item := range items {
			found[rowText(item)] = true
		}
		for id, row := range m.rows {
			lat, _ := new(big.Rat).SetString(row["lat"].N)
			lon, _ := new(big.Rat).SetString(row["lon"].N)
			edge := big.NewRat(int64(side), 1)
			if inside := lat.Cmp(edge) <= 0 && lon.Cmp(edge) <= 0; inside != found[id] {
				t.Fatalf("%s to %v: found %v: %v", index, side, row, found[id])
			}
		}
		if len(found) != len(items) {
			t.Fatalf("%s: %d rows, of which only %d are different", index, len(items), len(found))
		}
	}
}

// checkKeys compares a store with one that never had anything but some rows of the model.
func (m *orderedRows) checkKeys(t *testing.T, what string, db *DB, has func(token uint64) bool) {
	t.Helper()
	fresh := openChangeLogTestDBWithOptions(t, Options{ChangeLogMode: ChangeLogModeOff})
	for _, row := range m.rows {
		if has(storage.TokenForPK([]byte(row["id"].S))) {
			requireLockTestSuccess(t, fresh.PutItemWith(m.td, row, PutOptions{}))
		}
	}
	if got, want := tableKeys(t, db), tableKeys(t, fresh); !slices.Equal(got, want) {
		t.Fatalf("%s has %d keys, want %d", what, len(got), len(want))
	}
}

// TestOrderedTable writes, deletes, expires and moves rows with sort keys of every kind, in
// the table and in its indexes, and compares every read with the rows that there are.
func TestOrderedTable(t *testing.T) {
	for _, class := range []string{types.StorageClassDisk, types.StorageClassMemory} {
		for _, seed := range random.Seeds(4) {
			t.Run(fmt.Sprintf("%s %d", class, seed), func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				db := openChangeLogTestDBWithOptions(t, Options{ChangeLogMode: ChangeLogModeOff})
				m := &orderedRows{td: orderedTable(class), rng: rand.New(rand.NewPCG(seed, 3)), rows: map[string]types.Item{}}
				for range 8 {
					for range 60 {
						row := m.row(true)
						key := keyItemFromItem(row, m.td.KeySchema)
						switch m.rng.IntN(6) {
						case 0:
							requireLockTestSuccess(t, db.DeleteItemWith(m.td, key, DeleteOptions{}))
							delete(m.rows, rowText(key))
							continue
						case 1:
							var ops []BatchOp
							for range 3 {
								other := m.row(false)
								ops = append(ops, BatchOp{Op: BatchOpPut, Item: other})
								m.rows[rowText(other)] = other
							}
							ops = append(ops, BatchOp{Op: BatchOpDelete, Key: key})
							delete(m.rows, rowText(key))
							requireLockTestSuccess(t, db.BatchWriteItem(m.td, ops))
							continue
						case 2:
							_, _, err := db.UpdateItemFunc(m.td, key, func(prior types.Item) (types.Item, error) {
								if (prior != nil) != (m.rows[rowText(key)] != nil) {
									t.Errorf("an update of %v found %v", key, prior)
								}
								return row, nil
							})
							requireLockTestSuccess(t, err)
						default:
							requireLockTestSuccess(t, db.PutItemWith(m.td, row, PutOptions{}))
						}
						m.rows[rowText(row)] = row
					}
					m.check(t, db)
					sweep := NewReaper(db, tableList{m.td}, nil, ReaperConfig{})
					requireLockTestSuccess(t, sweep.Tick(ctx))
					for id, row := range m.rows {
						if row["exp"].N == "1000000000" {
							delete(m.rows, id)
						}
					}
					m.check(t, db)
				}
				everywhere := func(uint64) bool { return true }
				m.checkKeys(t, "the store", db, everywhere)
				if len(m.rows) < 30 {
					t.Fatalf("only %d rows", len(m.rows))
				}

				other := openChangeLogTestDBWithOptions(t, Options{ChangeLogMode: ChangeLogModeOff})
				_, _, err := other.CopyRange(ctx, db, MovedTable{TableDescriptor: m.td}, upperHalf)
				requireLockTestSuccess(t, err)
				_, err = db.DropRange(ctx, MovedTable{TableDescriptor: m.td}, upperHalf)
				requireLockTestSuccess(t, err)
				m.checkKeys(t, "the store with the rows that moved", other, upperHalf.Contains)
				m.checkKeys(t, "the store that they left", db, func(token uint64) bool { return !upperHalf.Contains(token) })
			})
		}
	}
}

// TestTableOfAnEarlierVersion checks the keys of a table that is not ordered: what an earlier
// version wrote is still found, in the same order, and deleted.
func TestTableOfAnEarlierVersion(t *testing.T) {
	db := openChangeLogTestDBWithOptions(t, Options{ChangeLogMode: ChangeLogModeOff})
	td := types.TableDescriptor{
		Name: "old", KeySchema: types.KeySchema{PK: "id", SK: "at"},
		GSIs: []types.GSIDescriptor{{Name: "by_kind", KeySchema: types.KeySchema{PK: "kind", SK: "n"}}},
		LSIs: []types.LSIDescriptor{{Name: "by_n", SK: "n"}},
	}
	var want []string
	for _, at := range []string{"9", "10", "7.0"} {
		row := types.Item{"id": streamS("a"), "at": streamN(at), "kind": streamS("k"), "n": streamN(at + "5")}
		requireLockTestSuccess(t, db.PutItemWith(td, row, PutOptions{}))
		want = append(want, string(storage.KeyPrimary("old", []byte("a"), []byte(at))),
			string(storage.KeyLSI("old", "by_n", []byte("a"), []byte(at+"5"), []byte(at))),
			string(storage.KeyGSI("old", "by_kind", []byte("k"), []byte(at+"5"), []byte("a"), []byte(at))))
	}
	it, err := db.Iter(storage.PrefixTables())
	requireLockTestSuccess(t, err)
	var got []string
	for ok := it.First(); ok; ok = it.Next() {
		got = append(got, string(it.Key()))
	}
	requireLockTestSuccess(t, it.Close())
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("the keys are %q, want %q", got, want)
	}

	order := func(items []types.Item, err error) string {
		t.Helper()
		requireLockTestSuccess(t, err)
		var out []string
		for _, item := range items {
			out = append(out, item["at"].N)
		}
		return strings.Join(out, " ")
	}
	null := types.AttributeValue{}
	for what, got := range map[string]string{
		"10 7.0 9": order(db.QueryByPK("old", td.KeySchema, streamS("a"), 0)),
		"7.0 9":    order(db.QueryByPKRange("old", td.KeySchema, streamS("a"), streamN("5"), null, 0)),
		"10 7.0":   order(db.QueryByGSI(td, "by_kind", streamS("k"), QueryOptions{SKHigh: streamN("8")})),
		"7.0 9 ":   order(db.QueryByLSI(td, "by_n", streamS("a"), QueryOptions{SKLow: streamN("7")})) + " ",
	} {
		if got != what {
			t.Errorf("a query of a table with the keys as text returned %q, want %q", got, what)
		}
	}
	for _, at := range []string{"9", "10", "7.0"} {
		requireLockTestSuccess(t, db.DeleteItemWith(td, types.Item{"id": streamS("a"), "at": streamN(at)}, DeleteOptions{}))
	}
	if left := tableKeys(t, db); len(left) > 0 {
		t.Errorf("%q are left", left)
	}
}

// TestTextQueryOfNumbers pages through the rows of a text query with numbers as sort keys.
func TestTextQueryOfNumbers(t *testing.T) {
	for _, ordered := range []bool{false, true} {
		db, td := textDB(t)
		td.KeySchema.Ordered = ordered
		rng := rand.New(rand.NewPCG(1, 2))
		numbers := []string{"-100", "-20.5", "-3", "0", "1.5", "2", "10", "30", "100"}
		for _, at := range numbers {
			row := textEvent("a", "", "connection failed", 4_000_000_000)
			row["orderKey"] = streamN(at)
			requireLockTestSuccess(t, db.PutItemWith(td, row, PutOptions{}))
		}
		bounds := []string{"", "-200", "-20.50", "-3.1", "0e5", "2.0", "3", "1e1", "100", "1000"}
		pages := 0
		for range 400 {
			q := types.TextQuery{IndexName: "message", PKValue: streamS("a"), Descending: rng.IntN(2) == 0, Limit: 1 + rng.IntN(4)}
			q.Search = []string{"failed", ""}[rng.IntN(2)] // with the index and without it
			var r KeyRange
			if low := bounds[rng.IntN(len(bounds))]; low != "" {
				q.SKLow, r.Low = streamN(low), streamN(low)
			}
			if high := bounds[rng.IntN(len(bounds))]; high != "" {
				q.SKHigh, r.High = streamN(high), streamN(high)
			}
			less := storage.CompareOrdered
			has := r.Has
			if !ordered { // the texts of the numbers count
				text := func(v types.AttributeValue) types.AttributeValue {
					if v.T == types.AttrN {
						return streamS(v.N)
					}
					return v
				}
				less = func(a, b types.AttributeValue) (int, error) { return storage.CompareOrdered(text(a), text(b)) }
				has = func(v types.AttributeValue) bool { return KeyRange{Low: text(r.Low), High: text(r.High)}.Has(text(v)) }
			}
			if r.Low.T != types.AttrNull && r.High.T != types.AttrNull {
				if order, err := less(r.Low, r.High); err != nil || order >= 0 {
					if _, err := db.TextQuery(context.Background(), td, q); !errors.Is(err, ErrTextQueryInvalid) {
						t.Fatalf("the range %v: %v", r, err)
					}
					continue
				}
			}
			var want, got []string
			for _, at := range numbers {
				if has(streamN(at)) {
					want = append(want, at)
				}
			}
			slices.SortFunc(want, func(a, b string) int { order, _ := less(streamN(a), streamN(b)); return order })
			if q.Descending {
				slices.Reverse(want)
			}
			for first := true; first || q.Cursor != ""; first = false {
				page, err := db.TextQuery(context.Background(), td, q)
				if err != nil {
					t.Fatalf("ordered %v, %v: %v", ordered, r, err)
				}
				for _, item := range page.Items {
					got = append(got, item["orderKey"].N)
				}
				q.Cursor = page.NextCursor
				pages++
			}
			if !slices.Equal(got, want) {
				t.Fatalf("ordered %v, %v, descending %v: %v, want %v", ordered, r, q.Descending, got, want)
			}
		}
		if pages < 300 {
			t.Errorf("only %d pages", pages)
		}
	}
}

// A sort key that is no number is refused where numbers sort by value.
func TestSortKeyIsNoNumber(t *testing.T) {
	db := openChangeLogTestDBWithOptions(t, Options{ChangeLogMode: ChangeLogModeOff})
	td := orderedTable("")
	bad := types.Item{"id": streamS("a"), "at": streamN("ten")}
	badIndex := types.Item{"id": streamS("a"), "at": streamN("1"), "kind": streamS("k"), "n": streamN("ten")}
	noKeyType := types.Item{"id": streamS("a"), "at": {T: types.AttrBOOL}}
	rng := KeyRange{Low: streamN("ten")}
	null := types.AttributeValue{}
	for name, do := range map[string]func() error{
		"put":               func() error { return db.PutItemWith(td, bad, PutOptions{}) },
		"put, for an index": func() error { return db.PutItemWith(td, badIndex, PutOptions{}) },
		"batch":             func() error { return db.BatchWriteItem(td, []BatchOp{{Op: BatchOpPut, Item: bad}}) },
		"batch, delete":     func() error { return db.BatchWriteItem(td, []BatchOp{{Op: BatchOpDelete, Key: bad}}) },
		"delete":            func() error { return db.DeleteItemWith(td, bad, DeleteOptions{}) },
		"get":               func() error { _, err := db.GetItem(td.Name, td.KeySchema, bad); return err },
		"partition":         func() error { return db.VisitPartition(td.Name, td.KeySchema, streamS("a"), rng, nil) },
		"index":             func() error { return db.VisitGSI(td, "by_kind", streamS("k"), rng, nil) },
		"local index": func() error {
			_, err := db.QueryByLSI(td, "by_n", streamS("a"), QueryOptions{SKLow: rng.Low})
			return err
		},
		"range of partition": func() error {
			_, err := db.QueryByPKRange(td.Name, td.KeySchema, streamS("a"), null, rng.Low, 0)
			return err
		},
	} {
		if err := do(); !errors.Is(err, storage.ErrNotNumber) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := db.PutItemWith(td, noKeyType, PutOptions{}); !errors.Is(err, types.ErrInvalidKeyType) {
		t.Errorf("a boolean as a sort key: %v", err)
	}
	if left := tableKeys(t, db); len(left) > 0 {
		t.Errorf("%q were written", left)
	}
}

func BenchmarkSortKeyQuery(b *testing.B) {
	for _, ordered := range []bool{false, true} {
		b.Run(fmt.Sprintf("ordered %v", ordered), func(b *testing.B) {
			db, err := Open(Options{Path: b.TempDir(), ChangeLogMode: ChangeLogModeOff})
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			td := types.TableDescriptor{Name: "t", KeySchema: types.KeySchema{PK: "id", SK: "at", Ordered: ordered}}
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
			for i := range int64(5000) {
				if err := db.PutItemWith(td, types.Item{"id": streamS("a"), "at": streamN(fmt.Sprint(start + i)), "v": streamS("value")}, PutOptions{}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				items, err := db.QueryByPKRange("t", td.KeySchema, streamS("a"), streamN(fmt.Sprint(start+2000)), streamN(fmt.Sprint(start+2020)), 0)
				if err != nil || len(items) != 20 {
					b.Fatal(len(items), err)
				}
			}
		})
	}
}
