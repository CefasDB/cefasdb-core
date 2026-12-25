package derived

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"testing"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

func num(s string) types.AttributeValue { return types.AttributeValue{T: types.AttrN, N: s} }
func str(s string) types.AttributeValue { return types.AttributeValue{T: types.AttrS, S: s} }

func eager(name string, pk, sk string, change func(*types.MaterializedViewDescriptor)) *Table {
	mv := types.MaterializedViewDescriptor{
		Name:          name,
		BaseTable:     "base",
		KeySchema:     types.KeySchema{PK: pk, SK: sk},
		RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeEager},
		Derivation:    types.Derivation{Created: 1, Generation: 2, Built: 2},
	}
	if change != nil {
		change(&mv)
	}
	return View(mv, types.KeySchema{PK: "id", SK: "at"})
}

func testTables() []*Table {
	return []*Table{
		eager("other order", "at", "id", nil),
		eager("by owner", "owner", "", nil),
		eager("by owner and n", "owner", "n", func(mv *types.MaterializedViewDescriptor) { mv.ProjectedAttributes = []string{"v"} }),
		eager("totals", "owner", "", func(mv *types.MaterializedViewDescriptor) {
			mv.Aggregations = []types.MaterializedViewAggregation{
				{Function: types.MVAggregationCount, TargetAttribute: "items"},
				{Function: types.MVAggregationSum, SourceAttribute: "n", TargetAttribute: "total"},
			}
		}),
		Index(types.GlobalIndexDescriptor{
			Name: "index", BaseTable: "base", IndexedColumn: "owner", ProjectedColumns: []string{"v"},
			Derivation: types.Derivation{Created: 1, Generation: 2, Built: 2},
		}, types.KeySchema{PK: "id", SK: "at"}),
	}
}

func randomItem(rng *rand.Rand) types.Item {
	// Some of the keys would be the same one if their parts were just put together.
	// Others are equal numbers, but not the same key of the base table.
	item := types.Item{"id": str([]string{"a", "a1", "a\x00", "a\x00b", "b", ""}[rng.IntN(6)]), "at": num([]string{"-1", "0", "2", "2.0", "12", "1.2e1"}[rng.IntN(6)])}
	if rng.IntN(4) == 0 {
		item["id"] = num([]string{"1", "1.0", "10e-1"}[rng.IntN(3)])
	}
	if rng.IntN(4) > 0 {
		item["owner"] = str([]string{"x", "x\x00", "y"}[rng.IntN(3)])
	}
	if rng.IntN(4) > 0 {
		item["n"] = num(strconv.Itoa(rng.IntN(7)-3) + "." + strconv.Itoa(rng.IntN(3)))
	}
	if rng.IntN(2) > 0 {
		item["v"] = str(strconv.Itoa(rng.IntN(1000)))
	}
	return item
}

func shown(item types.Item) string {
	s := ""
	for _, name := range slices.Sorted(maps.Keys(item)) {
		v := item[name]
		if v.T == types.AttrN {
			v = storage.AddNumbers(v, types.AttributeValue{}, types.AttributeValue{})
		}
		s += fmt.Sprintf("%s=%s%s;", name, v.S, v.N)
	}
	return s
}

// shard has what the base rows of one store give to a table. It takes the ops like a store.
type shard struct {
	rows    map[string]storage.Derived
	addends map[string]types.Item
	clock   *int64
}

func newShard(clock *int64) *shard {
	return &shard{map[string]storage.Derived{}, map[string]types.Item{}, clock}
}

func (s *shard) apply(t *testing.T, ops []Op) {
	t.Helper()
	for _, op := range ops {
		*s.clock++
		value := op.Value()
		value.Time = *s.clock
		if len(op.Sums) == 0 {
			if op.Row == nil {
				delete(s.rows, string(op.Key))
			} else {
				s.rows[string(op.Key)] = value
			}
			continue
		}
		addend := string(op.Key) + "/" + string(op.Base)
		var total types.Item
		if row, ok := s.rows[string(op.Key)]; ok {
			total = decoded(t, row.Row)
		}
		next := types.Item{}
		if op.Row != nil {
			next = decoded(t, op.Row)
			if total == nil {
				total = types.Item{"owner": next["owner"]}
			}
		}
		for _, name := range op.Sums {
			total[name] = storage.AddNumbers(total[name], next[name], s.addends[addend][name])
		}
		s.addends[addend] = next
		raw, err := storage.EncodeItem(total)
		if err != nil {
			t.Fatal(err)
		}
		value.Base, value.Row = nil, raw
		s.rows[string(op.Key)] = value
	}
}

func decoded(t *testing.T, row []byte) types.Item {
	t.Helper()
	item, err := storage.DecodeItem(row)
	if err != nil {
		t.Fatal(err)
	}
	return item
}

// answer merges the rows of some shards like a reader.
func answer(t *testing.T, table *Table, shards []*shard) (rows []string) {
	t.Helper()
	type row struct {
		key   string
		value storage.Derived
	}
	var all []row
	for _, s := range shards {
		// Each shard merges its own rows first.
		merge := Merger{Table: table, Visit: func(key []byte, value storage.Derived) (bool, error) {
			all = append(all, row{string(key), value.Clone()})
			return true, nil
		}}
		for _, key := range slices.Sorted(maps.Keys(s.rows)) {
			if _, err := merge.Add(table.Group([]byte(key), s.rows[key]), s.rows[key]); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := merge.End(); err != nil {
			t.Fatal(err)
		}
	}
	slices.SortStableFunc(all, func(a, b row) int { return bytes.Compare([]byte(a.key), []byte(b.key)) })
	last := ""
	merge := Merger{Table: table, Visit: func(key []byte, value storage.Derived) (bool, error) {
		if len(rows) > 0 && last >= string(key) {
			t.Fatalf("%s: the key %q comes after %q", table, key, last)
		}
		last = string(key)
		item := decoded(t, value.Row)
		if len(table.Sums) == 0 || shown(types.Item{"items": item["items"]}) != "items=0;" { // no base row gives it
			rows = append(rows, shown(item))
		}
		return true, nil
	}}
	for _, r := range all {
		if _, err := merge.Add([]byte(r.key), r.value); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := merge.End(); err != nil {
		t.Fatal(err)
	}
	return rows
}

// TestChanges makes random changes of base rows on several shards. What they gave must be
// the same as if the table had been made at once from the rows that there are now. If
// several give the same row, that of the last change counts.
func TestChanges(t *testing.T) {
	for _, table := range testTables() {
		t.Run(table.Name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(7, 8))
			const shards = 3
			base := map[string]types.Item{}
			var written []string // the keys of base, that of the last change last
			clock := int64(0)
			var stores []*shard
			for range shards {
				stores = append(stores, newShard(&clock))
			}
			for range 600 {
				item := randomItem(rng)
				id := item["id"].S + item["id"].N
				key := id + "|" + item["at"].N
				before, after := base[key], item
				if rng.IntN(3) == 0 {
					after = nil
				}
				if !reflect.DeepEqual(before, after) {
					written = slices.DeleteFunc(written, func(k string) bool { return k == key })
					delete(base, key)
					if after != nil {
						written, base[key] = append(written, key), after
					}
				}
				ops, err := table.Changes(before, after)
				if err != nil {
					t.Fatal(err)
				}
				of := stores[storage.TokenForPK([]byte(id))%shards]
				of.apply(t, ops)

				once := newShard(&clock)
				for _, key := range written {
					ops, err := table.Changes(nil, base[key])
					if err != nil {
						t.Fatal(err)
					}
					once.apply(t, ops)
				}
				if got, want := answer(t, table, stores), answer(t, table, []*shard{once}); !slices.Equal(got, want) {
					t.Fatalf("the rows are\n%q, want\n%q", got, want)
				}
			}
		})
	}
}

// TestUnchangedRows checks when a write of a row as it was may leave a table alone.
func TestUnchangedRows(t *testing.T) {
	item := types.Item{"id": str("a"), "at": num("1"), "owner": str("x")}
	for _, c := range []struct {
		name   string
		change func(*types.MaterializedViewDescriptor)
		ops    int
	}{
		{"built", nil, 0},
		{"not built yet, so the row may be missing", func(mv *types.MaterializedViewDescriptor) { mv.Derivation.Built = 0 }, 1},
		{"refreshed on demand, when the row may have expired", func(mv *types.MaterializedViewDescriptor) { mv.RefreshPolicy.Mode = types.RefreshModeOnDemand }, 1},
	} {
		ops, err := eager("by owner", "owner", "", c.change).Changes(item, item)
		if err != nil || len(ops) != c.ops {
			t.Errorf("%s: %d changes, %v, want %d", c.name, len(ops), err, c.ops)
		}
	}
}

func TestAccepts(t *testing.T) {
	tables := map[string]*Table{}
	for _, table := range testTables() {
		tables[table.Name] = table
	}
	for _, c := range []struct {
		table string
		item  types.Item
		want  error
	}{
		{"totals", types.Item{"owner": str("x"), "n": num("1")}, nil},
		{"totals", types.Item{"owner": str("x")}, nil},
		{"totals", types.Item{"owner": str("x"), "n": str("1")}, storage.ErrNotNumber},
		{"totals", types.Item{"owner": str("x"), "n": num("one")}, storage.ErrNotNumber},
		{"totals", types.Item{"n": str("a row without an owner gives nothing")}, nil},
		{"by owner and n", types.Item{"owner": str("x"), "n": num("one")}, storage.ErrNotNumber},
		{"by owner and n", types.Item{"owner": {T: types.AttrBOOL}, "n": num("1")}, types.ErrInvalidKeyType},
		{"index", types.Item{"owner": {T: types.AttrL}}, types.ErrInvalidKeyType},
		{"index", types.Item{}, nil},
	} {
		item := types.Item{"id": str("a"), "at": num("1")}
		maps.Copy(item, c.item)
		if err := tables[c.table].Accepts(item); !errors.Is(err, c.want) || c.want == nil && err != nil {
			t.Errorf("%s accepts %v: %v, want %v", c.table, item, err, c.want)
		}
		// Such a row can be older than the table. It must not stop the writes that replace it.
		if _, err := tables[c.table].Changes(item, types.Item{"id": str("a"), "at": num("1"), "owner": str("x"), "n": num("1")}); err != nil {
			t.Errorf("%s: a change of %v: %v", c.table, item, err)
		}
	}
}

// TestBounds compares the rows between the bounds of a range with those that have a sort key
// in it.
func TestBounds(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	null := types.AttributeValue{T: types.AttrNull}
	view, index := eager("by owner and n", "owner", "n", nil), testTables()[len(testTables())-1]
	if !index.Index {
		t.Fatalf("%s is no index", index)
	}
	type row struct {
		table *Table
		key   []byte
		item  types.Item
	}
	var rows []row
	for range 300 {
		item := randomItem(rng)
		for _, table := range []*Table{view, index} {
			ops, err := table.Changes(nil, item)
			if err != nil {
				t.Fatal(err)
			}
			for _, op := range ops {
				rows = append(rows, row{table, op.Key, item})
			}
		}
	}
	found := 0
	for range 4000 {
		table := []*Table{view, index}[rng.IntN(2)]
		pk := rows[rng.IntN(len(rows))].item["owner"]
		r := storage.KeyRange{ExcludeLow: rng.IntN(2) == 0, IncludeHigh: rng.IntN(2) == 0}
		for _, bound := range []*types.AttributeValue{&r.Low, &r.High} {
			switch of := rows[rng.IntN(len(rows))].item; {
			case rng.IntN(3) == 0:
				*bound = null
			case table.Index:
				*bound = of["id"]
			case rng.IntN(10) == 0:
				*bound = str("n") // no n is between a text and a number
			default:
				*bound = of["n"]
			}
		}
		lower, upper, err := table.Bounds(pk, r)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if row.table != table {
				continue
			}
			got := bytes.Compare(row.key, lower) >= 0 && bytes.Compare(row.key, upper) < 0 && table.Within(row.item, r)
			if want := row.item["owner"].S == pk.S && r.Has(row.item[table.Keys.SK]); got != want {
				t.Fatalf("%s: %s in %v of %v: %v, want %v", table, shown(row.item), r, pk, got, want)
			}
			if got {
				found++
			}
		}
	}
	if found < 1000 {
		t.Errorf("only %d rows were in a range", found)
	}
	low := func(v types.AttributeValue) storage.KeyRange { return storage.KeyRange{Low: v} }
	if _, _, err := eager("by owner", "owner", "", nil).Bounds(str("x"), low(num("1"))); err == nil {
		t.Error("a bound of a sort key that there is not was accepted")
	}
	if _, _, err := view.Bounds(null, storage.KeyRange{}); err == nil {
		t.Error("NULL was accepted as a partition key")
	}
	if _, _, err := view.Bounds(str("x"), low(num("one"))); !errors.Is(err, storage.ErrNotNumber) {
		t.Errorf("a bound that is no number: %v", err)
	}
}

// TestAfter checks that a read can go on after any row.
func TestAfter(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	for _, table := range testTables() {
		groups := map[string][]byte{} // stored keys by the key that a reader sees
		for range 500 {
			ops, err := table.Changes(nil, randomItem(rng))
			if err != nil {
				t.Fatal(err)
			}
			for _, op := range ops {
				groups[string(table.Group(op.Key, op.Value()))] = op.Key
			}
		}
		for group := range groups {
			after := table.After([]byte(group))
			for other, key := range groups {
				if got, want := bytes.Compare(key, after) >= 0, other > group; got != want {
					t.Errorf("%s: %q comes after %q: %v, want %v", table, other, group, got, want)
				}
			}
		}
	}
}
