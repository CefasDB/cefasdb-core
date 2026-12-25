package server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/core/index"
	_ "github.com/CefasDb/cefasdb/internal/plugin/builtin/registry"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/plugin"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

func someText(rng *rand.Rand) string {
	words := []string{"red", "reddish", "green", "greenish", "blue", "dark blue"}
	return words[rng.IntN(len(words))] + " " + words[rng.IntN(len(words))]
}

func textOf(rng *rand.Rand, _ int) types.AttributeValue {
	return types.AttributeValue{T: types.AttrS, S: someText(rng)}
}

func numberOf(n int) types.AttributeValue {
	return types.AttributeValue{T: types.AttrN, N: fmt.Sprint(n)}
}

// TestPluginIndexesFollowChanges changes some rows, and compares an index that got every
// change with a new one of the rows that are left.
func TestPluginIndexesFollowChanges(t *testing.T) {
	placeOf := func(rng *rand.Rand, _ int) types.AttributeValue {
		return types.AttributeValue{T: types.AttrM, M: types.Item{"lat": numberOf(rng.IntN(3)), "lon": numberOf(rng.IntN(3))}}
	}
	tests := map[string]struct {
		config string // but for the field
		bind   string
		value  func(rng *rand.Rand, id int) types.AttributeValue
		more   bool // it still finds what is no longer there
	}{
		"bloom":  {config: `"m":4096,"k":3`, bind: ":value", value: textOf, more: true},
		"cbloom": {config: `"m":4096,"k":3`, bind: ":value", value: textOf},
		"cuckoo": {config: `"buckets":256`, bind: ":value", value: func(rng *rand.Rand, id int) types.AttributeValue {
			return types.AttributeValue{T: types.AttrS, S: fmt.Sprint(id, someText(rng))}
		}},
		"geohash": {config: `"precision":3`, bind: ":center", value: placeOf},
		// Each index has hashes of its own, so this one must find only sets that are equal.
		"minhash": {config: `"k":64,"r":64`, bind: ":values", value: func(rng *rand.Rand, _ int) types.AttributeValue {
			return types.AttributeValue{T: types.AttrSS, SS: strings.Fields(someText(rng))}
		}},
		"radix":   {config: `"x":0`, bind: ":prefix", value: textOf},
		"roaring": {config: `"x":0`, bind: ":id", value: func(rng *rand.Rand, id int) types.AttributeValue { return numberOf(id*10 + rng.IntN(10)) }}, // it is a set, so no two rows have the same number
		"simhash": {config: `"max_radius":4`, bind: ":value", value: textOf},
		"trigram": {config: `"min_overlap":0.4`, bind: ":value", value: textOf},
		"vectorlsh": {config: `"dim":2,"sketches":2,"bits_per_sketch":2`, bind: ":vector", value: func(rng *rand.Rand, _ int) types.AttributeValue {
			return types.AttributeValue{T: types.AttrVec, Vec: []float64{float64(rng.IntN(5) - 2), float64(rng.IntN(5) - 2)}}
		}},
	}
	for _, p := range plugin.Default.LookupByKind(plugin.KindIndex) {
		if _, ok := tests[p.Manifest().Name]; !ok {
			t.Errorf("no test of the plugin %s", p.Manifest().Name)
		}
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw, ok := plugin.Default.Lookup(name)
			if !ok {
				t.Fatal("there is no such plugin")
			}
			rng := rand.New(rand.NewPCG(1, 2))
			table := types.TableDescriptor{Name: "t", KeySchema: types.KeySchema{PK: "id", SK: "n"}}
			desc := index.Descriptor{Table: "t", Name: "i", PluginName: name, KeySchema: table.KeySchema, PluginConfig: []byte(`{"field":"v",` + test.config + `}`)}
			of := &pluginIndexOf{server: &GRPCServer{}, stored: desc, build: desc, table: table, plugin: raw.(plugin.IndexPlugin)}
			open := func() *pluginIndex {
				x, err := of.open()
				if err != nil {
					t.Fatal(err)
				}
				return x.(*pluginIndex)
			}
			rows := map[int]types.Item{}
			row := func(id int) types.Item {
				item := types.Item{"id": numberOf(id / 3), "n": numberOf(id % 3), "v": test.value(rng, id), "other": numberOf(rng.IntN(100))}
				switch rng.IntN(12) {
				case 0:
					delete(item, "v")
				case 1: // nothing that a plugin takes
					item["v"] = types.AttributeValue{T: types.AttrBOOL, BOOL: true}
				}
				return item
			}
			for id := range 60 {
				rows[id] = row(id)
			}
			x := open()
			defer x.Close()
			if err := x.Reset(maps.Values(rows)); err != nil {
				t.Fatal(err)
			}
			finds := func(x *pluginIndex, bind types.AttributeValue) (found []string) {
				all, err := x.find(t.Context(), pluginQuery{binds: map[string]types.AttributeValue{test.bind: bind}}, func(types.Item) bool { return true })
				if err != nil {
					t.Fatal(err)
				}
				for _, c := range all {
					found = append(found, fmt.Sprint(c.Score, " ", c.Key))
				}
				slices.Sort(found)
				return found
			}
			answers := 0
			for round := range 40 {
				for range rng.IntN(20) {
					id := rng.IntN(60)
					before := rows[id]
					if delete(rows, id); rng.IntN(3) > 0 {
						rows[id] = row(id)
					}
					if before != nil || rows[id] != nil {
						x.Change(before, rows[id])
					}
				}
				again := open()
				if err := again.Reset(maps.Values(rows)); err != nil {
					t.Fatal(err)
				}
				for range 20 {
					bind := test.value(rng, rng.IntN(60))
					got, want := finds(x, bind), finds(again, bind)
					answers += len(want)
					if test.more && len(got) >= len(want) {
						continue
					}
					if !slices.Equal(got, want) {
						t.Fatalf("round %d: the index finds %v for %v, and a new one %v", round, got, bind, want)
					}
				}
				again.Close()
				if left := finds(again, test.value(rng, 1)); len(left) > 0 {
					t.Fatalf("an index that is closed finds %v", left)
				}
			}
			if answers < 20 {
				t.Errorf("only %d rows were found", answers)
			}
		})
	}
}

// TestClosedPluginIndexLeavesNothing looks at what a plugin keeps.
func TestClosedPluginIndexLeavesNothing(t *testing.T) {
	for _, drops := range []bool{true, false} {
		p := &namesPlugin{names: map[string]int{}}
		of := &pluginIndexOf{server: &GRPCServer{}, build: index.Descriptor{Table: "t", Name: "i"}, plugin: p}
		if drops {
			of.plugin = droppingPlugin{p}
		}
		var all []pebble.RowIndex
		for n := range 3 {
			x, err := of.open()
			if err != nil {
				t.Fatal(err)
			}
			if err := x.Reset(func(yield func(types.Item) bool) { _ = yield(types.Item{}) }); err != nil {
				t.Fatal(err)
			}
			if all = append(all, x); len(p.names) != n+1 {
				t.Fatalf("%d indexes share the names %v", n+1, p.names)
			}
		}
		for _, x := range all {
			x.Close()
			// The plugin would make a new index, which nobody ends.
			if found, err := x.(*pluginIndex).find(t.Context(), pluginQuery{}, nil); len(found) > 0 || err != nil {
				t.Errorf("a closed index finds %v (%v)", found, err)
			}
		}
		for name, rows := range p.names {
			if drops || rows > 0 {
				t.Errorf("the plugin still has %s with %d rows", name, rows)
			}
		}
	}
}

// namesPlugin counts the rows of each index.
type namesPlugin struct {
	plugin.IndexPlugin
	names map[string]int
}

func (p *namesPlugin) Build(desc index.Descriptor, items func(func(types.Item) bool)) error {
	p.names[desc.Name] = 0
	items(func(types.Item) bool { p.names[desc.Name]++; return true })
	return nil
}

type droppingPlugin struct{ *namesPlugin }

func (p droppingPlugin) Drop(desc index.Descriptor) { delete(p.names, desc.Name) }

// TestPluginIndexWithBadConfig has a plugin that takes nothing, not even an index without
// rows.
func TestPluginIndexWithBadConfig(t *testing.T) {
	of := &pluginIndexOf{server: &GRPCServer{}, build: index.Descriptor{Table: "t", Name: "i"}, plugin: failingIndexPlugin{}}
	x, err := of.open()
	if err != nil {
		t.Fatal(err)
	}
	if err := x.Reset(noRows); err == nil {
		t.Error("the index has no error")
	}
}

// TestPluginIndexesComeAndGo: a store that opens fills its indexes before anybody asks, and
// DROP TABLE ends them.
func TestPluginIndexesComeAndGo(t *testing.T) {
	path, ctx := t.TempDir(), context.Background()
	open := func() (*pebble.DB, *GRPCServer) {
		db, err := pebble.Open(pebble.Options{Path: path})
		if err != nil {
			t.Fatal(err)
		}
		cat, err := catalog.New(db)
		if err != nil {
			t.Fatal(err)
		}
		return db, NewGRPCServer(db, cat, nil)
	}
	db, srv := open()
	createMaintenanceTable(t, ctx, srv, "Words", false)
	for _, word := range []string{"a", "b", "c"} {
		v := &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_S{S: word}}
		if _, err := srv.PutItem(ctx, &cefaspb.PutItemRequest{Table: "Words", Item: map[string]*cefaspb.AttributeValue{"id": v, "v": v}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srv.CreateIndex(ctx, &cefaspb.CreateIndexRequest{Descriptor_: &cefaspb.PluginIndexDescriptor{
		Table: "Words", Name: "by_v", PluginName: "radix", PluginConfig: []byte(`{"field":"v"}`),
	}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, srv = open()
	defer db.Close()
	desc, ok, err := db.GetPluginIndexDescriptor("Words", "by_v")
	if err != nil || !ok {
		t.Fatalf("the descriptor is there: %v (%v)", ok, err)
	}
	raw, _ := plugin.Default.Lookup("radix")
	rows := func() int {
		desc.Name = fmt.Sprintf("by_v@%d", pluginIndexes.Load()) // see open
		n, err := raw.(plugin.IndexPlugin).Estimate(desc, plugin.IndexQuery{Binds: map[string]types.AttributeValue{":prefix": {T: types.AttrS}}})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	soon := func(want int, when string) { // sooner than an index finds out itself that nobody wants it
		t.Helper()
		for start := time.Now(); rows() != want; time.Sleep(10 * time.Millisecond) {
			if time.Since(start) > 5*time.Second {
				t.Fatalf("%s the plugin has %d rows, want %d", when, rows(), want)
			}
		}
	}
	soon(3, "before anybody asks,")
	if _, err := srv.DropTable(ctx, &cefaspb.DropTableRequest{Name: "Words"}); err != nil {
		t.Fatal(err)
	}
	soon(0, "after DROP TABLE")
}

// TestPluginIndexIsWanted asks an index whether it is in the catalog.
func TestPluginIndexIsWanted(t *testing.T) {
	db, err := pebble.Open(pebble.Options{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cat, err := catalog.New(db)
	if err != nil {
		t.Fatal(err)
	}
	of := &pluginIndexOf{server: NewGRPCServer(db, cat, nil), stored: index.Descriptor{Table: "t", Name: "i", PluginName: "radix"}}
	x := &pluginIndex{pluginIndexOf: of}
	wanted := func(want bool, when string) {
		t.Helper()
		if x.Wanted() != want {
			t.Errorf("%s: the index is wanted: %v", when, !want)
		}
	}
	wanted(false, "before")
	of.isNew.Store(true)
	wanted(true, "during CreateIndex")
	if err := db.PutPluginIndexDescriptor(of.stored); err != nil {
		t.Fatal(err)
	}
	of.isNew.Store(false)
	wanted(true, "after CreateIndex")
	if err := db.DeletePluginIndexDescriptorsForTable("t"); err != nil {
		t.Fatal(err)
	}
	wanted(false, "after DROP TABLE")
}

// TestEnoughCandidates asks for rows of which only some count.
func TestEnoughCandidates(t *testing.T) {
	for _, total := range []int{0, 1, 10, 100, 1000} {
		for _, first := range []int{0, 1, 7, 100} {
			for _, limit := range []int{0, 1, 5, 100} {
				for _, every := range []int{1, 3, 50} {
					if limit > 0 && first == 0 || limit == 0 && first > 0 {
						continue // nobody asks so
					}
					var want []string
					for i := range total {
						if i%every == 0 && (limit == 0 || len(want) < limit) {
							want = append(want, fmt.Sprint(i))
						}
					}
					asks, most := 0, 0
					q := pluginQuery{limit: limit, first: first, keep: func(row types.Item) bool { return row["i"].T != types.AttrBOOL }}
					found, err := q.enough(func(row types.Item) bool { return row["i"].T != types.AttrNull }, func(n int, visit func(plugin.Candidate) bool) error {
						asks++
						most = max(most, n)
						for i := range total {
							v := numberOf(i)
							if i%every != 0 { // half of them are for each of the two that say no
								v = types.AttributeValue{T: []types.AttrType{types.AttrNull, types.AttrBOOL}[i%2]}
							}
							if n > 0 && i == n || !visit(plugin.Candidate{Key: types.Item{"i": v}}) {
								break
							}
						}
						return nil
					})
					var got []string
					for _, c := range found {
						got = append(got, c.Key["i"].N)
					}
					if err != nil || !slices.Equal(got, want) {
						t.Errorf("%d rows, every %d. counts, limit %d, %d at first: %v (%v), want %v", total, every, limit, first, got, err, want)
					}
					if most > max(first, 4*total) || asks > 7 {
						t.Errorf("%d rows, every %d. counts, limit %d, %d at first: %d questions for up to %d rows", total, every, limit, first, asks, most)
					}
				}
			}
		}
	}
	failed := errors.New("failed")
	if _, err := (pluginQuery{limit: 1, first: 1}).enough(nil, func(int, func(plugin.Candidate) bool) error { return failed }); !errors.Is(err, failed) {
		t.Errorf("the error is %v", err)
	}
}
