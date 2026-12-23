package server_test

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// testSeed and testRounds let a longer run try other random tests: CEFAS_TEST_SEED, and
// CEFAS_TEST_ROUNDS for how many times as many rounds.
func testSeed() uint64 { return testSetting("CEFAS_TEST_SEED") }

func testRounds(rounds int) int { return rounds * int(testSetting("CEFAS_TEST_ROUNDS")) }

func testSetting(name string) uint64 {
	if value, err := strconv.ParseUint(os.Getenv(name), 10, 32); err == nil {
		return value
	}
	return 1
}

// TestDerivedTables makes random writes through every API, and compares every view, global
// index and plugin index with what the rows of the tables give, while everything around
// them changes.
func TestDerivedTables(t *testing.T) {
	seed := testSeed()
	for _, topology := range []struct {
		name                             string
		nodes, shards, replicationFactor int
	}{
		{"one store", 0, 0, 0},
		{"one node with four shards", 1, 4, 0},
		{"three nodes, each with every shard", 3, 4, 3},
		{"four nodes with a few shards each", 4, 5, 2},
	} {
		for _, variant := range []struct {
			name         string
			expires, old bool
		}{
			{"", false, false},
			{", items expire, one table in memory", true, false},
			{", tables of an earlier version", false, true},
		} {
			expires := variant.expires
			t.Run(topology.name+variant.name, func(t *testing.T) {
				t.Parallel()
				var memtable []uint64
				if topology.nodes <= 1 {
					memtable = []uint64{smallMemtable}
				}
				c := newTestCluster(t, topology.nodes, topology.shards, topology.replicationFactor, expires, memtable...)
				class := ""
				if expires {
					class = types.StorageClassMemory
				}
				m := newDerivedModel(t, seed, expires, class, c.nodes...)
				if variant.old {
					m.olden(t, c)
				}
				for range 60 { // rows that are older than the views and the indexes
					m.write(t)
				}
				m.createDerived(t)
				for round := range testRounds(8) {
					switch what := round % 8; {
					case what == 0:
						m.again(t)
					case what == 1:
						m.pause(t)
					case what == 2 && topology.nodes == 3: // the others go on
						node := c.nodes[m.rng.IntN(3)]
						m.note("%s stops for a while", node.id)
						c.stop(node)
						m.nodes = slices.DeleteFunc(slices.Clone(c.nodes), func(n *multiRaftServerNode) bool { return n == node })
						m.during(t, func() { time.Sleep(300 * time.Millisecond) })
						c.start(t, node)
						m.nodes = c.nodes
						m.note("%s is back", node.id)
					case what == 2:
						node := c.nodes[m.rng.IntN(len(c.nodes))]
						m.note("%s restarts", node.id)
						c.stop(node)
						c.start(t, node)
					case topology.nodes == 0:
						m.during(t, func() {})
					case what%2 == 1:
						shard := uint32(0)
						if topology.replicationFactor > 0 { // else shard 0 has rows too
							shard = 1
						}
						shard += uint32(m.rng.IntN(topology.shards - int(shard)))
						operation := "split"
						if len(c.nodes[0].manager.Placement().Shards[shard].Ranges) > 1 {
							operation = "range_move" // the only one for such a shard
						}
						// The rows that move to another shard are up to date.
						asked := m.views[slices.IndexFunc(m.views, func(v *modelView) bool { return v.asked })]
						asked.unknown = true
						m.note("%s of shard %d begins", operation, shard)
						m.during(t, func() { c.change(t, operation, shard) })
						m.note("%s of shard %d is over", operation, shard)
						m.refresh(t, asked)
					default:
						random := m.rng.IntN(1000)
						m.note("a lead moves")
						m.during(t, func() { c.moveLead(t, random) })
						m.note("the lead moved")
					}
					m.check(t, 0.1)
					m.checkStores(t, c)
					m.refresh(t, m.views[5])
				}
				m.check(t, 1)
				m.report(t)
			})
		}
	}
}

// TestDerivedTablesUnderLoad has clients that write rows of their own at the same time, which
// share the rows of views and the values of indexes. Meanwhile those are rebuilt, paused,
// created and dropped, shards split and leads move. Some rows never change: every strong
// read must find what they give.
func TestDerivedTablesUnderLoad(t *testing.T) {
	seed := testSeed()
	for _, topology := range []struct {
		name                             string
		nodes, shards, replicationFactor int
	}{
		{"one store", 0, 0, 0},
		{"one node with four shards", 1, 4, 0},
		{"three nodes", 3, 4, 3},
	} {
		t.Run(topology.name, func(t *testing.T) {
			t.Parallel()
			c := newTestCluster(t, topology.nodes, topology.shards, topology.replicationFactor, false)
			m := newDerivedModel(t, seed, false, "", c.nodes...)
			fixed := m.client("fixed", seed)
			for _, table := range fixed.tables {
				values := maps.Clone(table.values)
				for _, name := range []string{"owner", "kind", "email"} {
					values[name] = func(*rand.Rand) types.AttributeValue { return str("fixed") }
				}
				values["n"] = func(*rand.Rand) types.AttributeValue { return num("777") }
				values["emb"] = func(*rand.Rand) types.AttributeValue { return fixedVector }
				table.values = values
				for range 50 {
					fixed.do(t, "PutItem", table, fixed.randomOps("PutItem", table))
				}
			}
			m.createDerived(t)
			for _, node := range c.nodes {
				fixed.checkFixedVectors(t, node, "TopK") // no read of an index waits for a node that is behind
			}

			var wg sync.WaitGroup
			var stopped atomic.Bool
			running := func() bool { return !stopped.Load() && !t.Failed() }
			stop := func() {
				stopped.Store(true)
				wg.Wait()
			}
			t.Cleanup(stop) // before that of the cluster
			var clients []*derivedModel
			for i := range 6 {
				client := m.client(fmt.Sprintf("c%d", i), seed+uint64(i))
				clients = append(clients, client)
				wg.Go(func() {
					for running() {
						client.write(t)
					}
				})
			}
			readers := []*derivedModel{fixed, m.client("fixed", seed+1)}
			for i := range fixed.tables {
				readers[1].tables[i].rows = fixed.tables[i].rows
			}
			for _, reader := range readers {
				wg.Go(func() {
					for running() {
						reader.checkFixed(t)
					}
				})
			}
			extra := m.client("extra", seed+2) // of views and indexes that nobody reads
			extra.views = []*modelView{{name: "extra_totals", base: extra.tables[1], keys: types.KeySchema{PK: "owner"}, count: "items", sums: map[string]string{"total": "n"}}}
			extra.indexes = []*modelIndex{{name: "extra_email", base: extra.tables[0], column: "email"}}
			extra.plugins = nil
			extra.createDerived(t)
			for round := range testRounds(4) {
				for _, v := range m.views {
					m.refresh(t, v)
				}
				for _, x := range m.indexes {
					m.rebuildIndex(t, x)
				}
				extra.dropView(t, extra.views[0])
				extra.dropIndex(t, extra.indexes[0])
				extra.createDerived(t)
				places := *m.plugins[1] // nothing drops such an index but DROP TABLE
				places.name = fmt.Sprintf("extra_loc_%d", round)
				m.createPlugin(t, &places)
				m.plugins = append(m.plugins, &places)
				if topology.nodes == 0 {
					continue
				}
				first := min(1, topology.replicationFactor)
				shard := first + m.rng.IntN(len(c.nodes[0].manager.Placement().Shards)-first)
				operation := []string{"split", "range_move"}[round%2]
				if len(c.nodes[0].manager.Placement().Shards[shard].Ranges) > 1 {
					operation = "range_move"
				}
				c.change(t, operation, uint32(shard))
				c.moveLead(t, m.rng.IntN(1000))
			}
			stop()
			if t.Failed() {
				return
			}
			writes := 0
			for _, client := range append(clients, fixed) {
				for api := range modelWrites {
					writes += client.used[api]
				}
				m.add(client)
			}
			t.Logf("%d writes, %d and %d strong reads", writes, readers[0].compare, readers[1].compare)
			m.views, m.indexes = append(m.views, extra.views...), append(m.indexes, extra.indexes...)
			m.views[len(m.views)-1].base, m.indexes[len(m.indexes)-1].base = m.tables[1], m.tables[0]
			m.refresh(t, m.views[5])
			m.check(t, 1)
			m.checkStores(t, c)
		})
	}
}

// checkFixed makes a strong read of each table, view and index for what the rows of the model
// give, if they are the only ones with these values.
func (m *derivedModel) checkFixed(t *testing.T) {
	t.Helper()
	node := m.nodes[m.rng.IntN(len(m.nodes))]
	for _, table := range m.tables {
		row := table.rows[one(m.rng, table.rows)]
		m.checkQuery(t, node, table.view(), table.view().expected(), "strong Query", row[table.keys.PK])
		for _, x := range table.sorted {
			if pk, ok := row[x.keys.PK]; ok {
				m.checkSortedQuery(t, node, table, x, "strong Query", pk)
			}
		}
	}
	for _, v := range m.views {
		if v.keys.PK != "id" && !v.asked {
			m.checkQuery(t, node, v, v.expected(), "strong Query", str("fixed"))
		}
	}
	for _, x := range m.indexes {
		value := str("fixed")
		if x.column == "n" {
			value = num("777")
		}
		m.checkEntries(t, node, x, x.base.all(), "strong Query", value)
	}
	m.checkFixedVectors(t, node, "strong "+one(m.rng, modelSearches))
}

// during makes random writes and some rebuilds while change runs.
func (m *derivedModel) during(t *testing.T, change func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		change()
	}()
	for n := 0; !t.Failed(); n++ {
		select {
		case <-done:
			if n >= 60 {
				return
			}
		default:
		}
		m.write(t)
		if n%20 == 10 {
			m.check(t, 0.02)
		}
		if n%30 == 15 {
			if v := m.views[m.rng.IntN(len(m.views))]; !v.asked {
				m.refresh(t, v)
			}
			m.rebuildIndex(t, m.indexes[m.rng.IntN(len(m.indexes))])
		}
	}
	t.FailNow()
}

// report fails if the test left something out.
func (m *derivedModel) report(t *testing.T) {
	t.Helper()
	for _, apis := range []map[string]int{count(modelWrites), count(modelKeyReads), count(modelQueries), count(modelScans), count(modelSearches), {"GeoAudience": 0}} {
		for api := range apis {
			if m.used[api] == 0 {
				t.Errorf("no %s", api)
			}
		}
	}
	calls := make([]string, 0, len(m.used))
	for _, api := range slices.Sorted(maps.Keys(m.used)) {
		calls = append(calls, fmt.Sprintf("%s %d", api, m.used[api]))
	}
	t.Logf("%d answers compared, %d questions refused; calls: %v", m.compare, m.refused, calls)
}

func count[V any](all map[string]V) map[string]int {
	out := map[string]int{}
	for name := range all {
		out[name] = 0
	}
	return out
}

// checkStores compares what every store has for views and global indexes with its own base
// rows: a reader would not see all that is wrong there.
func (m *derivedModel) checkStores(t *testing.T, c *testCluster) {
	t.Helper()
	for _, node := range c.nodes {
		if node.manager == nil {
			m.checkStore(t, node, "the store", c.db, nil)
			continue
		}
		for id, shard := range node.manager.Placement().Shards {
			sh, _ := node.manager.Shard(uint32(id))
			if !sh.HasReplica() {
				continue
			}
			m.checkStore(t, node, fmt.Sprintf("shard %d", id), sh.Storage, func(token uint64) bool {
				for _, r := range shard.Ranges {
					if r.Contains(token) {
						return true
					}
				}
				return false
			})
		}
	}
}

func (m *derivedModel) checkStore(t *testing.T, node *multiRaftServerNode, name string, db *pebble.DB, owns func(token uint64) bool) {
	t.Helper()
	check := &derivedModel{history: m.history} // a follower is behind, and rows of dropped tables go later
	check.soon(t, "the content", name+" of "+node.id, func() error {
		has, err := derivedKeys(db)
		if err != nil {
			return err
		}
		for _, dt := range node.cat.DerivedTables() {
			want, err := wantedKeys(db, dt, owns)
			if err != nil {
				return wrong(err)
			}
			got := has[dt.Name]
			delete(has, dt.Name)
			for key, row := range got {
				switch {
				case row.Generation < dt.Created:
					return wrong(fmt.Errorf("%s has %q of an earlier table", dt, key))
				case len(row.Base) > 0 && owns != nil && !owns(row.Token()):
					return wrong(fmt.Errorf("%s has %q of a row on another shard", dt, key))
				case !dt.Live:
					continue // as of an earlier time
				}
				item, err := storage.DecodeItem(row.Row)
				if err != nil {
					return err
				}
				w, ok := want[key]
				if delete(want, key); !ok && len(dt.Sums) > 0 && len(row.Base) == 0 {
					w = only(item, dt.Keys.PK, dt.Keys.SK) // zeros
					for _, sum := range dt.Sums {
						w[sum] = num("0")
					}
				}
				if show(w) != show(item) {
					return wrong(fmt.Errorf("%s has %q = %s, want %s", dt, key, show(item), show(w)))
				}
			}
			if dt.Live && len(want) > 0 {
				return wrong(fmt.Errorf("%s lacks %d rows, like %q", dt, len(want), one(m.rng, want)))
			}
		}
		if len(has) > 0 {
			return wrong(fmt.Errorf("there are rows of the dropped tables %v", slices.Collect(maps.Keys(has))))
		}
		return nil
	})
}

// derivedKeys returns what a store has for each view and global index.
func derivedKeys(db *pebble.DB) (map[string]map[string]storage.Derived, error) {
	it, err := db.Iter(storage.PrefixTables())
	if err != nil {
		return nil, err
	}
	defer it.Close()
	all := map[string]map[string]storage.Derived{}
	for ok := it.First(); ok; ok = it.Next() {
		key := string(it.Key())
		name, rest, _ := strings.Cut(strings.TrimPrefix(key, storage.TableBase("")), "/")
		if !strings.HasPrefix(rest, "d/") && !strings.HasPrefix(rest, "a/") {
			continue
		}
		row, err := storage.DecodeDerived(it.Value())
		if err != nil {
			return nil, err
		}
		if all[name] == nil {
			all[name] = map[string]storage.Derived{}
		}
		all[name][key] = row.Clone()
	}
	return all, it.Error()
}

// wantedKeys returns what the base rows of a store give to a view or an index.
func wantedKeys(db *pebble.DB, dt *derived.Table, owns func(token uint64) bool) (map[string]types.Item, error) {
	it, err := db.Iter(storage.PrefixPrimaryAll(dt.Base))
	if err != nil {
		return nil, err
	}
	defer it.Close()
	want := map[string]types.Item{}
	for ok := it.First(); ok; ok = it.Next() {
		if token, _ := storage.PrimaryTokenFromKey(it.Key()); owns != nil && !owns(token) {
			return nil, fmt.Errorf("the store has %q, which moved", it.Key())
		}
		item, err := storage.DecodeItem(it.Value())
		if err != nil {
			return nil, err
		}
		ops, err := dt.Changes(nil, item)
		if err != nil {
			return nil, err
		}
		for _, op := range ops {
			row, err := storage.DecodeItem(op.Row)
			if err != nil {
				return nil, err
			}
			key := string(storage.KeyDerived(dt.Name, op.Key))
			if len(dt.Sums) == 0 {
				want[key] = row
				continue
			}
			want[string(storage.KeyAddend(dt.Name, op.Key, op.Base))] = row
			total := want[key]
			if total == nil {
				total = only(row, dt.Keys.PK, dt.Keys.SK)
				want[key] = total
			}
			for _, sum := range dt.Sums {
				total[sum] = storage.AddNumbers(total[sum], row[sum], types.AttributeValue{})
			}
		}
	}
	return want, it.Error()
}
