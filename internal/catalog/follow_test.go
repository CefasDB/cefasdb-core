package catalog_test

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/catalog"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// replicas are the nodes of a shard. The leader applies an entry of the log at once,
// the others when they catch up.
type replicas struct {
	mu     sync.Mutex
	leader int
	term   uint64
	log    [][]byte
	nodes  []*replica
}

type replica struct {
	of      *replicas
	id      int
	applied int
	db      *pebble.DB
	cat     *catalog.Catalog
}

func openReplicas(t *testing.T, n int) *replicas {
	t.Helper()
	all := &replicas{term: 1}
	for id := range n {
		cat, db := openCatWithDB(t)
		node := &replica{of: all, id: id, db: db, cat: cat}
		db.AttachReplicator(node)
		cat.Follow()
		all.nodes = append(all.nodes, node)
	}
	return all
}

func (r *replicas) lead(id int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.leader != id {
		r.leader = id
		r.term++
	}
}

func (n *replica) IsLeader() bool {
	n.of.mu.Lock()
	defer n.of.mu.Unlock()
	return n.of.leader == n.id
}

func (n *replica) Term() uint64 {
	n.of.mu.Lock()
	defer n.of.mu.Unlock()
	return n.of.term
}

func (n *replica) LeaderHTTPAddr() string { return "" }

func (n *replica) Replicate(repr []byte) error {
	n.of.mu.Lock()
	n.of.log = append(n.of.log, slices.Clone(repr))
	n.of.mu.Unlock()
	return n.catchUp()
}

func (n *replica) ReplicateInTerm(repr []byte, term uint64) error {
	if n.Term() != term {
		return pebble.ErrNotLeader
	}
	return n.Replicate(repr)
}

func (n *replica) Barrier(time.Duration) error { return n.catchUp() }

func (n *replica) catchUp() error { return n.apply(-1, math.MaxInt) }

// apply applies the next entries of the log, at most as many as told. again is the first of
// them if it was applied before, as when a node starts again, or -1.
func (n *replica) apply(again, entries int) error {
	n.of.mu.Lock()
	defer n.of.mu.Unlock()
	if again >= 0 {
		n.applied = min(n.applied, again)
	}
	for ; n.applied < len(n.of.log) && entries > 0; n.applied++ {
		entries--
		if err := n.db.ApplyCommittedBatch(n.of.log[n.applied], nil); err != nil {
			return err
		}
	}
	return nil
}

// install replaces the store with that of another node, as a snapshot does.
func (n *replica) install(t *testing.T, from *replica) {
	t.Helper()
	n.of.mu.Lock()
	defer n.of.mu.Unlock()
	n.db.StoreReplacing()
	b := n.db.Raw().NewBatch()
	defer b.Close()
	n.copy(t, from, b, func() {})
	if err := b.Commit(nil); err != nil {
		t.Fatal(err)
	}
	if err := n.db.StoreReplaced(); err != nil {
		t.Fatal(err)
	}
	n.applied = from.applied
}

// copy puts the store of another node into a batch, in place of this one, and calls each
// after each key.
func (n *replica) copy(t *testing.T, from *replica, b *pebbledb.Batch, each func()) {
	t.Helper()
	all := []byte("cefas/")
	if err := b.DeleteRange(all, []byte("cefas0"), nil); err != nil {
		t.Fatal(err)
	}
	each()
	it, err := from.db.Raw().NewIter(&pebbledb.IterOptions{LowerBound: all, UpperBound: []byte("cefas0")})
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	for ok := it.First(); ok; ok = it.Next() {
		if err := b.Set(it.Key(), it.Value(), nil); err != nil {
			t.Fatal(err)
		}
		each()
	}
}

// Views and indexes have the first names too, which sometimes clash with a table's.
var ddlNames = []string{"a", "b", "c", "v", "w"}

// ddl is every operation that changes a descriptor. n makes its details vary.
var ddl = map[string]func(c *catalog.Catalog, name, base string, n int) error{
	"create table": func(c *catalog.Catalog, name, _ string, n int) error {
		return c.Create(types.TableDescriptor{Name: name, KeySchema: types.KeySchema{PK: fmt.Sprintf("pk%d", n)}})
	},
	"change table": func(c *catalog.Catalog, name, _ string, n int) error {
		_, err := c.ChangeTable(name, func(td *types.TableDescriptor) error {
			td.TTLAttribute = fmt.Sprintf("ttl%d", n)
			return nil
		})
		return err
	},
	"switch stream": func(c *catalog.Catalog, name, _ string, n int) error {
		_, err := c.ChangeTable(name, func(td *types.TableDescriptor) error {
			td.StreamSpecification = &types.StreamSpecification{StreamEnabled: n%2 == 0, StreamViewType: types.StreamViewTypeKeysOnly}
			return nil
		})
		return err
	},
	"drop table": func(c *catalog.Catalog, name, _ string, _ int) error { return c.Drop(name) },
	"create view": func(c *catalog.Catalog, name, base string, n int) error {
		_, err := c.CreateView(types.MaterializedViewDescriptor{Name: name, BaseTable: base, KeySchema: types.KeySchema{PK: fmt.Sprintf("vk%d", n)}})
		return err
	},
	"change view": func(c *catalog.Catalog, name, _ string, n int) error {
		_, err := c.ChangeView(name, func(mv *types.MaterializedViewDescriptor) error {
			if n%5 == 0 {
				return catalog.NoChange
			}
			mv.Status, mv.LastRefreshAtUnix = types.MVStatusPaused, int64(n)
			return nil
		})
		return err
	},
	"drop view": func(c *catalog.Catalog, name, _ string, _ int) error { return c.DropView(name) },
	"create global index": func(c *catalog.Catalog, name, base string, n int) error {
		_, err := c.CreateGlobalIndex(types.GlobalIndexDescriptor{Name: name, BaseTable: base, IndexedColumn: fmt.Sprintf("col%d", n)})
		return err
	},
	"change global index": func(c *catalog.Catalog, name, _ string, n int) error {
		_, err := c.ChangeGlobalIndex(name, func(gi *types.GlobalIndexDescriptor) error {
			gi.IndexedColumn = fmt.Sprintf("col%d", n)
			return nil
		})
		return err
	},
	"pause global index": func(c *catalog.Catalog, name, _ string, _ int) error {
		_, err := c.PauseGlobalIndex(name)
		return err
	},
	"resume global index": func(c *catalog.Catalog, name, _ string, _ int) error {
		_, err := c.ResumeGlobalIndex(name)
		return err
	},
	"drop global index": func(c *catalog.Catalog, name, _ string, _ int) error { return c.DropGlobalIndex(name) },
	"create service level": func(c *catalog.Catalog, name, _ string, n int) error {
		_, err := c.CreateServiceLevel(types.ServiceLevelDescriptor{Name: name, Shares: n})
		return err
	},
	"update service level": func(c *catalog.Catalog, name, _ string, n int) error {
		_, err := c.UpdateServiceLevel(types.ServiceLevelDescriptor{Name: name, Shares: n})
		return err
	},
	"pause service level": func(c *catalog.Catalog, name, _ string, _ int) error {
		_, err := c.PauseServiceLevel(name)
		return err
	},
	"resume service level": func(c *catalog.Catalog, name, _ string, _ int) error {
		_, err := c.ResumeServiceLevel(name)
		return err
	},
	"drop service level": func(c *catalog.Catalog, name, _ string, _ int) error { return c.DropServiceLevel(name) },
	"rebuild": func(c *catalog.Catalog, name, _ string, step int) error {
		t, err := c.StartRebuild(name)
		if err != nil || step%3 == 0 { // the node stops
			return err
		}
		return c.EndRebuild(t, 0, nil)
	},
}

// TestFollowerDoesNotJudge: a follower may not know yet what the last change did, so it
// must not say that a name is taken or unknown, only that it does not lead.
func TestFollowerDoesNotJudge(t *testing.T) {
	r := openReplicas(t, 2)
	leader, follower := r.nodes[0], r.nodes[1]
	for _, exist := range []bool{false, true} {
		if exist {
			for _, one := range [][2]string{{"create table", "a"}, {"create view", "v"}, {"create global index", "w"}, {"create service level", "a"}} {
				if err := ddl[one[0]](leader.cat, one[1], "a", 1); err != nil {
					t.Fatal(err)
				}
			}
			if err := follower.catchUp(); err != nil {
				t.Fatal(err)
			}
		}
		for kind, change := range ddl {
			name := "a"
			if strings.HasSuffix(kind, "view") {
				name = "v"
			} else if strings.HasSuffix(kind, "index") {
				name = "w"
			}
			if err := change(follower.cat, name, "a", 1); !errors.Is(err, pebble.ErrNotLeader) {
				t.Errorf("%s on a follower (its name exists: %v): error %v, want %v", kind, exist, err, pebble.ErrNotLeader)
			}
		}
	}
}

// everything is all that a catalog answers. A stream gets its name from the clock, so
// that is left out.
func everything(t *testing.T, c *catalog.Catalog) string {
	t.Helper()
	var out strings.Builder
	show := func(what string, v any, err error) {
		raw, jerr := json.Marshal(v)
		if jerr != nil {
			t.Fatal(jerr)
		}
		fmt.Fprintf(&out, "%s: %s %v\n", what, raw, err)
	}
	table := func(td types.TableDescriptor) types.TableDescriptor {
		td.LatestStreamArn, td.LatestStreamLabel = "", ""
		return td
	}
	for _, name := range ddlNames {
		td, err := c.Describe(name)
		show("table "+name, table(td), err)
		ks, err := c.KeySchema(name)
		show("key of "+name, ks, err)
		td, err = c.Describe(name + types.CDCTableSuffix)
		show("changes of "+name, table(td), err)
		mv, err := c.DescribeView(name)
		show("view "+name, mv, err)
		show("views of "+name, c.ListViews(name), nil)
		gi, err := c.DescribeGlobalIndex(name)
		show("global index "+name, gi, err)
		indexes := c.ListGlobalIndexes(name)
		slices.SortFunc(indexes, func(a, b types.GlobalIndexDescriptor) int { return strings.Compare(a.Name, b.Name) })
		show("global indexes of "+name, indexes, nil)
		sl, err := c.GetServiceLevel(name)
		show("service level "+name, sl, err)
	}
	levels := c.ListServiceLevels()
	slices.SortFunc(levels, func(a, b types.ServiceLevelDescriptor) int { return strings.Compare(a.Name, b.Name) })
	show("service levels", levels, nil)
	for _, t := range c.DerivedTables() {
		show("derived table "+t.Name, t, nil)
	}
	show("clock", map[string]uint64{"clock": c.Clock()}, nil)
	tables := c.List()
	for i := range tables {
		tables[i] = table(tables[i])
	}
	show("tables", tables, nil)
	return out.String()
}

// TestEveryNodeSeesEveryChange makes random changes on whichever node leads. All nodes
// must answer what a catalog answers that has just read the same store, and the leader
// must accept or refuse a change like a lone node.
func TestEveryNodeSeesEveryChange(t *testing.T) {
	const steps = 600
	kinds := slices.Sorted(maps.Keys(ddl))
	var mu sync.Mutex
	done, refused := map[string]int{}, map[string]int{}
	t.Run("seeds", func(t *testing.T) {
		for _, seed := range random.Seeds(4) {
			t.Run(fmt.Sprint(seed), func(t *testing.T) {
				t.Parallel()
				rng := rand.New(rand.NewPCG(seed, 0))
				_, alone := openCatWithDB(t)
				r := openReplicas(t, 3)
				for step := range steps {
					if rng.IntN(4) == 0 {
						r.lead(rng.IntN(len(r.nodes)))
					}
					leader := r.nodes[r.leader]
					kind := kinds[rng.IntN(len(kinds))]
					name, base := ddlNames[rng.IntN(3)], ddlNames[rng.IntN(3)]
					if (strings.HasSuffix(kind, "view") || strings.HasSuffix(kind, "index") || kind == "rebuild") && rng.IntN(4) > 0 {
						name = ddlNames[3+rng.IntN(2)]
					}
					want := ddl[kind](reread(t, alone), name, base, step+1)
					got := ddl[kind](leader.cat, name, base, step+1)
					what := fmt.Sprintf("step %d, %s %s (base %s) on node %d", step, kind, name, base, leader.id)
					if fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("%s: %v, a lone node says %v", what, got, want)
					}
					mu.Lock()
					if got == nil {
						done[kind]++
					} else {
						refused[kind]++
					}
					mu.Unlock()
					for _, node := range r.nodes {
						if node != leader {
							switch rng.IntN(8) {
							case 0:
								node.install(t, r.nodes[rng.IntN(len(r.nodes))]) // it can go back
							case 1:
								if err := node.catchUp(); err != nil {
									t.Fatal(err)
								}
							case 2:
								if err := node.apply(rng.IntN(node.applied+1), rng.IntN(20)); err != nil {
									t.Fatal(err)
								}
							default: // it falls behind
								continue
							}
						}
						if got, want := everything(t, node.cat), everything(t, reread(t, node.db)); got != want {
							t.Fatalf("after %s, node %d says\n%s\nand its store has\n%s", what, node.id, got, want)
						}
					}
					if got, want := timeless(everything(t, leader.cat)), timeless(everything(t, reread(t, alone))); got != want {
						t.Fatalf("after %s, the leader says\n%s\nand a lone node\n%s", what, got, want)
					}
				}
			})
		}
	})
	for _, kind := range kinds {
		if done[kind] == 0 || refused[kind] == 0 {
			t.Errorf("%s: %d done and %d refused, want some of both", kind, done[kind], refused[kind])
		}
	}
}

var clocks = regexp.MustCompile(`"(clock|created|generation|built|lastRefreshAt|createdAt|Created|Generation|Built)[a-zA-Z]*":[1-9]\d*`)

// timeless takes the times, which are never the same on two nodes, out of an answer.
func timeless(answer string) string { return clocks.ReplaceAllString(answer, `"$1":1`) }

// reread opens a catalog that has seen nothing but the store.
func reread(t *testing.T, db *pebble.DB) *catalog.Catalog {
	t.Helper()
	c, err := catalog.New(db)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestCatalogWhileTheStoreIsReplaced reads the catalogs of a node while a snapshot replaces
// its store, one key after the other. The clock of the catalog comes before the views and the
// indexes, so a store can have it without them. A catalog that knew the tables before stays as
// it was. One that opens in between, as after a crash, must not say that something does not
// exist, nor let anybody write rows without those of a view that it does not know.
func TestCatalogWhileTheStoreIsReplaced(t *testing.T) {
	r := openReplicas(t, 2)
	leader, node := r.nodes[0], r.nodes[1]
	change := func(kind, name string, n int) {
		t.Helper()
		if err := ddl[kind](leader.cat, name, "a", n); err != nil {
			t.Fatalf("%s %s: %v", kind, name, err)
		}
	}
	change("create table", "a", 1)
	change("create view", "v", 1)
	change("create global index", "w", 1)
	change("create service level", "b", 1)
	if err := node.catchUp(); err != nil {
		t.Fatal(err)
	}
	keys, err := node.cat.KeySchema("a")
	if err != nil {
		t.Fatal(err)
	}
	before, clock := strings.Split(everything(t, node.cat), "\n"), node.cat.Clock()
	change("change view", "v", 2)
	change("change global index", "w", 2)
	change("create table", "c", 1)
	if err := node.catchUp(); err != nil { // the catalog has not read these changes yet
		t.Fatal(err)
	}

	early, err := catalog.New(node.db) // before anybody knows that the store lacks rows
	if err != nil {
		t.Fatal(err)
	}
	node.db.StoreReplacing()
	early.Follow()
	b := node.db.Raw().NewBatch()
	defer b.Close()
	var open []*catalog.Catalog
	node.copy(t, leader, b, func() {
		if err := b.Commit(nil); err != nil {
			t.Fatal(err)
		}
		b.Reset()

		for i, now := range strings.Split(everything(t, node.cat), "\n") {
			what, _, _ := strings.Cut(before[i], "{")
			if now != before[i] && !(strings.HasSuffix(before[i], "not found") && strings.HasSuffix(now, pebble.ErrLoading.Error())) {
				t.Errorf("%s now %s, and before %s", what, now, before[i])
			}
		}
		if _, all, at, err := node.cat.DerivedFrom("a", keys); err != nil || len(all) != 2 || at != clock {
			t.Errorf("table a has %d derived tables at %d (%v), want 2 at %d", len(all), at, err, clock)
		}
		if c, err := catalog.New(node.db); !errors.Is(err, pebble.ErrLoading) {
			t.Errorf("New returns %v, %v", c, err)
		}
		c, err := catalog.Open(node.db)
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, c)
	})
	for _, c := range append(open, early) {
		if err := c.Whole(t.Context(), 0); !errors.Is(err, pebble.ErrLoading) {
			t.Errorf("Whole returns %v", err)
		}
		for _, name := range append(ddlNames, "a"+types.CDCTableSuffix) {
			if _, _, at, err := c.DerivedFrom(name, keys); !errors.Is(err, pebble.ErrCatalogBehind) || at != 0 {
				t.Errorf("a write to %s gets clock %d and error %v", name, at, err)
			}
			if !c.InUse(name) {
				t.Errorf("%s is not in use", name)
			}
			if c == early {
				continue // it says what it has read, but nobody asks it before it is whole
			}
			_, tableErr := c.Describe(name)
			_, keysErr := c.KeySchema(name)
			_, viewErr := c.DescribeView(name)
			_, indexErr := c.DescribeGlobalIndex(name)
			for what, err := range map[string]error{"table": tableErr, "keys": keysErr, "view": viewErr, "index": indexErr} {
				if !errors.Is(err, pebble.ErrLoading) {
					t.Errorf("%s %s: error %v", what, name, err)
				}
			}
		}
	}

	open = append(open, early)
	var waiting sync.WaitGroup
	var over atomic.Bool
	for _, c := range open {
		for range 3 {
			waiting.Go(func() {
				if err := c.Whole(t.Context(), time.Minute); err != nil || !over.Load() {
					t.Errorf("Whole returns %v, and the store has all its rows: %v", err, over.Load())
				}
			})
		}
	}
	time.Sleep(10 * time.Millisecond)
	node.db.StoreReplacing() // by another snapshot. Who waits goes on waiting
	time.Sleep(10 * time.Millisecond)
	over.Store(true)
	if err := node.db.StoreReplaced(); err != nil {
		t.Fatal(err)
	}
	waiting.Wait()
	want := everything(t, leader.cat)
	for _, c := range append(open, node.cat) {
		if got := everything(t, c); got != want {
			t.Errorf("then a catalog says\n%s\nand the leader\n%s", got, want)
		}
	}
}

// TestNoChangeOfHalfACatalog makes a node the leader that has not read the last change of the
// leader before it, while a snapshot replaces its store. It must not take a name that is in
// use, neither now nor when somebody tries again.
func TestNoChangeOfHalfACatalog(t *testing.T) {
	for _, lacks := range []string{"everything", "the last change"} {
		t.Run(lacks, func(t *testing.T) {
			r := openReplicas(t, 2)
			leader, next := r.nodes[0], r.nodes[1]
			create := ddl["create table"]
			for _, name := range []string{"a", "b"} {
				if err := create(leader.cat, name, "", 1); err != nil {
					t.Fatal(err)
				}
				if err := next.catchUp(); err != nil {
					t.Fatal(err)
				}
				if name == "a" && lacks == "the last change" {
					next.cat.Clock() // reads the change
				}
			}
			r.lead(next.id)
			next.db.StoreReplacing()
			for range 3 {
				if err := create(next.cat, "b", "", 2); !errors.Is(err, pebble.ErrLoading) {
					t.Errorf("error %v, want ErrLoading", err)
				}
			}
			if err := next.db.StoreReplaced(); err != nil {
				t.Fatal(err)
			}
			if err := create(next.cat, "b", "", 2); !errors.Is(err, types.ErrTableAlreadyExists) {
				t.Errorf("error %v, want ErrTableAlreadyExists", err)
			}
			if err := create(next.cat, "c", "", 2); err != nil {
				t.Error(err)
			}
		})
	}
}

// TestClockIsNotAhead reads two tables while their node applies changes: new ones, or those
// of its log again, as after some starts. What the catalog answers can be newer than its
// clock says, but not older: a write that needs the last change waits for the clock.
func TestClockIsNotAhead(t *testing.T) {
	keys := types.KeySchema{PK: "id"}
	tables := ddlNames[:2]
	type answer struct {
		clock   uint64
		version int // of the table
	}
	version := func(td *types.TableDescriptor) (v int) {
		_, _ = fmt.Sscanf(td.TTLAttribute, "ttl%d", &v)
		return v
	}
	for name, again := range map[string]bool{"new changes": false, "the log again": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := openReplicas(t, 2)
			leader, node := r.nodes[0], r.nodes[1]
			for _, name := range tables {
				if err := leader.cat.Create(types.TableDescriptor{Name: name, KeySchema: keys}); err != nil {
					t.Fatal(err)
				}
			}
			changes := map[string][]answer{}
			change := func(v int) {
				name := tables[v%2]
				if err := ddl["change table"](leader.cat, name, "", v); err != nil {
					t.Error(err)
				}
				changes[name] = append(changes[name], answer{leader.cat.Clock(), v})
			}
			for v := 1; v <= 12; v++ {
				change(v)
			}
			if err := node.catchUp(); err != nil {
				t.Fatal(err)
			}

			var stop atomic.Bool
			var wg sync.WaitGroup
			wg.Go(func() {
				for n := 13; !stop.Load(); n++ {
					first := 0
					if !again {
						change(n)
						first = -1
					} else if n%2 == 0 { // then the catalog reads everything again
						if err := node.db.StoreReplaced(); err != nil {
							t.Error(err)
						}
					}
					if err := node.apply(first, math.MaxInt); err != nil {
						t.Error(err)
					}
				}
			})
			wg.Go(func() {
				for !stop.Load() {
					node.cat.List()
				}
			})
			answers := map[string]map[answer]bool{tables[0]: {}, tables[1]: {}}
			for until := time.Now().Add(time.Second); time.Now().Before(until); {
				for _, name := range tables {
					td, _, clock, err := node.cat.DerivedFrom(name, keys)
					if err != nil {
						t.Fatal(err)
					}
					answers[name][answer{clock, version(td)}] = true
				}
			}
			stop.Store(true)
			wg.Wait()
			for name, got := range answers {
				for a := range got {
					i, _ := slices.BinarySearchFunc(changes[name], a.clock+1, func(c answer, clock uint64) int { return cmp.Compare(c.clock, clock) })
					if i > 0 && a.version < changes[name][i-1].version {
						t.Errorf("table %s has version %d, and had %d at the time of the clock", name, a.version, changes[name][i-1].version)
					}
				}
				if len(got) < 5 {
					t.Errorf("only %d different answers for table %s", len(got), name)
				}
			}
		})
	}
}

// TestReadersDuringChanges reads descriptors on every node while the leader changes
// them. No reader may go back to an older one.
func TestReadersDuringChanges(t *testing.T) {
	r := openReplicas(t, 3)
	leader := r.nodes[0]
	tables := ddlNames[:3]
	for _, name := range tables {
		if err := ddl["create table"](leader.cat, name, "", 0); err != nil {
			t.Fatal(err)
		}
	}
	version := func(td types.TableDescriptor) (v int) {
		_, _ = fmt.Sscanf(td.TTLAttribute, "ttl%d", &v)
		return v
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	for _, node := range r.nodes {
		wg.Go(func() {
			for !stop.Load() {
				if err := node.catchUp(); err != nil {
					t.Error(err)
				}
			}
		})
		for _, name := range tables {
			wg.Go(func() {
				last := 0
				for !stop.Load() {
					td, err := node.cat.Describe(name)
					if err != nil {
						continue // this node does not have the table yet
					}
					if v := version(td); v < last {
						t.Errorf("node %d: %s goes back from version %d to %d", node.id, name, last, v)
						return
					} else {
						last = v
					}
					for _, gi := range td.GlobalIndexes {
						_, _ = node.cat.DescribeGlobalIndex(gi)
					}
				}
			})
		}
	}
	const last = 300
	for v := 1; v <= last; v++ {
		for _, name := range tables {
			if err := ddl["change table"](leader.cat, name, "", v); err != nil {
				t.Fatal(err)
			}
		}
		index := fmt.Sprintf("i%d", v%4)
		if v/4%2 == 0 {
			_ = ddl["create global index"](leader.cat, index, "a", v)
		} else {
			_ = ddl["drop global index"](leader.cat, index, "", v)
		}
	}
	stop.Store(true)
	wg.Wait()
	for _, node := range r.nodes {
		if err := node.catchUp(); err != nil {
			t.Fatal(err)
		}
		for _, name := range tables {
			if td, err := node.cat.Describe(name); err != nil || version(td) != last {
				t.Errorf("node %d: %s has version %d (%v), want %d", node.id, name, version(td), err, last)
			}
		}
	}
}

// TestChangeAfterALostLead: a change of a descriptor depends on what this node had read of
// it. If another node has led in between, it can be another one by now.
func TestChangeAfterALostLead(t *testing.T) {
	r := openReplicas(t, 2)
	ours, theirs := r.nodes[0].cat, r.nodes[1].cat
	if err := ours.Create(types.TableDescriptor{Name: "a", KeySchema: types.KeySchema{PK: "id"}}); err != nil {
		t.Fatal(err)
	}
	setTTL := func(attribute string) func(td *types.TableDescriptor) error {
		return func(td *types.TableDescriptor) error {
			td.TTLAttribute = attribute
			return nil
		}
	}
	_, err := ours.ChangeTable("a", func(td *types.TableDescriptor) error {
		r.lead(1)
		if _, err := theirs.ChangeTable("a", setTTL("theirs")); err != nil {
			t.Error(err)
		}
		r.lead(0)
		return setTTL("ours")(td)
	})
	if !errors.Is(err, pebble.ErrNotLeader) {
		t.Errorf("error %v, want ErrNotLeader", err)
	}
	for _, node := range r.nodes {
		if err := node.catchUp(); err != nil {
			t.Fatal(err)
		}
		if td, err := node.cat.Describe("a"); err != nil || td.TTLAttribute != "theirs" {
			t.Errorf("node %d: the table has the TTL %q (%v), want theirs", node.id, td.TTLAttribute, err)
		}
	}
	if td, err := ours.ChangeTable("a", setTTL("ours")); err != nil || td.TTLAttribute != "ours" {
		t.Errorf("the next change gives the TTL %q, %v", td.TTLAttribute, err)
	}
}

// TestServiceLevelListeners checks that a node hears of the changes that others make.
func TestServiceLevelListeners(t *testing.T) {
	r := openReplicas(t, 2)
	other := r.nodes[1]
	var heard []string
	other.cat.OnServiceLevelChanged(func(name string) { heard = append(heard, name) })
	expect := func(when string, want ...string) {
		t.Helper()
		_, _ = other.cat.Describe("none") // any use of the catalog
		slices.Sort(heard)
		if !slices.Equal(heard, want) {
			t.Errorf("%s: heard of %q, want %q", when, heard, want)
		}
		heard = nil
	}
	expect("at the start")
	for i, kind := range []string{"create service level", "update service level", "pause service level", "resume service level", "drop service level"} {
		if err := ddl[kind](r.nodes[0].cat, "a", "", i+1); err != nil {
			t.Fatal(err)
		}
		if err := other.catchUp(); err != nil {
			t.Fatal(err)
		}
		expect(kind, "a")
	}
	for _, name := range []string{"b", "c"} {
		if err := ddl["create service level"](r.nodes[0].cat, name, "", 1); err != nil {
			t.Fatal(err)
		}
	}
	other.install(t, r.nodes[0])
	expect("a snapshot", "b", "c")
}

// TestCatalogNeedsNoReadLane: reads in the lane wait for the catalog, so the catalog must
// not wait for the lane. Here a read keeps the only worker of it.
func TestCatalogNeedsNoReadLane(t *testing.T) {
	db, err := pebble.Open(pebble.Options{Path: t.TempDir(), Lanes: pebble.LaneOptions{Mode: pebble.LaneModeOn, ReadWorkers: 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cat, err := catalog.New(db)
	if err != nil {
		t.Fatal(err)
	}
	cat.Follow()
	td := types.TableDescriptor{Name: "read", KeySchema: types.KeySchema{PK: "id"}}
	if err := cat.Create(td); err != nil {
		t.Fatal(err)
	}
	if err := db.PutItem(td.Name, td.KeySchema, types.Item{"id": {T: types.AttrS, S: "x"}}); err != nil {
		t.Fatal(err)
	}
	db.StoreReplacing() // by a snapshot: the catalog has to read all again
	if err := db.StoreReplaced(); err != nil {
		t.Fatal(err)
	}
	began, end, read := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	stop := sync.OnceFunc(func() { close(end) })
	defer stop() // the store closes after its reads
	go func() {
		read <- db.VisitTable(td.Name, func(_, _ []byte) (bool, error) {
			close(began)
			<-end
			return false, nil
		})
	}()
	<-began
	within := func(what string, do func()) {
		t.Helper()
		done := make(chan struct{})
		go func() { defer close(done); do() }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s waits for the read lane", what)
		}
	}
	within("the first look after a snapshot", func() { everything(t, cat) })
	for step, kind := range slices.Sorted(maps.Keys(ddl)) { // most of the creations come first
		for _, name := range []string{"a", "v"} {
			within(kind, func() { _ = ddl[kind](cat, name, "a", step) })
		}
		within("a look after "+kind, func() { everything(t, cat) })
	}
	within("Reload", func() {
		if err := cat.Reload(); err != nil {
			t.Error(err)
		}
	})
	stop()
	if err := <-read; err != nil {
		t.Fatal(err)
	}
}
