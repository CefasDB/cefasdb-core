package server_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/storage"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// The tests below look at what derives from the items of the table "events": a view of
// the items of each owner, a view that counts them, and a global index of the owners.
const (
	eventsView  = "events_of_owner"
	eventsCount = "events_per_owner"
	eventsIndex = "events_owner"
)

func createEvents(t *testing.T, c *testCluster) {
	t.Helper()
	c.anywhere(t, "create events", func(n *multiRaftServerNode) error {
		_, err := n.server.CreateTable(context.Background(), &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{
			Name: "events", KeySchema: &cefaspb.KeySchema{Pk: "id"}, TtlAttribute: "exp",
		}})
		return err
	})
}

func createEventViews(t *testing.T, c *testCluster) {
	t.Helper()
	for _, view := range []*cefaspb.MaterializedViewDescriptor{
		{Name: eventsView, KeySchema: &cefaspb.KeySchema{Pk: "owner", Sk: "id"}},
		{Name: eventsCount, KeySchema: &cefaspb.KeySchema{Pk: "owner"}, Aggregations: []*cefaspb.MaterializedViewAggregation{
			{Function: cefaspb.MaterializedViewAggregation_COUNT, TargetAttribute: "items"},
		}},
	} {
		view.BaseTable, view.RefreshPolicy = "events", &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER}
		c.anywhere(t, "create "+view.Name, func(n *multiRaftServerNode) error {
			_, err := n.server.CreateMaterializedView(context.Background(), &cefaspb.CreateMaterializedViewRequest{Descriptor_: view})
			return err
		})
	}
	c.anywhere(t, "create "+eventsIndex, func(n *multiRaftServerNode) error {
		_, err := n.server.CreateGlobalIndex(context.Background(), &cefaspb.CreateGlobalIndexRequest{Descriptor_: &cefaspb.GlobalIndexDescriptor{
			Name: eventsIndex, BaseTable: "events", IndexedColumn: "owner", ProjectedColumns: []string{"v"},
		}})
		return err
	})
}

// ofOwner checks what a node finds of an owner: the values of v by the ids of the items.
func ofOwner(n *multiRaftServerNode, owner string, want map[string]string) error {
	query := func(table, index string) (map[string]string, error) {
		out := &itemStream{}
		err := n.server.Query(&cefaspb.QueryRequest{Table: table, IndexName: index, PkValue: pbString(owner)}, out)
		return pbValues(pbItems(out.items), err)
	}
	inView, err1 := query(eventsView, "")
	inIndex, err2 := query("events", eventsIndex)
	got, err3 := n.server.GetItem(context.Background(), &cefaspb.GetItemRequest{Table: eventsCount, Key: pbItem{"owner": pbString(owner)}})
	if err := errors.Join(err1, err2, err3); err != nil {
		return err
	}
	count := 0.0 // of a view without a row for the owner, too
	if got.GetFound() {
		var err error
		if count, err = strconv.ParseFloat(got.GetItem()["items"].GetN(), 64); err != nil {
			return err
		}
	}
	if !maps.Equal(inView, want) || !maps.Equal(inIndex, want) || count != float64(len(want)) {
		return fmt.Errorf("the view has %v, the index %v, and the count is %v", inView, inIndex, count)
	}
	return nil
}

// derive checks what every node finds of an owner. A node may be behind, but not for long.
func (c *testCluster) derive(t *testing.T, after, owner string, want map[string]string) {
	t.Helper()
	for _, node := range c.nodes {
		var err error
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			if err = ofOwner(node, owner, want); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Errorf("after %s, %s finds of the owner %q: %v; want %v", after, node.id, owner, err, want)
				return
			}
		}
	}
}

func (c *testCluster) put(t *testing.T, item pbItem) {
	t.Helper()
	c.anywhere(t, "put", func(n *multiRaftServerNode) error {
		_, err := n.server.PutItem(context.Background(), &cefaspb.PutItemRequest{Table: "events", Item: item})
		return err
	})
}

func eachEventCluster(t *testing.T, test func(t *testing.T, c *testCluster)) {
	t.Run("one store", func(t *testing.T) {
		t.Parallel()
		test(t, newTestCluster(t, 0, 0, 0, true))
	})
	t.Run("three nodes", func(t *testing.T) {
		t.Parallel()
		c := newTestCluster(t, 3, 4, 3, true)
		for shard := range 4 {
			c.lead(t, uint32(shard), c.nodes[shard%3])
		}
		test(t, c)
	})
}

// TestDerivedRowsFollowEveryAPI writes and deletes items through each API.
func TestDerivedRowsFollowEveryAPI(t *testing.T) {
	eachEventCluster(t, func(t *testing.T, c *testCluster) {
		createEvents(t, c)
		createEventViews(t, c)
		for _, api := range slices.Sorted(maps.Keys(eventWrites)) {
			t.Run(api, func(t *testing.T) {
				a, b := "a of "+api, "b of "+api
				c.put(t, eventItem(b, api+" 1", "other"))
				if api == "UpdateItem" { // it changes only an item that there is
					c.put(t, eventItem("nobody", api+" 2", ""))
				}
				write := func(owner, v string) {
					c.anywhere(t, api, func(n *multiRaftServerNode) error { return eventWrites[api](n, owner, api+" 2", v) })
				}
				write(a, "1")
				c.derive(t, "an insert", a, map[string]string{api + " 2": "1"})
				write(b, "2")
				c.derive(t, "a change of the owner", a, map[string]string{})
				c.derive(t, "a change of the owner", b, map[string]string{api + " 1": "other", api + " 2": "2"})
				write(b, "3")
				c.derive(t, "a change of a value", b, map[string]string{api + " 1": "other", api + " 2": "3"})
			})
		}
		for _, api := range slices.Sorted(maps.Keys(eventDeletes)) {
			t.Run(api+" of an item", func(t *testing.T) {
				owner := "deleted by " + api
				c.put(t, eventItem(owner, owner+" 1", "stays"))
				c.put(t, eventItem(owner, owner+" 2", "goes"))
				c.derive(t, "two inserts", owner, map[string]string{owner + " 1": "stays", owner + " 2": "goes"})
				c.anywhere(t, api, func(n *multiRaftServerNode) error { return eventDeletes[api](n, owner+" 2") })
				c.derive(t, "a deletion", owner, map[string]string{owner + " 1": "stays"})
			})
		}
		t.Run("TTL", func(t *testing.T) {
			for id, exp := range map[string]string{"expires": "1000000000", "does not": "9000000000"} {
				item := eventItem("ttl", id, "1")
				item["exp"] = &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_N{N: exp}}
				c.put(t, item)
			}
			c.derive(t, "the sweep of an expired item", "ttl", map[string]string{"does not": "1"})
		})
	})
}

// TestRebuildsOfDerivedRows rebuilds tables whose rows are already right, and creates others
// on a table that has items.
func TestRebuildsOfDerivedRows(t *testing.T) {
	eachEventCluster(t, func(t *testing.T, c *testCluster) {
		createEvents(t, c)
		want := map[string]string{}
		for i := range 20 {
			id := fmt.Sprintf("u%d", i)
			c.put(t, eventItem("o", id, "1"))
			want[id] = "1"
		}
		createEventViews(t, c)
		c.derive(t, "their creation", "o", want)
		rebuild := func() {
			for _, view := range []string{eventsView, eventsCount} {
				c.anywhere(t, "refresh "+view, func(n *multiRaftServerNode) error {
					_, err := n.server.RefreshMaterializedView(context.Background(), &cefaspb.RefreshMaterializedViewRequest{Name: view})
					return err
				})
			}
			c.anywhere(t, "rebuild "+eventsIndex, func(n *multiRaftServerNode) error {
				_, err := n.server.RebuildGlobalIndex(context.Background(), &cefaspb.RebuildGlobalIndexRequest{Name: eventsIndex})
				return err
			})
		}
		rebuild()
		c.derive(t, "a rebuild", "o", want)

		pause := func(paused bool) {
			for _, view := range []string{eventsView, eventsCount} {
				c.anywhere(t, "pause "+view, func(n *multiRaftServerNode) (err error) {
					if paused {
						_, err = n.server.PauseMaterializedView(context.Background(), &cefaspb.PauseMaterializedViewRequest{Name: view})
					} else {
						_, err = n.server.ResumeMaterializedView(context.Background(), &cefaspb.ResumeMaterializedViewRequest{Name: view})
					}
					return err
				})
			}
			c.anywhere(t, "pause "+eventsIndex, func(n *multiRaftServerNode) (err error) {
				if paused {
					_, err = n.server.PauseGlobalIndex(context.Background(), &cefaspb.PauseGlobalIndexRequest{Name: eventsIndex})
				} else {
					_, err = n.server.ResumeGlobalIndex(context.Background(), &cefaspb.ResumeGlobalIndexRequest{Name: eventsIndex})
				}
				return err
			})
		}
		pause(true)
		c.anywhere(t, "delete", func(n *multiRaftServerNode) error { return eventDeletes["DeleteItem"](n, "u0") })
		c.put(t, eventItem("o", "u1", "2"))
		c.put(t, eventItem("o", "u20", "3"))
		delete(want, "u0")
		want["u1"], want["u20"] = "2", "3"
		pause(false)
		rebuild()
		c.derive(t, "a pause and a rebuild", "o", want)
	})
}

// TestNewTableIsEmpty creates a table with the name of one that was dropped.
func TestNewTableIsEmpty(t *testing.T) {
	eachEventCluster(t, func(t *testing.T, c *testCluster) {
		createEvents(t, c)
		createEventViews(t, c)
		want := map[string]string{}
		for i := range 40 {
			id := fmt.Sprintf("u%d", i)
			c.put(t, eventItem("o", id, "old"))
			want[id] = "old"
		}
		c.derive(t, "the inserts", "o", want)
		for i, node := range c.nodes[1:] { // another node leads: no shard may keep its rows
			c.lead(t, uint32(i), node)
		}
		c.anywhere(t, "drop events", func(n *multiRaftServerNode) error {
			_, err := n.server.DropTable(context.Background(), &cefaspb.DropTableRequest{Name: "events"})
			return err
		})
		createEvents(t, c)
		createEventViews(t, c)
		c.derive(t, "the creation of a new table", "o", map[string]string{})
		c.put(t, eventItem("o", "u7", "new"))
		c.derive(t, "an insert in the new table", "o", map[string]string{"u7": "new"})
		for _, node := range c.nodes {
			var got map[string]string
			var err error
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
				out := &itemStream{}
				err = node.server.Scan(&cefaspb.ScanRequest{Table: "events"}, out)
				if got, err = pbValues(pbItems(out.items), err); err == nil && maps.Equal(got, map[string]string{"u7": "new"}) {
					break
				}
			}
			if len(got) != 1 {
				t.Errorf("%s has %d items in the new table (%v), want 1", node.id, len(got), err)
			}
		}
	})
}

// TestDropWhileANodeIsDown drops a table while the only replica of some of its items is
// down. The name must stay taken until they are gone.
func TestDropWhileANodeIsDown(t *testing.T) {
	c := newTestCluster(t, 3, 4, 1, false)
	createEvents(t, c)
	createEventViews(t, c)
	for i := range 40 {
		c.put(t, eventItem("o", fmt.Sprintf("u%d", i), "old"))
	}
	shard, _ := c.nodes[0].manager.Shard(1)
	down := c.nodes[slices.IndexFunc(c.nodes, func(n *multiRaftServerNode) bool { return n.id == shard.Voters[0] })]
	up := slices.DeleteFunc(slices.Clone(c.nodes), func(n *multiRaftServerNode) bool { return n == down })
	c.lead(t, 0, up[0])
	c.stop(down)
	all := c.nodes
	c.nodes = up
	c.anywhere(t, "drop events", func(n *multiRaftServerNode) error {
		_, err := n.server.DropTable(context.Background(), &cefaspb.DropTableRequest{Name: "events"})
		return err
	})
	create := func(name string) func(n *multiRaftServerNode) error {
		return func(n *multiRaftServerNode) error {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{
				Name: name, KeySchema: &cefaspb.KeySchema{Pk: "id"},
			}})
			return err
		}
	}
	for _, node := range up {
		if err := create("events")(node); err == nil || !notNow(err) {
			t.Fatalf("%s may still have old items, and %s says %v to a new table", down.id, node.id, err)
		}
	}
	c.anywhere(t, "create another table", create("others"))

	c.nodes = all
	c.start(t, down)
	createEvents(t, c)
	createEventViews(t, c)
	c.put(t, eventItem("o", "u7", "new"))
	c.derive(t, "the creation of a new table", "o", map[string]string{"u7": "new"})
	var got map[string]string
	c.anywhere(t, "scan", func(n *multiRaftServerNode) (err error) {
		out := &itemStream{}
		err = n.server.Scan(&cefaspb.ScanRequest{Table: "events"}, out)
		got, err = pbValues(pbItems(out.items), err)
		return err
	})
	if len(got) != 1 {
		t.Errorf("the new table has %d items, want 1", len(got))
	}
}

// TestDerivedRowsMoveWithTheirItems splits a shard, and moves a range of another one.
func TestDerivedRowsMoveWithTheirItems(t *testing.T) {
	c := newTestCluster(t, 3, 3, 3, true)
	createEvents(t, c)
	createEventViews(t, c)
	want := map[string]string{}
	write := func(v string) {
		for i := range 40 {
			id := fmt.Sprintf("u%d", i)
			c.put(t, eventItem("o", id, v))
			want[id] = v
		}
	}
	write("1")
	c.derive(t, "the inserts", "o", want)
	for shard, operation := range map[uint32]string{1: "split", 2: "range_move"} {
		c.change(t, operation, shard)
		c.derive(t, "the "+operation, "o", want)
		write("after the " + operation)
		c.derive(t, "the writes after the "+operation, "o", want)
	}
}

// TestNodeStopsDuringARebuild stops a node while it fills new views. That work belongs to
// shard 0, and reads all the others.
func TestNodeStopsDuringARebuild(t *testing.T) {
	t.Parallel()
	for round := range 6 {
		c := newTestCluster(t, 1, 4, 1, false)
		node := c.nodes[0]
		createEvents(t, c)
		for i := range 40 {
			ops := make([]*cefaspb.BatchWriteOp, 25)
			for j := range ops {
				ops[j] = &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: eventItem("o", fmt.Sprintf("u%d-%d", i, j), "1")}
			}
			c.anywhere(t, "put", func(n *multiRaftServerNode) error {
				_, err := n.server.BatchWriteItem(context.Background(), &cefaspb.BatchWriteItemRequest{Table: "events", Ops: ops})
				return err
			})
		}
		createEventViews(t, c)
		time.Sleep(time.Duration(round) * 3 * time.Millisecond)
		start := time.Now()
		c.stop(node)
		if took := time.Since(start); took > 5*time.Second {
			t.Errorf("the node took %v to stop", took)
		}
	}
}

// TestDroppedViewsLeaveNothing drops the views and the index of a table that stays, and
// then the table with new ones. No shard may keep their rows: nobody would ever find or
// delete them.
func TestDroppedViewsLeaveNothing(t *testing.T) {
	c := newTestCluster(t, 3, 4, 3, false)
	for shard := range 4 {
		c.lead(t, uint32(shard), c.nodes[shard%3])
	}
	createEvents(t, c)
	createEventViews(t, c)
	want := map[string]string{}
	for i := range 40 {
		id := fmt.Sprintf("u%d", i)
		c.put(t, eventItem("o", id, "1"))
		want[id] = "1"
	}
	c.derive(t, "the inserts", "o", want)
	stored := func(name string) (keys int) {
		lower, upper := storage.PrefixTable(name)
		for _, node := range c.nodes {
			for _, sh := range node.manager.Shards() {
				it, err := sh.Storage.Iter(lower, upper)
				if err != nil {
					t.Fatal(err)
				}
				for ok := it.First(); ok; ok = it.Next() {
					keys++
				}
				_ = it.Close()
			}
		}
		return keys
	}
	empty := func(name string) {
		t.Helper()
		left := 0
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if left = stored(name); left == 0 {
				return
			}
		}
		t.Errorf("%d keys of %s are left", left, name)
	}
	for name, drop := range map[string]func(n *multiRaftServerNode) error{
		eventsView: func(n *multiRaftServerNode) error {
			_, err := n.server.DropMaterializedView(context.Background(), &cefaspb.DropMaterializedViewRequest{Name: eventsView})
			return err
		},
		eventsCount: func(n *multiRaftServerNode) error {
			_, err := n.server.Sql(context.Background(), &cefaspb.SqlRequest{Query: "DROP MATERIALIZED VIEW " + eventsCount})
			return err
		},
		eventsIndex: func(n *multiRaftServerNode) error {
			_, err := n.server.DropGlobalIndex(context.Background(), &cefaspb.DropGlobalIndexRequest{Name: eventsIndex})
			return err
		},
	} {
		if n := stored(name); n < 3*len(want) {
			t.Errorf("the nodes have %d keys of %s", n, name)
		}
		c.anywhere(t, "drop "+name, drop)
		empty(name)
	}
	for _, node := range c.nodes {
		out := &itemStream{}
		if err := node.server.Scan(&cefaspb.ScanRequest{Table: "events"}, out); err != nil || len(out.items) != len(want) {
			t.Errorf("%s has %d of %d items (%v)", node.id, len(out.items), len(want), err)
		}
	}

	createEventViews(t, c)
	c.derive(t, "the new views", "o", want)
	c.anywhere(t, "drop the table", func(n *multiRaftServerNode) error {
		_, err := n.server.DropTable(context.Background(), &cefaspb.DropTableRequest{Name: "events"})
		return err
	})
	for _, name := range []string{"events", eventsView, eventsCount, eventsIndex} {
		empty(name)
	}
}

// TestOldNodesMayStillSendRows: before all nodes run this version, the others send the rows
// of views and indexes to the node that they think keeps them. If that failed, so would the
// write of their client.
func TestOldNodesMayStillSendRows(t *testing.T) {
	c := newTestCluster(t, 1, 2, 1, false)
	createEvents(t, c)
	createEventViews(t, c)
	c.put(t, eventItem("o", "u1", "1"))
	node, ctx := c.nodes[0].server, context.Background()
	ops := []*cefaspb.BatchWriteOp{{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: eventItem("o", "u2", "2")}}
	_, err1 := node.BatchWriteMV(ctx, &cefaspb.BatchWriteMVRequest{View: eventsView, Ops: ops})
	_, err2 := node.AtomicUpdateMV(ctx, &cefaspb.AtomicUpdateMVRequest{View: eventsCount, Key: pbItem{"owner": pbString("o")}})
	_, err3 := node.BatchWriteGI(ctx, &cefaspb.BatchWriteGIRequest{Index: eventsIndex, Ops: ops})
	if err := errors.Join(err1, err2, err3); err != nil {
		t.Error(err)
	}
	c.derive(t, "the rows from an old node", "o", map[string]string{"u1": "1"})
}
