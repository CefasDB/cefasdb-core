package server_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// startLoading starts a node again. Its store of shard 0 lacks rows, as after a crash while a
// snapshot replaced them, until whole runs. So the node does not know the catalog.
func (c *testCluster) startLoading(t *testing.T, n *multiRaftServerNode) (whole func()) {
	t.Helper()
	c.stop(n)
	n.loads = true
	c.start(t, n)
	n.loads = false
	shard0, _ := n.manager.Shard(0)
	return sync.OnceFunc(func() {
		if err := shard0.Storage.StoreReplaced(); err != nil {
			t.Error(err)
		}
	})
}

// remoteShard returns a shard without a replica on one node, which asks two others for its
// rows, one of them first.
func (c *testCluster) remoteShard(t *testing.T) (shard uint32, asks, first, second *multiRaftServerNode) {
	t.Helper()
	asks = c.nodes[0]
	for _, sh := range asks.manager.Placement().Shards[1:] {
		if slices.Contains(sh.Voters, asks.id) {
			continue
		}
		for _, n := range c.nodes[1:] {
			if n.id == sh.LeaderHint {
				first = n
			} else {
				second = n
			}
		}
		return sh.ID, asks, first, second
	}
	t.Fatalf("%s has a replica of every shard", asks.id)
	return 0, nil, nil, nil
}

func eventsOf(t *testing.T, c *testCluster, owner string, n int) map[string]string {
	t.Helper()
	want := map[string]string{}
	for i := range n {
		id := fmt.Sprintf("b%d", i)
		c.put(t, eventItem(owner, id, "1"))
		want[id] = "1"
	}
	return want
}

// TestOthersDoNotWaitForANode: a node waits for its catalog. Another one that needs rows which
// that one has gets them from the next replica, and learns at once what version it runs.
func TestOthersDoNotWaitForANode(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 4, 2, false)
	createEvents(t, c)
	createEventViews(t, c)
	want := eventsOf(t, c, "o", 40)
	c.derive(t, "the writes", "o", want)
	shard, asks, loads, other := c.remoteShard(t)
	whole := c.startLoading(t, loads)
	defer whole()
	c.lead(t, 0, other)

	reads := map[string]func(ctx context.Context, out *itemStream) error{
		"a scan": func(_ context.Context, out *itemStream) error {
			return asks.server.Scan(&cefaspb.ScanRequest{Table: "events"}, out)
		},
		"a scan of the view": func(_ context.Context, out *itemStream) error {
			return asks.server.Scan(&cefaspb.ScanRequest{Table: eventsView}, out)
		},
		"a query of the view": func(_ context.Context, out *itemStream) error {
			return asks.server.Query(&cefaspb.QueryRequest{Table: eventsView, PkValue: pbString("o")}, out)
		},
		"a query of the index": func(_ context.Context, out *itemStream) error {
			return asks.server.Query(&cefaspb.QueryRequest{Table: "events", IndexName: eventsIndex, PkValue: pbString("o")}, out)
		},
		"a statement": func(ctx context.Context, out *itemStream) error {
			resp, err := asks.server.Sql(ctx, &cefaspb.SqlRequest{Query: "SELECT * FROM " + eventsView + " WHERE owner = 'o'"})
			out.items = resp.GetRows()
			return err
		},
	}
	for what, read := range reads {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		out := &itemStream{ctx: ctx}
		if err := read(ctx, out); err != nil || len(out.items) != len(want) {
			t.Errorf("%s on %s finds %d rows, %v; %s has the other %d rows, too", what, asks.id, len(out.items), err, other.id, len(want)-len(out.items))
		}
		cancel()
	}

	// What a node says to the others if it cannot know better soon.
	ctx := context.Background()
	for what, err := range map[string]error{
		"ReadPart": func() error {
			_, err := loads.server.ReadPart(ctx, &cefaspb.ReadPartRequest{ShardId: shard, Table: eventsView, Limit: 1})
			return err
		}(),
		"ScanShard":  loads.server.ScanShard(&cefaspb.ScanShardRequest{Table: "events"}, &itemStream{}),
		"QueryIndex": loads.server.QueryIndex(&cefaspb.QueryIndexRequest{Table: "events", IndexName: "i", ShardId: &shard}, &candidateStream{}),
	} {
		if status.Code(err) != codes.Aborted {
			t.Errorf("%s on %s: %v; the caller would not try again if no other node has the rows", what, loads.id, err)
		}
	}

	// The next table has ordered keys only if every node says that it is upgraded.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		answers := other.manager.EachPeer(ctx, func(ctx context.Context, peer *grpc.ClientConn) error {
			_, err := cefaspb.NewReplicaClient(peer).ChangePart(ctx, &cefaspb.ChangePartRequest{})
			return err
		})
		cancel()
		if err := answers[loads.id]; err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("%s does not say what version it runs: %v", loads.id, err)
		}
	}
	shard0, _ := other.manager.Shard(0)
	if err := shard0.Storage.Delete(storage.KeyUpgraded()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	created, err := other.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: "later", KeySchema: &cefaspb.KeySchema{Pk: "id", Sk: "at"}}})
	if err != nil || !created.GetDescriptor_().GetKeySchema().GetOrdered() {
		t.Errorf("a table that is created while %s loads: %v, %v; want ordered keys", loads.id, created.GetDescriptor_(), err)
	}

	whole()
	c.derive(t, "the node has its catalog", "o", want)
}

// TestChangesGiveUp: the leader of a shard waits for its catalog, and does not get it. Who
// refreshes a view, or creates a table while that shard has rows of a dropped one with the
// same name, gets an error before long.
func TestChangesGiveUp(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 2, 3, false)
	createEvents(t, c)
	createEventViews(t, c)
	want := eventsOf(t, c, "o", 5)
	again := &cefaspb.TableDescriptor{Name: "again", KeySchema: &cefaspb.KeySchema{Pk: "id"}}
	c.createTable(t, again)
	c.anywhere(t, "put", func(n *multiRaftServerNode) error {
		_, err := n.server.PutItem(context.Background(), &cefaspb.PutItemRequest{Table: "again", Item: itemKey("old")})
		return err
	})
	leader, loads := c.nodes[0], c.nodes[2]
	c.lead(t, 0, leader)
	whole := c.startLoading(t, loads)
	defer whole()
	c.lead(t, 1, loads)
	c.lead(t, 0, leader)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := leader.server.DropTable(ctx, &cefaspb.DropTableRequest{Name: "again"}); err != nil {
		t.Fatal(err)
	}
	changes := map[string]func(context.Context, *multiRaftServerNode) error{
		"the refresh": func(ctx context.Context, n *multiRaftServerNode) error { return refresh(ctx, n, eventsView) },
		"the table": func(ctx context.Context, n *multiRaftServerNode) error {
			_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: again})
			return err
		},
	}
	var all sync.WaitGroup
	for what, change := range changes {
		all.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			begin := time.Now()
			if err := change(ctx, leader); ctx.Err() != nil || status.Code(err) != codes.Unavailable {
				t.Errorf("%s ends after %s with %v; want an error before the client gives up", what, time.Since(begin), err)
			}
		})
	}
	all.Wait()
	whole()
	for what, change := range changes {
		c.anywhere(t, what, func(n *multiRaftServerNode) error { return change(context.Background(), n) })
	}
	c.derive(t, "the refresh", "o", want)
}

// TestAskedNodeIsBehind: a node knows that a view has all its rows. It has no replica of one
// shard, and the node that it asks first does not get anything any more. That one lacks rows,
// and does not know that the view is complete, or knows an earlier view with the same name.
func TestAskedNodeIsBehind(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 4, 2, false)
	createEvents(t, c)
	want := eventsOf(t, c, "o", 40)
	_, asks, behind, other := c.remoteShard(t)
	for _, sh := range other.manager.Shards() {
		if sh.HasReplica() {
			c.lead(t, sh.ID, other)
		} else {
			c.lead(t, sh.ID, asks)
		}
	}
	type hold struct {
		begins func() bool
		over   chan struct{}
	}
	var held atomic.Pointer[hold]
	for _, sh := range behind.manager.Shards() {
		if sh.HasReplica() {
			sh.Storage.OnApply(func([]pebble.KeyChange) {
				if h := held.Load(); h != nil && h.begins() {
					<-h.over
				}
			}, storage.KeyMaterializedView(eventsView), storage.KeyCatalog("last"), storage.KeyCatalogKnown())
		}
	}
	known := func(n *multiRaftServerNode, pk string) (built, complete bool) {
		v, ok := n.cat.DerivedTable(eventsView)
		return ok && v.Keys.PK == pk && v.Generation > v.Created, ok && v.Keys.PK == pk && v.Complete > 0
	}
	create := func(pk string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, err := other.server.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: &cefaspb.MaterializedViewDescriptor{
			Name: eventsView, BaseTable: "events", KeySchema: &cefaspb.KeySchema{Pk: pk, Sk: "id"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER},
		}})
		return err
	}
	for _, test := range []struct {
		pk, value string
		begins    func() bool
		create    func() error
	}{
		{"owner", "o", func() bool { building, _ := known(other, "owner"); return building }, func() error { return create("owner") }},
		{"v", "1", func() bool { return other.cat.HasTable("last") }, func() error {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := other.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: &cefaspb.TableDescriptor{Name: "last", KeySchema: &cefaspb.KeySchema{Pk: "id"}}})
			if err == nil {
				_, err = other.server.DropMaterializedView(ctx, &cefaspb.DropMaterializedViewRequest{Name: eventsView})
			}
			return errors.Join(err, create("v"))
		}},
	} {
		h := &hold{test.begins, make(chan struct{})}
		held.Store(h)
		goOn := sync.OnceFunc(func() {
			held.Store(nil)
			close(h.over)
		})
		defer goOn()
		if err := test.create(); err != nil {
			t.Fatal(err)
		}
		hears := func(n *multiRaftServerNode) {
			t.Helper()
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				if _, complete := known(n, test.pk); complete {
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("%s does not hear that the view of each %s is complete", n.id, test.pk)
				}
			}
		}
		hears(asks)
		if _, complete := known(behind, test.pk); complete {
			t.Fatalf("%s knows that the view of each %s is complete, too", behind.id, test.pk)
		}
		if got, err := valuesOf(asks, eventsView, "", test.value, cefaspb.Consistency_CONSISTENCY_EVENTUAL); err != nil || !maps.Equal(got, want) {
			t.Errorf("%s knows that the view of each %s is complete, and finds %d of the %d rows, %v", asks.id, test.pk, len(got), len(want), err)
		}
		goOn()
		hears(behind)
	}
}

// TestFirstBuildEndsDuringASplit: the first build of some views is over while a split gives
// rows to a new shard, whose log already says what the catalog was before that. That shard
// must have all the rows as well, and must not wait for a later change of the catalog.
func TestFirstBuildEndsDuringASplit(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3, 3, 3, false)
	createEvents(t, c)
	want := eventsOf(t, c, "o", 60)
	const parent, last, child = 1, 2, 3
	leader := c.nodes[0]
	c.lead(t, 0, leader)
	finish := c.startChange(t, "split", parent)
	for shard := range uint32(child + 1) {
		c.lead(t, shard, leader)
	}
	soon := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(20 * time.Second); !done(); time.Sleep(2 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: never", what)
			}
		}
	}
	store := func(shard uint32) *pebble.DB {
		sh, _ := leader.manager.Shard(shard)
		return sh.Storage
	}

	goOn := store(last).HoldRange(placement.TokenRange{})
	defer goOn()
	createEventViews(t, c)
	views := []string{eventsView, eventsCount, eventsIndex}
	complete := func() bool {
		return !slices.ContainsFunc(views, func(name string) bool {
			v, ok := leader.cat.DerivedTable(name)
			return !ok || v.Complete == 0
		})
	}
	soon("one shard has its part of every view", func() bool {
		return !slices.ContainsFunc(views, func(name string) bool {
			it, err := store(parent).Iter(storage.PrefixDerived(name))
			if err != nil {
				t.Fatal(err)
			}
			defer it.Close()
			return !it.First()
		})
	})
	if complete() {
		t.Fatal("the first build is over already")
	}

	granting, over := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(over) })
	defer release()
	var records atomic.Int32
	store(child).OnApply(func([]pebble.KeyChange) {
		if records.Add(1) == 2 { // the first one says that the new shard has nothing
			close(granting)
			<-over
		}
	}, storage.OwnershipKey)
	split := make(chan struct{})
	go func() {
		defer close(split)
		finish()
	}()
	select {
	case <-granting:
	case <-split:
		t.Fatal("the split is over already")
	}
	goOn()
	noted := func() uint64 {
		raw, err := store(last).Get(storage.KeyCatalogKnown())
		if err != nil {
			t.Fatal(err)
		}
		return binary.BigEndian.Uint64(raw)
	}
	before := noted()
	soon("the last shard has its part too", func() bool { return noted() > before })
	for until := time.Now().Add(200 * time.Millisecond); !complete() && time.Now().Before(until); {
		time.Sleep(time.Millisecond)
	}
	release()
	<-split
	soon("the first build ends", complete)
	c.derive(t, "the split", "o", want)
}
