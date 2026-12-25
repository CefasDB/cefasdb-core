package server_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// startAll starts all nodes at the same time. opened runs for each as soon as it is open.
func (c *testCluster) startAll(t *testing.T, opened func(n *multiRaftServerNode)) {
	t.Helper()
	open := make([]chan error, len(c.nodes))
	for i, n := range c.nodes {
		open[i] = make(chan error, 1)
		go func() {
			err := n.open()
			if err == nil {
				opened(n)
			}
			open[i] <- err
		}()
	}
	for i, n := range c.nodes {
		if err := <-open[i]; err != nil {
			t.Fatal(err)
		}
		c.serve(t, n)
	}
}

// forgetMarks makes the stores of a stopped node those of a version that applies the log
// again at each start.
func forgetMarks(t *testing.T, n *multiRaftServerNode) {
	t.Helper()
	dirs, err := filepath.Glob(filepath.Join(n.cfg.Root, "shards", "*", "state"))
	if err != nil || len(dirs) == 0 {
		t.Fatalf("the node has no stores (%v)", err)
	}
	for _, dir := range dirs {
		db, err := pebble.Open(pebble.Options{Path: dir})
		if err == nil {
			err = errors.Join(db.Raw().Delete(storage.AppliedKey, nil), db.Close())
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

// TestWritesWhileTheNodesStart stops all nodes and starts them again while clients write. A
// node that applies its log again, as the first start after an upgrade does, knows for a
// while only views that are gone. A write that another shard takes in the meantime must not
// miss those of today.
func TestWritesWhileTheNodesStart(t *testing.T) {
	t.Parallel()
	for name, again := range map[string]bool{"the stores go on": false, "the log again": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			c := newTestCluster(t, 3, 4, 3, false)
			createEvents(t, c)
			createEventViews(t, c)
			c.anywhere(t, "create another view", func(n *multiRaftServerNode) error {
				_, err := n.server.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: &cefaspb.MaterializedViewDescriptor{
					Name: "other", BaseTable: "events", KeySchema: &cefaspb.KeySchema{Pk: "v", Sk: "id"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_ON_DEMAND},
				}})
				return err
			})
			for _, view := range []string{eventsView, eventsCount} {
				c.anywhere(t, "drop "+view, func(n *multiRaftServerNode) error {
					_, err := n.server.DropMaterializedView(ctx, &cefaspb.DropMaterializedViewRequest{Name: view})
					return err
				})
			}
			c.anywhere(t, "drop "+eventsIndex, func(n *multiRaftServerNode) error {
				_, err := n.server.DropGlobalIndex(ctx, &cefaspb.DropGlobalIndexRequest{Name: eventsIndex})
				return err
			})
			for range 200 { // so the log is long
				c.anywhere(t, "refresh", func(n *multiRaftServerNode) error {
					table, err := n.cat.StartRebuild("other")
					if err != nil {
						return err
					}
					return n.cat.EndRebuild(table, 0, nil)
				})
			}
			createEventViews(t, c)

			for restart := range random.Rounds(1) {
				for _, n := range c.nodes {
					c.stop(n)
					if again {
						forgetMarks(t, n)
					}
					n.cfg.HeartbeatMS, n.cfg.ElectionMS, n.cfg.LeaderLeaseMS = 1000, 1000, 500 // so nobody leads before all are open
				}
				open := map[*multiRaftServerNode]chan struct{}{}
				for _, n := range c.nodes {
					open[n] = make(chan struct{})
				}
				var clients sync.WaitGroup
				var mu sync.Mutex
				var done atomic.Bool
				confirmed := map[string]bool{}
				for client := range 12 {
					clients.Go(func() {
						n := c.nodes[client%len(c.nodes)]
						<-open[n]
						for i := 0; !done.Load(); i++ {
							id := fmt.Sprintf("%d-%d-%d", restart, client, i)
							if _, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: "events", Item: eventItem("o", id, "1")}); err == nil {
								mu.Lock()
								confirmed[id] = true
								mu.Unlock()
							}
							time.Sleep(time.Millisecond)
						}
					})
				}
				c.startAll(t, func(n *multiRaftServerNode) {
					shard0, _ := n.manager.Shard(0)
					slowly := func([]pebble.KeyChange) { time.Sleep(2 * time.Millisecond) }
					shard0.Storage.OnApply(slowly, storage.KeyMaterializedView("other"))
					close(open[n])
				})
				for shard := range 4 {
					waitShardLeader(t, c.nodes, uint32(shard))
				}
				time.Sleep(500 * time.Millisecond)
				writes := func() int {
					mu.Lock()
					defer mu.Unlock()
					return len(confirmed)
				}
				for deadline := time.Now().Add(20 * time.Second); writes() < 100 && time.Now().Before(deadline); {
					time.Sleep(10 * time.Millisecond)
				}
				done.Store(true)
				clients.Wait()
				if writes() < 100 {
					t.Fatalf("restart %d: only %d writes", restart, writes())
				}
				for _, n := range c.nodes {
					check := func() error {
						rows := &itemStream{}
						if err := n.server.Scan(&cefaspb.ScanRequest{Table: "events"}, rows); err != nil {
							return err
						}
						want, err := pbValues(pbItems(rows.items), nil)
						if err != nil {
							return err
						}
						lost := 0
						for id := range confirmed {
							if want[id] == "" {
								lost++
							}
						}
						inView, err1 := valuesOf(n, eventsView, "", "o", cefaspb.Consistency_CONSISTENCY_EVENTUAL)
						inIndex, err2 := valuesOf(n, "events", eventsIndex, "o", cefaspb.Consistency_CONSISTENCY_EVENTUAL)
						if lost > 0 || ofOwner(n, "o", want) != nil {
							return fmt.Errorf("the table has %d rows, and lacks %d of %d; the view has %d (%v), and the index %d (%v)",
								len(want), lost, len(confirmed), len(inView), err1, len(inIndex), err2)
						}
						return nil
					}
					var err error
					for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
						if err = check(); err == nil {
							break
						}
					}
					if err != nil {
						t.Fatalf("restart %d, %s: %v", restart, n.id, err)
					}
				}
			}
		})
	}
}

// TestRebuildWaitsForALeader rebuilds a view as soon as the catalog has a leader. No other node
// has replicas of the shards that do not lead yet, so there is nobody to ask instead.
func TestRebuildWaitsForALeader(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 1, 8, 0, false)
	createEvents(t, c)
	createEventViews(t, c)
	node := c.nodes[0]
	for range 20 {
		c.stop(node)
		c.start(t, node)
		waitShardLeader(t, c.nodes, 0)
		electing := slices.ContainsFunc(node.manager.Shards(), func(sh *cluster.Shard) bool { return !sh.Raft.IsLeader() })
		if _, err := node.server.RefreshMaterializedView(context.Background(), &cefaspb.RefreshMaterializedViewRequest{Name: eventsView}); err != nil {
			t.Fatalf("a rebuild while a shard elects its leader (%t): %v", electing, err)
		}
		if electing {
			return
		}
	}
	t.Fatal("every shard has a leader before shard 0")
}
