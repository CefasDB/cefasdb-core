package server_test

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/server"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// replicatedCluster is three nodes that all have a replica of every shard.
// Shard 0 has the catalog and no rows.
type replicatedCluster struct {
	nodes []*multiRaftServerNode
}

func newReplicatedCluster(t *testing.T, dataShards int) *replicatedCluster {
	t.Helper()
	c := &replicatedCluster{nodes: startMultiRaftServerNodes(t, 3, dataShards+1, 3)}
	for _, node := range c.nodes {
		stop := node.serveGRPC(t)
		t.Cleanup(func() {
			stop()
			_ = node.manager.Close()
		})
	}
	waitHints(t, c.nodes) // or else the nodes would move a lead once more, after the test did
	for shard := range dataShards + 1 {
		c.lead(t, uint32(shard), c.nodes[0])
	}
	return c
}

// lead makes a node the leader of a shard.
func (c *replicatedCluster) lead(t *testing.T, shard uint32, want *multiRaftServerNode) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		leader := waitShardLeader(t, c.nodes, shard)
		if leader == want {
			return
		}
		addr := want.manager.Placement().Nodes[want.id].RaftAddr
		sh, _ := leader.manager.Shard(shard)
		_ = sh.Raft.TransferLeadership(want.id, addr, 2*time.Second)
	}
	t.Fatalf("%s does not become the leader of shard %d", want.id, shard)
}

func (c *replicatedCluster) createTable(t *testing.T, td *cefaspb.TableDescriptor) {
	t.Helper()
	c.lead(t, 0, c.nodes[0]) // on a busy computer another one can have been faster
	if _, err := c.nodes[0].server.CreateTable(context.Background(), &cefaspb.CreateTableRequest{Descriptor_: td}); err != nil {
		t.Fatal(err)
	}
	for _, node := range c.nodes {
		shard0, _ := node.manager.Shard(0)
		waitCatalogTable(t, node.id, shard0.Storage, td.Name)
	}
}

func itemKey(id string) pbItem { return pbItem{"id": pbString(id)} }

// change gives half of a shard to a new one, over gRPC: the operation is "split" or
// "range_move".
func (c *replicatedCluster) change(t *testing.T, operation string, shard uint32) {
	t.Helper()
	c.startChange(t, operation, shard)()
}

// startChange is the first half of change. It returns the other one. Both follow the
// leader of shard 0 when that changes meanwhile.
func (c *replicatedCluster) startChange(t *testing.T, operation string, shard uint32) (finish func()) {
	t.Helper()
	ctx := context.Background()
	req := &cefaspb.PlanPlacementRequest{Operation: operation, ShardId: shard}
	onLeader := func(what string, do func(*multiRaftServerNode) error) {
		t.Helper()
		var err error
		for deadline := time.Now().Add(40 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if err = do(waitShardLeader(t, c.nodes, 0)); err == nil {
				return
			}
			if !notNow(err) {
				break
			}
		}
		t.Fatalf("%s: %v", what, err)
	}
	var plan *cefaspb.PlacementPlan
	onLeader("plan", func(n *multiRaftServerNode) error {
		if operation == "range_move" {
			// The middle of what the shard has.
			has := n.manager.Placement().Shards[shard].Ranges[0]
			quarter := (has.End - has.Start - 1) / 4
			start, end := has.Start+quarter, has.Start+3*quarter
			req.RangeStart, req.RangeEnd = &start, &end
		}
		got, err := n.server.PlanPlacement(ctx, req)
		plan = got.GetPlan()
		return err
	})
	applied := false
	onLeader("apply", func(n *multiRaftServerNode) error {
		_, err := n.server.ApplyPlacement(ctx, &cefaspb.ApplyPlacementRequest{Plan: plan, ExpectedEpoch: plan.GetBeforeEpoch()})
		if applied = applied || err == nil; !applied && notNow(err) {
			// The leader may have stored it all the same.
			applied = c.epoch() == plan.GetAfterEpoch()
		}
		if applied {
			return nil
		}
		return err
	})
	target := uint32(len(plan.GetAfter().GetShards()) - 1)
	return func() {
		t.Helper()
		onLeader("finish", func(n *multiRaftServerNode) (err error) {
			if operation == "split" {
				_, err = n.server.FinalizeSplit(ctx, &cefaspb.FinalizeSplitRequest{ParentShardId: shard, ChildShardId: target})
			} else {
				_, err = n.server.FinalizeRangeMove(ctx, &cefaspb.FinalizeRangeMoveRequest{SourceShardId: shard, TargetShardId: target})
			}
			return err
		})
	}
}

// epoch returns the newest one that a node knows.
func (c *replicatedCluster) epoch() (newest uint64) {
	for _, node := range c.nodes {
		newest = max(newest, node.manager.RoutingEpoch())
	}
	return newest
}

// write makes a write on the leader of the item's shard: it asks one node after
// another.
func (c *replicatedCluster) write(t *testing.T, api, owner, id, v string) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for _, node := range c.nodes {
			if err = eventWrites[api](node, owner, id, v); err == nil {
				return
			}
			if !notNow(err) {
				t.Fatalf("%s of %s on %s: %v", api, id, node.id, err)
			}
		}
	}
	t.Fatalf("no node takes the %s of %s: %v", api, id, err)
}

// strongly reads an item from the leader of its shard.
func (c *replicatedCluster) strongly(t *testing.T, id string) (v string, found bool) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for i, node := range c.nodes {
			if i%2 == 0 {
				v, found, err = readEvent(node, id, cefaspb.Consistency_CONSISTENCY_STRONG)
			} else {
				v, found, err = readEventOverHTTP(node, id, "strong")
			}
			if err == nil {
				return v, found
			}
			if !notNow(err) {
				t.Fatalf("strong read of %s on %s: %v", id, node.id, err)
			}
		}
	}
	t.Fatalf("no node reads %s strongly: %v", id, err)
	return "", false
}

// expect checks the items of an owner through every API of every node. A node may
// be behind, but not for long.
func (c *replicatedCluster) expect(t *testing.T, owner string, want map[string]string) {
	t.Helper()
	soon := func(what string, check func() error) {
		t.Helper()
		if t.Failed() {
			return
		}
		var err error
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			if err = check(); err == nil {
				return
			}
		}
		t.Errorf("%s: %v", what, err)
	}
	for _, node := range c.nodes {
		for api, list := range eventLists {
			soon(fmt.Sprintf("%s of the items of %s on %s", api, owner, node.id), func() error {
				got, err := list(node, owner)
				if err == nil && !maps.Equal(got, want) {
					err = fmt.Errorf("%d items, want %d: %v, want %v", len(got), len(want), got, want)
				}
				return err
			})
		}
		n := 0
		for id, v := range want {
			api := slices.Sorted(maps.Keys(eventReads))[n%len(eventReads)]
			n++
			soon(fmt.Sprintf("%s of %s on %s", api, id, node.id), func() error {
				got, found, err := eventReads[api](node, id)
				if err == nil && (!found || got != v) {
					err = fmt.Errorf("%q, found %v, want %q", got, found, v)
				}
				return err
			})
		}
	}
}

// TestEveryNodeAfterASplit splits a shard on one node. The others must no longer
// answer from what the shard gave away, nor take writes there.
func TestEveryNodeAfterASplit(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"split", "range_move"} {
		t.Run(operation, func(t *testing.T) {
			c := newReplicatedCluster(t, 1)
			c.createTable(t, ownedEvents)
			want := map[string]string{}
			apis := slices.Sorted(maps.Keys(eventWrites))
			for i := range 80 {
				id := fmt.Sprintf("u%d", i)
				want[id] = "before"
				api := apis[i%len(apis)]
				if api == "UpdateItem" {
					api = "PutItem"
				}
				c.write(t, api, "o", id, "before")
			}
			c.expect(t, "o", want)
			c.change(t, operation, 1)
			c.expect(t, "o", want)

			// Another node leads each shard now. The others must refuse every
			// write: a confirmed one has to take effect.
			c.lead(t, 1, c.nodes[1])
			c.lead(t, 2, c.nodes[2])
			confirmed, i := map[string]int{}, 0
			for id := range want {
				api := apis[i%len(apis)]
				i++
				before := len(confirmed)
				for deadline := time.Now().Add(20 * time.Second); len(confirmed) == before && time.Now().Before(deadline); {
					for _, node := range c.nodes {
						v := "after on " + node.id
						err := eventWrites[api](node, "o", id, v)
						if err != nil && !notNow(err) {
							t.Fatalf("%s of %s on %s: %v", api, id, node.id, err)
						}
						if err != nil {
							continue
						}
						if got, found := c.strongly(t, id); !found || got != v {
							t.Fatalf("after a confirmed %s of %s on %s: %q, found %v, want %q", api, id, node.id, got, found, v)
						}
						want[id] = v
						confirmed[node.id]++
						before = -1
					}
				}
			}
			if confirmed["n1"] == 0 || confirmed["n2"] == 0 {
				t.Fatalf("confirmed writes by node: %v", confirmed)
			}
			c.expect(t, "o", want)
		})
	}
}

// TestWritesBetweenApplyAndFinish writes to a shard that is to be split, from every
// node. Whoever leads the two shards, one node takes the write, and it has no effect
// when a node refuses it.
func TestWritesBetweenApplyAndFinish(t *testing.T) {
	t.Parallel()
	for _, operation := range []string{"split", "range_move"} {
		for leader := range 2 {
			t.Run(fmt.Sprintf("%s, node %d leads", operation, leader), func(t *testing.T) {
				c := newReplicatedCluster(t, 1)
				c.createTable(t, ownedEvents)
				c.lead(t, 1, c.nodes[leader])
				finish := c.startChange(t, operation, 1)
				want := map[string]string{}
				apis := slices.Sorted(maps.Keys(eventWrites))
				for i := range 40 {
					id := fmt.Sprintf("u%d", i)
					c.write(t, "PutItem", "o", id, "first")
					want[id] = "first"
					api, taken := apis[i%len(apis)], false
					for deadline := time.Now().Add(20 * time.Second); !taken && time.Now().Before(deadline); {
						for _, node := range c.nodes {
							v := "on " + node.id
							err := eventWrites[api](node, "o", id, v)
							if err == nil {
								want[id], taken = v, true
							} else if !notNow(err) {
								t.Fatalf("%s of %s on %s: %v", api, id, node.id, err)
							}
							if got, _ := c.strongly(t, id); got != want[id] {
								t.Fatalf("%s of %s on %s, error %v: %q, want %q", api, id, node.id, err, got, want[id])
							}
						}
					}
					if !taken {
						t.Fatalf("no node takes the %s of %s", api, id)
					}
				}
				c.expect(t, "o", want)
				finish()
				c.expect(t, "o", want)
			})
		}
	}
}

// TestSplitsUnderLoad splits shards and moves ranges, while the leads move and
// clients use every API of every node. Each client has items that only it writes,
// so it knows what a strong read must find. A few items never change: no read may
// ever miss them.
func TestSplitsUnderLoad(t *testing.T) {
	c := newReplicatedCluster(t, 2)
	c.createTable(t, ownedEvents)
	fixed := map[string]string{}
	for i := range 60 {
		id := fmt.Sprintf("fixed-%d", i)
		fixed[id] = "v-" + id
		c.write(t, "PutItem", "nobody", id, fixed[id])
	}
	c.expect(t, "nobody", fixed)

	const clients, own = 6, 12
	var writes, refused, reads, busy atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	states := make([]map[string]string, clients)
	for client := range clients {
		owner := fmt.Sprintf("c%d", client)
		state := map[string]string{} // without an entry: there is no item
		states[client] = state
		rng := rand.New(rand.NewPCG(uint64(client), 7))
		wg.Go(func() {
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				id := fmt.Sprintf("%s-%d", owner, rng.IntN(own))
				node := c.nodes[rng.IntN(len(c.nodes))]
				api, v := one(rng, eventWrites), fmt.Sprintf("%s-%d", owner, n)
				write := func() error { return eventWrites[api](node, owner, id, v) }
				if _, exists := state[id]; !exists && api == "UpdateItem" {
					v = ""
				}
				if rng.IntN(4) == 0 {
					api, v = one(rng, eventDeletes), ""
					write = func() error { return eventDeletes[api](node, id) }
				}
				err := write()
				if err != nil && !notNow(err) {
					t.Errorf("%s of %s on %s: %v", api, id, node.id, err)
					return
				}
				got, found := c.strongly(t, id)
				if err == nil {
					writes.Add(1)
					if got != v {
						t.Errorf("after a confirmed %s of %s on %s: %q, found %v, want %q", api, id, node.id, got, found, v)
						return
					}
				} else if refused.Add(1); got != v && got != state[id] {
					// A leader that loses the lead cannot tell what becomes of
					// its last writes.
					t.Errorf("after a refused %s of %s on %s (%v): %q, found %v, want %q or %q", api, id, node.id, err, got, found, state[id], v)
					return
				}
				if state[id] = got; !found {
					delete(state, id)
				}

				node = c.nodes[rng.IntN(len(c.nodes))]
				if rng.IntN(5) > 0 {
					id := one(rng, fixed)
					api := one(rng, eventReads)
					got, found, err := eventReads[api](node, id)
					if reads.Add(1); err != nil && notNow(err) {
						busy.Add(1)
					} else if err != nil || !found || got != fixed[id] {
						t.Errorf("%s of %s on %s: %q, found %v, error %v", api, id, node.id, got, found, err)
						return
					}
					continue
				}
				api = one(rng, eventLists)
				all, err := eventLists[api](node, "nobody")
				if reads.Add(1); err != nil && notNow(err) {
					busy.Add(1)
				} else if err != nil || !maps.Equal(all, fixed) {
					t.Errorf("%s on %s: %d items, error %v, want %d", api, node.id, len(all), err, len(fixed))
					return
				}
			}
		})
	}
	rng := rand.New(rand.NewPCG(3, 4))
	for round := range 5 {
		shards := len(c.nodes[0].manager.Shards())
		shard := uint32(1 + rng.IntN(shards-1))
		c.lead(t, uint32(1+rng.IntN(shards-1)), c.nodes[rng.IntN(len(c.nodes))])
		operation := []string{"split", "range_move"}[round%2]
		if sh, _ := c.nodes[0].manager.Shard(shard); len(sh.Ranges) > 1 {
			operation = "range_move" // the only one for such a shard
		}
		c.change(t, operation, shard)
		time.Sleep(200 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	t.Logf("%d confirmed writes, %d refused; %d reads, %d of them refused", writes.Load(), refused.Load(), reads.Load(), busy.Load())
	if t.Failed() {
		return
	}
	if writes.Load() < 100 || reads.Load() < 100 || busy.Load() > reads.Load()/10 {
		t.Error("too few requests went through")
	}
	c.expect(t, "nobody", fixed)
	for client, state := range states {
		c.expect(t, fmt.Sprintf("c%d", client), state)
	}
}

// one returns a random key of a map.
func one[V any](rng *rand.Rand, m map[string]V) string {
	return slices.Sorted(maps.Keys(m))[rng.IntN(len(m))]
}

// TestBatchWritesDuringSplits writes batches with rows of every shard while the
// shards split.
func TestBatchWritesDuringSplits(t *testing.T) {
	node := newSQLNode(t, 4, placement.PlacementStrategyTokenRange)
	node.mustSQL(t, "CREATE TABLE events (id S, PRIMARY KEY (id))")
	const writers, size = 4, 25
	stop := make(chan struct{})
	var batches [writers]int
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				req := &cefaspb.BatchWriteItemRequest{Table: "events"}
				for i := range size {
					req.Ops = append(req.Ops, &cefaspb.BatchWriteOp{Kind: cefaspb.BatchWriteOp_KIND_PUT, Item: itemKey(fmt.Sprintf("w%d-%d-%d", w, n, i))})
				}
				if _, err := node.grpc.BatchWriteItem(context.Background(), req); err != nil {
					t.Errorf("batch %d of writer %d: %v", n, w, err)
					return
				}
				batches[w]++
			}
		})
	}
	for round := range 5 {
		node.finishSplit(t, uint32(round%4), node.startSplit(t, uint32(round%4)))
	}
	close(stop)
	wg.Wait()
	want := 0
	for w, n := range batches {
		if n == 0 {
			t.Errorf("writer %d wrote nothing", w)
		}
		want += n * size
	}
	if got := node.mustSQL(t, "SELECT COUNT(*) FROM events ALLOW SCAN"); got.affected != want {
		t.Errorf("%d rows, want %d", got.affected, want)
	}
}

// TestSplitOfItemsThatNobodyCanPut splits a table with items that no client could put as
// they are: a counter changes only with AtomicUpdate, and a TTL must be a number.
func TestSplitOfItemsThatNobodyCanPut(t *testing.T) {
	c := newReplicatedCluster(t, 1)
	c.createTable(t, &cefaspb.TableDescriptor{
		Name: "events", KeySchema: &cefaspb.KeySchema{Pk: "id"},
		AttributeDefinitions: []*cefaspb.AttributeDefinition{{Name: "hits", Type: "COUNTER"}},
	})
	ctx := context.Background()
	anywhere := func(what string, do func(*multiRaftServerNode) error) {
		t.Helper()
		var err error
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			for _, node := range c.nodes {
				if err = do(node); err == nil {
					return
				}
				if !notNow(err) {
					t.Fatalf("%s on %s: %v", what, node.id, err)
				}
			}
		}
		t.Fatalf("%s: %v", what, err)
	}
	hit := func(id string) {
		anywhere("count", func(n *multiRaftServerNode) error {
			_, err := server.NewAtomicServer(n.server).AtomicUpdate(ctx, &cefaspb.AtomicUpdateRequest{Table: "events", Key: itemKey(id), Actions: []*cefaspb.AtomicAction{{
				Kind: cefaspb.AtomicActionKind_ATOMIC_INCR_RETURN, Attribute: "hits", Value: &cefaspb.AttributeValue{Value: &cefaspb.AttributeValue_N{N: "1"}},
			}}})
			return err
		})
	}
	const items = 20
	for i := range items {
		id := fmt.Sprintf("u%d", i)
		anywhere("put", func(n *multiRaftServerNode) error {
			_, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: "events", Item: pbItem{"id": pbString(id), "until": pbString("tomorrow")}})
			return err
		})
		hit(id)
	}
	anywhere("enable TTL", func(n *multiRaftServerNode) error {
		_, err := n.server.UpdateTimeToLive(ctx, &cefaspb.UpdateTimeToLiveRequest{TableName: "events", TimeToLiveSpecification: &cefaspb.TimeToLiveSpecification{Enabled: true, AttributeName: "until"}})
		return err
	})
	c.change(t, "split", 1)
	moved := 0
	for i := range items {
		id := fmt.Sprintf("u%d", i)
		if err := c.nodes[0].manager.Route(ctx, []byte(id), func(sh *cluster.Shard) error {
			if sh.ID == 2 {
				moved++
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		anywhere("read", func(n *multiRaftServerNode) error {
			got, err := n.server.GetItem(ctx, &cefaspb.GetItemRequest{Table: "events", Key: itemKey(id), Consistency: cefaspb.Consistency_CONSISTENCY_STRONG})
			if err == nil && (got.GetItem()["until"].GetS() != "tomorrow" || got.GetItem()["hits"].GetN() != "1") {
				err = fmt.Errorf("%s is %v", id, got.GetItem())
			}
			return err
		})
	}
	if moved == 0 || moved == items {
		t.Errorf("%d of %d items moved", moved, items)
	}
}
