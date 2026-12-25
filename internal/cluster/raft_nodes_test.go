package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	craft "github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/ports"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
)

// raftNodes is a cluster of nodes n0, n1, ... on this host. Only the first one
// starts the raft groups of the first shards, as the help of -raft-bootstrap says.
type raftNodes struct {
	cfgs  []Config
	nodes []*Manager
}

func openRaftNodes(t *testing.T, count, shards, replicationFactor int) *raftNodes {
	t.Helper()
	return startRaftNodes(t, raftConfigs(t, count, shards, replicationFactor))
}

func raftConfigs(t *testing.T, count, shards, replicationFactor int) (cfgs []Config) {
	t.Helper()
	peers := make(map[string]string)
	for i := range count {
		peers[fmt.Sprintf("n%d", i)] = ports.Free(t)
	}
	for i := range count {
		cfgs = append(cfgs, Config{
			Root:              t.TempDir(),
			Shards:            shards,
			ReplicationFactor: replicationFactor,
			SelfID:            fmt.Sprintf("n%d", i),
			MuxAddr:           peers[fmt.Sprintf("n%d", i)],
			Peers:             peers,
			Bootstrap:         i == 0 || replicationFactor > 0,
			// Shorter ones make the leaders give up on a busy machine: see startMultiRaftServerNodes.
			HeartbeatMS:   500,
			ElectionMS:    1000,
			LeaderLeaseMS: 500,
			CommitMS:      10,
			ApplyTimeout:  2 * time.Second,
			LogOutput:     io.Discard,
		})
	}
	return cfgs
}

func startRaftNodes(t *testing.T, cfgs []Config) *raftNodes {
	t.Helper()
	c := &raftNodes{cfgs: cfgs, nodes: make([]*Manager, len(cfgs))}
	t.Cleanup(func() {
		var closing sync.WaitGroup
		for _, m := range c.up() {
			closing.Go(func() { _ = m.Close() })
		}
		closing.Wait()
	})
	for i := range cfgs {
		c.start(t, i)
	}
	return c
}

func (c *raftNodes) start(t *testing.T, i int) {
	t.Helper()
	m, err := Open(context.Background(), c.cfgs[i])
	if err != nil {
		t.Fatal(err)
	}
	c.nodes[i] = m
}

func (c *raftNodes) stop(t *testing.T, i int) {
	t.Helper()
	if err := c.nodes[i].Close(); err != nil {
		t.Fatal(err)
	}
	c.nodes[i] = nil
}

func (c *raftNodes) up() []*Manager {
	return slices.DeleteFunc(slices.Clone(c.nodes), func(m *Manager) bool { return m == nil })
}

// leader returns the node that leads a shard, or -1.
func (c *raftNodes) leader(shard uint32) int {
	return slices.IndexFunc(c.nodes, func(m *Manager) bool {
		if m == nil {
			return false
		}
		sh, ok := m.Shard(shard)
		return ok && sh.Raft != nil && sh.Raft.IsLeader()
	})
}

// waitHints waits until each shard has its hinted leader. An election can undo the
// work of the nodes, which only try for a while.
func (c *raftNodes) waitHints(t *testing.T) {
	t.Helper()
	eventually(t, "the hinted leaders", func() error {
		for _, m := range c.up() {
			if len(m.hintedShards(nil)) == 0 || !m.leaderHintsSatisfied(nil) {
				err := fmt.Errorf("node %s waits for them", m.cfg.SelfID)
				for _, m := range c.up() {
					err = errors.Join(err, m.ApplyLeaderHints(context.Background()))
				}
				return err
			}
		}
		return nil
	})
	time.Sleep(2 * leaderHintReconcileInterval) // the reconciliation ends
}

// lead makes a node the leader of some shards.
func (c *raftNodes) lead(t *testing.T, node int, shards ...uint32) {
	t.Helper()
	for _, shard := range shards {
		eventually(t, fmt.Sprintf("n%d leads shard %d", node, shard), func() error {
			now := c.leader(shard)
			if now == node {
				return nil
			}
			if now >= 0 {
				sh, _ := c.nodes[now].Shard(shard)
				_ = sh.Raft.TransferLeadership(c.cfgs[node].SelfID, c.cfgs[node].MuxAddr, time.Second)
			}
			return fmt.Errorf("the leader is n%d", now)
		})
	}
}

// waitEpoch waits until every node uses a placement at least as new.
func (c *raftNodes) waitEpoch(t *testing.T, epoch uint64) {
	t.Helper()
	eventually(t, fmt.Sprintf("epoch %d", epoch), func() error {
		for _, m := range c.up() {
			if got := m.RoutingEpoch(); got < epoch {
				return fmt.Errorf("node %s has epoch %d", m.cfg.SelfID, got)
			}
		}
		return nil
	})
}

// onLeader runs do on the node that leads shard 0, wherever that is, until it works.
func (c *raftNodes) onLeader(t *testing.T, what string, do func(m *Manager) error) {
	t.Helper()
	eventually(t, what, func() error {
		i := c.leader(0)
		if i < 0 {
			return errors.New("shard 0 has no leader")
		}
		return do(c.nodes[i])
	})
}

// startChange starts to move rows from a shard on the first node, which leads both that
// shard and shard 0. On a busy machine it can lose a lead at any time.
func (c *raftNodes) startChange(t *testing.T, mv mover, from uint32) (to uint32) {
	t.Helper()
	m := c.nodes[0]
	shards := len(m.Placement().Shards)
	eventually(t, "start", func() (err error) {
		c.lead(t, 0, 0, from)
		if now := len(m.Placement().Shards); now > shards { // an attempt that failed all the same
			to = uint32(now - 1)
			return nil
		}
		_, to, err = mv.tryStart(m, from)
		return err
	})
	return to
}

// TestMoveOnACluster moves rows between shards that start with different leaders.
// Nobody transfers a lead by hand.
func TestMoveOnACluster(t *testing.T) {
	for _, mv := range movers() {
		t.Run(mv.name, func(t *testing.T) {
			t.Parallel()
			c := openRaftNodes(t, 3, 2, 0)
			c.waitHints(t)
			if a, b := c.leader(0), c.leader(1); a == b {
				t.Fatalf("n%d leads both shards", a)
			}
			rows := newTestRows(t, "events", c.nodes...)
			rows.change(t, 1)
			var from, to uint32 = 1, 0
			runTraffic(t, rows, func() {
				c.onLeader(t, "start", func(m *Manager) (err error) {
					_, to, err = mv.tryStart(m, from)
					return err
				})
				var result moverResult
				c.onLeader(t, "finalize", func(m *Manager) (err error) {
					result, err = mv.finalize(m, from, to, 0)
					return err
				})
				if result.phase != phaseDone || !result.verification.Verified {
					t.Errorf("result %+v", result)
				}
				epoch := c.nodes[c.leader(0)].RoutingEpoch()
				c.waitEpoch(t, epoch)
			})
			rows.checkStores(t, "after the move")
			for i, m := range c.nodes {
				if sh, ok := m.Shard(to); !ok || !sh.HasReplica() || sh.State != placement.ShardStateActive {
					t.Errorf("node %d has the new shard as %+v", i, sh)
				}
			}
			eventually(t, "the leads go back", func() error {
				for i, m := range c.nodes {
					if !m.leaderHintsSatisfied(nil) {
						return fmt.Errorf("node %d waits for the hinted leaders", i)
					}
				}
				return nil
			})
		})
	}
}

// TestPlanFromAnotherNode applies the first plan of a cluster, which another node than the leader
// has made. Until then each node has a placement of its own, with the second in which it started
// and only its own capacity.
func TestPlanFromAnotherNode(t *testing.T) {
	t.Parallel()
	cfgs := raftConfigs(t, 2, 2, 2)
	for i := range cfgs {
		cfgs[i].NodeCapacity = placement.NodeCapacity{Weight: i + 2, Zone: cfgs[i].SelfID}
	}
	c := &raftNodes{cfgs: cfgs, nodes: make([]*Manager, len(cfgs))}
	t.Cleanup(func() {
		for _, m := range c.up() {
			_ = m.Close()
		}
	})
	c.start(t, 0)
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second)))
	c.start(t, 1)
	c.lead(t, 0, 0, 1)
	before := c.nodes[0].Placement()
	plan, err := c.nodes[1].PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"ok", "already_applied"} {
		result, err := c.nodes[0].ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan, ExpectedEpoch: plan.BeforeEpoch})
		if err != nil {
			t.Fatal(err)
		}
		if got := result.Steps[0].Status; got != want {
			t.Errorf("the plan is %q, want %q", got, want)
		}
	}
	after := c.nodes[0].Placement()
	if !maps.EqualFunc(before.Nodes, after.Nodes, func(a, b placement.NodeDescriptor) bool { return reflect.DeepEqual(a, b) }) {
		t.Errorf("the leader knew the nodes %+v, and now %+v", before.Nodes, after.Nodes)
	}
	c.waitEpoch(t, after.Epoch)
	if got := c.nodes[1].Placement(); !samePlacement(got, after) {
		t.Errorf("n1 has the placement %+v, want %+v", got, after)
	}
}

// TestDrain takes a node out of the cluster while clients use the others. It must not
// answer from its old rows then.
func TestDrain(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 1, 0)
	c.lead(t, 0, 0)
	rows := newTestRows(t, "events", c.nodes[0], c.nodes[2])
	rows.change(t, 1)
	drained := func(do func(*Shard) error) error {
		return c.nodes[1].Route(context.Background(), []byte("row-1"), do)
	}
	eventually(t, "a read on the node", func() error {
		return drained(func(sh *Shard) error {
			_, err := sh.Storage.GetItem(rows.td.Name, rows.td.KeySchema, testRow("row-1", 0))
			return err
		})
	})
	runTraffic(t, rows, func() {
		c.onLeader(t, "drain", func(m *Manager) error {
			plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationDrain, NodeID: "n1", TargetNodes: []string{"n2"}, MinVoters: 2})
			if err != nil {
				return err
			}
			_, err = m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan})
			return err
		})
	})
	rows.change(t, 2)
	rows.check(t, "after the drain")
	eventually(t, "the drained node has no replica", func() error {
		if err := drained(func(*Shard) error { return nil }); !errors.Is(err, ErrNoLocalReplica) {
			return fmt.Errorf("error %v", err)
		}
		return nil
	})
	if voters := c.nodes[0].Shards()[0].Voters; !slices.Equal(voters, []string{"n0", "n2"}) {
		t.Errorf("the voters are %v", voters)
	}
}

// TestNewShardWithoutTheFirstNode splits a shard into one that has no replica on the
// node that started the cluster.
func TestNewShardWithoutTheFirstNode(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 2, 0)
	c.waitHints(t)
	rows := newTestRows(t, "events", c.nodes...)
	rows.change(t, 1)
	c.onLeader(t, "start", func(m *Manager) error {
		plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 1, TargetVoters: []string{"n1", "n2"}})
		if err != nil {
			return err
		}
		_, err = m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan})
		return err
	})
	c.onLeader(t, "finalize", func(m *Manager) error {
		_, err := movers()[0].finalize(m, 1, 2, 0)
		return err
	})
	c.waitEpoch(t, c.nodes[c.leader(0)].RoutingEpoch())
	if sh, _ := c.nodes[0].Shard(2); sh.Storage != nil {
		t.Fatal("n0 has a replica of the new shard")
	}
	child, _ := c.nodes[0].Shard(2)
	err := c.nodes[0].Route(context.Background(), pkOf(t, child.Ranges[0], 0), func(*Shard) error { return nil })
	if !errors.Is(err, ErrNoLocalReplica) {
		t.Fatalf("n0 routes to the new shard: error %v", err)
	}
	rows.nodes, rows.partial = c.nodes[1:], c.nodes[:1]
	rows.check(t, "after the split")
	rows.checkStores(t, "after the split")
}

// TestLeadersGatherWithoutAVoteEverywhere splits a shard that has no replica on the
// leader of shard 0.
func TestLeadersGatherWithoutAVoteEverywhere(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 5, 3, 3)
	c.waitHints(t)
	source, _ := c.nodes[0].Shard(1)
	outside := slices.IndexFunc(c.cfgs, func(cfg Config) bool { return !slices.Contains(source.Voters, cfg.SelfID) })
	c.lead(t, outside, 0)
	pk := string(pkOf(t, source.Ranges[0], 0))
	rows := newTestRows(t, "events", c.nodes...)
	if err := rows.write(pk, 1); err != nil {
		t.Fatal(err)
	}
	var to uint32
	c.onLeader(t, "start", func(m *Manager) (err error) {
		_, to, err = movers()[0].tryStart(m, 1)
		return err
	})
	// The node that has no replica may still lead shard 0 now.
	_, err := movers()[0].finalize(c.nodes[outside], 1, to, 0)
	if !errors.Is(err, pebble.ErrNotLeader) && !errors.Is(err, craft.ErrNotLeader) && !errors.Is(err, ErrLeadsApart) {
		t.Errorf("the client cannot know that another node will do it: %v", err)
	}
	c.onLeader(t, "finalize", func(m *Manager) error {
		_, err := movers()[0].finalize(m, 1, to, 0)
		return err
	})
	if got, err := rows.read(pk); err != nil || got != 1 {
		t.Fatalf("version %d after the split, error %v, want 1", got, err)
	}
	if err := rows.write(pk, 2); err != nil {
		t.Fatal(err)
	}
}

// TestLeadersGatherAroundADeadNode splits a shard when the first node that could move
// the rows is down. The leader of shard 0 finds that out, and tries the next one.
func TestLeadersGatherAroundADeadNode(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 5, 3, 3)
	c.waitHints(t)
	source, _ := c.nodes[0].Shard(1)
	index := func(id string) int {
		return slices.IndexFunc(c.cfgs, func(cfg Config) bool { return cfg.SelfID == id })
	}
	var outside []string
	for _, cfg := range c.cfgs {
		if !slices.Contains(source.Voters, cfg.SelfID) {
			outside = append(outside, cfg.SelfID)
		}
	}
	leader, dead, alive := source.Voters[0], source.Voters[1], source.Voters[2]
	rows := newTestRows(t, "events", c.nodes...)
	pk := string(pkOf(t, source.Ranges[0], 0))
	if err := rows.write(pk, 1); err != nil {
		t.Fatal(err)
	}
	c.lead(t, index(outside[0]), 0)
	c.lead(t, index(leader), 1)
	c.stop(t, index(dead))
	rows.nodes = c.up()
	c.onLeader(t, "start", func(m *Manager) error {
		// The leader of the old shard gets no replica of the new one, so it cannot
		// move the rows either.
		plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 1, TargetVoters: []string{dead, alive, outside[1]}})
		if err != nil {
			return err
		}
		_, err = m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan})
		return err
	})
	c.onLeader(t, "finalize", func(m *Manager) error {
		_, err := movers()[0].finalize(m, 1, 3, 0)
		return err
	})
	if got, err := rows.read(pk); err != nil || got != 1 {
		t.Fatalf("version %d after the split, error %v, want 1", got, err)
	}
	if err := rows.write(pk, 2); err != nil {
		t.Fatal(err)
	}
}

// TestHandoverLosesALead takes the lead of one of the three shards away from the
// node that moves rows, at each step, while clients write. Whatever that attempt
// ends with, no confirmed write is lost, and another one finishes the move.
func TestHandoverLosesALead(t *testing.T) {
	for s, step := range []string{phaseCopying, "held", phaseCopied, phaseVerified, phasePublishing, "granted", "sealed", phasePublished, phaseCleanup} {
		for i, mv := range movers() {
			for lost := range uint32(3) {
				if !random.Case(s+i+int(lost), 6) {
					continue
				}
				t.Run(fmt.Sprintf("%s/%s/shard %d", step, mv.name, lost), func(t *testing.T) {
					t.Parallel()
					c := openRaftNodes(t, 3, 2, 0)
					c.waitHints(t)
					c.lead(t, 0, 0, 1)
					rows := newTestRows(t, "events", c.nodes...)
					runTraffic(t, rows, func() {
						to := c.startChange(t, mv, 1)
						c.waitEpoch(t, c.nodes[0].RoutingEpoch())
						c.lead(t, 0, to)
						c.nodes[0].testStep = func(at string) error {
							if at == step {
								c.nodes[0].testStep = nil
								c.lead(t, 1, []uint32{0, 1, to}[lost])
							}
							return nil
						}
						_, err := mv.finalize(c.nodes[0], 1, to, 0)
						t.Logf("the attempt ends with the error %v", err)
						if err != nil && strings.Contains(err.Error(), "verification failed") {
							t.Error("that is not a copy with other rows")
						}
						c.onLeader(t, "finalize", func(m *Manager) error {
							_, err := mv.finalize(m, 1, to, 0)
							return err
						})
					})
					rows.checkStores(t, "at the end")
				})
			}
		}
	}
}

// TestHandoverNodeDies closes the node that moves rows at each step. Another one
// takes over, and the first one comes back.
func TestHandoverNodeDies(t *testing.T) {
	for i, step := range []string{phaseCopying, "held", phaseCopied, phaseVerified, phasePublishing, "granted", "sealed", phasePublished, phaseCleanup} {
		mv := movers()[i%2]
		t.Run(step+"/"+mv.name, func(t *testing.T) {
			t.Parallel()
			c := openRaftNodes(t, 3, 2, 0)
			c.waitHints(t)
			c.lead(t, 0, 0, 1)
			rows := newTestRows(t, "events", c.nodes...)
			rows.change(t, 1)
			to := c.startChange(t, mv, 1)
			c.lead(t, 0, to)
			c.nodes[0].testStep = func(at string) error {
				if at == step {
					return errors.New("the node dies")
				}
				return nil
			}
			if _, err := mv.finalize(c.nodes[0], 1, to, 0); err == nil {
				t.Fatal("the first attempt does not stop")
			}
			c.stop(t, 0)
			rows.nodes = c.up()
			rows.change(t, 2)
			rows.check(t, "without the first node")
			c.onLeader(t, "finalize", func(m *Manager) error {
				_, err := mv.finalize(m, 1, to, 0)
				return err
			})
			rows.change(t, 3)
			rows.check(t, "after the move")
			c.start(t, 0)
			rows.nodes = c.nodes
			c.waitEpoch(t, c.nodes[1].RoutingEpoch())
			rows.check(t, "with the first node again")
			rows.checkStores(t, "with the first node again")
		})
	}
}

// TestDropAfterTheSealOnAnotherNode: the node that moves the rows stops right after the old
// shard has given them away. The one that leads the shards then does not know that, when it
// drops the table and creates it again.
func TestDropAfterTheSealOnAnotherNode(t *testing.T) {
	for _, mv := range movers() {
		t.Run(mv.name, func(t *testing.T) {
			t.Parallel()
			c := openRaftNodes(t, 3, 2, 0)
			c.waitHints(t)
			rows := newTestRows(t, "events", c.nodes...)
			rows.change(t, 1)
			to := c.startChange(t, mv, 1)
			stop := errors.New("stopped by the test")
			c.nodes[0].testStep = func(step string) error {
				if step == "sealed" {
					return stop
				}
				return nil
			}
			eventually(t, "the seal", func() error {
				c.lead(t, 0, 0, 1)
				if _, err := mv.finalize(c.nodes[0], 1, to, 0); !errors.Is(err, stop) {
					return err
				}
				return nil
			})
			c.stop(t, 0)
			next := c.nodes[1]
			rows.nodes = c.nodes[1:]
			c.lead(t, 1, 0, 1, to)
			before := next.RoutingEpoch()
			eventually(t, "the record of the old shard", func() error {
				if sh, _ := next.Shard(1); sh.Storage.Ownership().Epoch() <= before {
					return errors.New("not yet")
				}
				return nil
			})
			eventually(t, "the new table", func() error { // with one node down, the other two can lose a lead on a slow computer
				c.lead(t, 1, 0, 1, to)
				return rows.recreate(next)
			})
			rows.check(t, "after the new table")
			rows.change(t, 2)
			rows.check(t, "after more writes")
			c.onLeader(t, "finish the change", func(m *Manager) error {
				_, err := mv.finalize(m, 1, to, 0)
				return err
			})
			rows.check(t, "after the end of the change")
			rows.checkStores(t, "after the end of the change")
		})
	}
}

// TestShard0Behind serves requests on a node whose replica of shard 0 gets nothing
// any more, so it hears of a move only from the shard that gives the rows away.
func TestShard0Behind(t *testing.T) {
	for _, mv := range movers() {
		t.Run(mv.name, func(t *testing.T) {
			t.Parallel()
			c := openRaftNodes(t, 3, 2, 0)
			c.waitHints(t)
			rows := newTestRows(t, "events", c.nodes...)
			rows.change(t, 1)
			shard0, _ := c.nodes[2].Shard(0)
			c.lead(t, 0, 0, 1)
			if err := shard0.Raft.Close(); err != nil {
				t.Fatal(err)
			}
			to := c.startChange(t, mv, 1)
			if _, err := mv.finalize(c.nodes[0], 1, to, 0); err != nil {
				t.Fatal(err)
			}
			rows.nodes = c.nodes[:2]
			rows.change(t, 2)
			before := c.nodes[2].RoutingEpoch()
			want := c.nodes[0].RoutingEpoch()
			if before >= want {
				t.Fatalf("the node behind has epoch %d already", before)
			}
			// It reads its own replicas: that of shard 0 is old, the others catch up.
			placed := c.nodes[0].now.Load()
			for id, version := range rows.confirmed() {
				if owner, err := placed.owner(storage.TokenForPK([]byte(id))); err != nil {
					t.Fatal(err)
				} else if owner.ID == 0 {
					continue
				}
				eventually(t, "read "+id, func() error {
					var got int
					err := c.nodes[2].Route(context.Background(), []byte(id), func(sh *Shard) error {
						item, err := sh.Storage.GetItem(rows.td.Name, rows.td.KeySchema, testRow(id, 0))
						got = versionOf(item)
						return err
					})
					if version == 0 && err != nil || got == version {
						return nil
					}
					return fmt.Errorf("version %d, error %v, want %d", got, err, version)
				})
			}
			if got := c.nodes[2].RoutingEpoch(); got != want {
				t.Fatalf("the node behind has epoch %d, want %d", got, want)
			}
			for _, index := range []string{"", "by_kind", "all_by_kind"} {
				if got, err := rows.scan(c.nodes[2], index, true); err != nil || len(got) == 0 {
					t.Fatalf("a scan of %q returns %d rows, error %v", index, len(got), err)
				}
			}
			// It can lead the new shard, and serve writes.
			c.lead(t, 2, to)
			child, _ := c.nodes[2].Shard(to)
			pk := string(pkOf(t, child.Ranges[0], 0))
			err := c.nodes[2].Route(context.Background(), []byte(pk), func(sh *Shard) error {
				return sh.Storage.PutItemWith(rows.td, testRow(pk, 9), pebble.PutOptions{})
			})
			if err != nil {
				t.Fatalf("write through the node behind: %v", err)
			}
		})
	}
}

// TestLeadersGatherForAPhase: a node that starts again can learn a moment later that a split
// did not end, from the last entries of the log of shard 0. Then it has to look again at the
// leads that it has.
func TestLeadersGatherForAPhase(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 2, 0)
	c.waitHints(t)
	split := movers()[0]
	to := c.startChange(t, split, 1)
	c.onLeader(t, "finalize", func(m *Manager) error {
		_, err := split.finalize(m, 1, to, 0)
		return err
	})
	c.waitEpoch(t, c.nodes[c.leader(0)].RoutingEpoch())
	c.waitHints(t)
	c.lead(t, 0, 0)
	c.lead(t, 1, 1)
	c.lead(t, 2, to)
	time.Sleep(500 * time.Millisecond) // until nobody looks any more

	shard0, _ := c.nodes[0].Shard(0)
	key := []byte(fmt.Sprintf("%s%d/%d", splitFinalizeStatePrefix, 1, to))
	raw, err := shard0.Storage.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	var state map[string]any
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatal(err)
	}
	if state["phase"] != phaseDone {
		t.Fatalf("the split is %v", state)
	}
	state["phase"] = phasePublishing
	if raw, err = json.Marshal(state); err != nil {
		t.Fatal(err)
	}
	if err := shard0.Storage.SetInTerm(key, raw, shard0.Raft.Term()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "one node leads the three shards", func() error {
		if a, b, d := c.leader(0), c.leader(1), c.leader(to); a < 0 || a != b || a != d {
			return fmt.Errorf("the leaders are n%d, n%d and n%d", a, b, d)
		}
		return nil
	})
}
