package cluster

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
)

// voters returns the voters of a shard as its leader knows them.
func (c *raftNodes) voters(t *testing.T, shard uint32) (ids []string) {
	t.Helper()
	eventually(t, "the voters of a shard", func() error {
		i := c.leader(shard)
		if i < 0 {
			return errors.New("it has no leader")
		}
		sh, _ := c.nodes[i].Shard(shard)
		ids, _ = sh.Raft.Voters()
		slices.Sort(ids)
		return nil
	})
	return ids
}

// TestMoveReplica moves one replica of a shard to a node that has none. That node opens its
// replica only afterwards. So with one or two replicas the shard would lose its leader on
// the way, and never get one again. The same goes for three of which one is down.
func TestMoveReplica(t *testing.T) {
	for _, c := range []struct {
		replicas int
		down     bool // the node that gives its replica away
		works    bool
	}{{1, false, false}, {2, false, false}, {3, false, true}, {3, true, false}, {5, true, true}} {
		t.Run(fmt.Sprintf("%d replicas/down %v", c.replicas, c.down), func(t *testing.T) {
			t.Parallel()
			const shard = 1
			nodes := openRaftNodes(t, c.replicas+1, c.replicas+1, c.replicas)
			nodes.waitHints(t)
			sh, _ := nodes.nodes[0].Shard(shard)
			index := func(id string) int {
				return slices.IndexFunc(nodes.cfgs, func(cfg Config) bool { return cfg.SelfID == id })
			}
			leader, source := index(sh.Voters[0]), sh.Voters[len(sh.Voters)-1]
			target := slices.IndexFunc(nodes.cfgs, func(cfg Config) bool { return !slices.Contains(sh.Voters, cfg.SelfID) })
			pk := string(pkOf(t, sh.Ranges[0], 0))
			rows := newTestRows(t, "events", nodes.nodes...)
			if err := rows.write(pk, 1); err != nil {
				t.Fatal(err)
			}
			nodes.lead(t, leader, 0, shard)
			if c.down {
				nodes.stop(t, index(source))
				rows.nodes = nodes.up()
				time.Sleep(300 * time.Millisecond) // until the leader has missed it
				nodes.lead(t, leader, 0, shard)
			}
			before := nodes.voters(t, shard)
			m := nodes.nodes[leader]
			plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationMove, ShardID: shard, SourceNode: source, TargetNode: nodes.cfgs[target].SelfID, MinVoters: 1})
			if err != nil {
				t.Fatal(err)
			}
			epoch := m.RoutingEpoch()
			_, err = m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan, TimeoutMS: 3000})
			if c.works {
				if err != nil {
					t.Fatal(err)
				}
				want := slices.DeleteFunc(append(slices.Clone(before), nodes.cfgs[target].SelfID), func(id string) bool { return id == source })
				slices.Sort(want)
				if got := nodes.voters(t, shard); !slices.Equal(got, want) {
					t.Errorf("the voters are %v, want %v", got, want)
				}
				eventually(t, "the new replica has the row", func() error {
					sh, _ := nodes.nodes[target].Shard(shard)
					if sh.Storage == nil {
						return errors.New("it is not open")
					}
					_, err := sh.Storage.GetItem(rows.td.Name, rows.td.KeySchema, testRow(pk, 0))
					return err
				})
			} else {
				if !errors.Is(err, placement.ErrInvalidPlacementPlan) {
					t.Errorf("the move ends with %v, want that the plan is not valid", err)
				}
				if got := nodes.voters(t, shard); !slices.Equal(got, before) || m.RoutingEpoch() != epoch {
					t.Errorf("after a move that was refused, the voters are %v, want %v; epoch %d, want %d", got, before, m.RoutingEpoch(), epoch)
				}
			}
			time.Sleep(time.Second) // more than a leader keeps its lead without a majority
			if err := rows.write(pk, 2); err != nil {
				t.Errorf("write after the move: %v", err)
			}
			if version, err := rows.read(pk); err != nil || version != 2 {
				t.Errorf("read after the move: version %d, %v", version, err)
			}
		})
	}
}

// TestPlanRightAfterAnElection: a new leader has not heard of the other voters yet. That is
// no reason to refuse a plan.
func TestPlanRightAfterAnElection(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 2, 0)
	c.waitHints(t)
	shard := uint32(1)
	steps := []placement.PlacementPlanStep{{Action: "wait_catchup", ShardID: &shard, NodeID: "n0"}}
	for range 12 {
		from := -1
		eventually(t, "a leader", func() error {
			if from = c.leader(shard); from < 0 {
				return errors.New("there is none")
			}
			return nil
		})
		to := (from + 1) % 3
		old, _ := c.nodes[from].Shard(shard)
		sh, _ := c.nodes[to].Shard(shard)
		if old.Raft.TransferLeadership(c.cfgs[to].SelfID, c.cfgs[to].MuxAddr, time.Second) != nil {
			continue // the leader hints work against this test
		}
		for until := time.Now().Add(time.Second); !sh.Raft.IsLeader() && time.Now().Before(until); {
			runtime.Gosched()
		}
		if err := c.nodes[to].executeSteps(context.Background(), steps, 5*time.Second); errors.Is(err, placement.ErrInvalidPlacementPlan) {
			t.Fatal(err)
		}
	}
}

// TestDrainWhileTheLeadsAreApart: only the leader of a shard can change its voters. A drain
// that began all the same would take the node out of some shards, and the placement would
// still have it in all.
func TestDrainWhileTheLeadsAreApart(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 4, 3, 0)
	c.waitHints(t)
	m := c.nodes[c.leader(0)]
	drain := func() error {
		plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationDrain, NodeID: "n3", TargetNodes: []string{"n0"}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan, TimeoutMS: 1000})
		return err
	}
	all := []string{"n0", "n1", "n2", "n3"}
	epoch := m.RoutingEpoch()
	if err := drain(); !errors.Is(err, ErrOneLeader) {
		t.Errorf("the drain ends with %v, want %v", err, ErrOneLeader)
	}
	for shard := range uint32(3) {
		if got := c.voters(t, shard); !slices.Equal(got, all) {
			t.Errorf("after a drain that was refused, the voters of shard %d are %v", shard, got)
		}
	}
	if m.RoutingEpoch() != epoch {
		t.Errorf("the epoch is %d, want %d", m.RoutingEpoch(), epoch)
	}

	eventually(t, "drain", func() error {
		c.lead(t, 0, 0, 1, 2)
		m = c.nodes[0]
		if !slices.Contains(m.Placement().Shards[0].Voters, "n3") {
			return nil // an attempt that failed all the same
		}
		return drain()
	})
	for shard := range uint32(3) {
		if got := c.voters(t, shard); !slices.Equal(got, all[:3]) {
			t.Errorf("after the drain, the voters of shard %d are %v", shard, got)
		}
	}
}
