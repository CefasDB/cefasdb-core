package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
)

// TestChangesTakeTurns starts splits at the same time. Each plan is for the
// placement of that moment, so most of them are refused, but what one of them
// changes stays.
func TestChangesTakeTurns(t *testing.T) {
	m := openShards(t, 8)
	var mu sync.Mutex
	children := map[uint32]uint32{} // by parent
	var clients sync.WaitGroup
	for shard := range uint32(8) {
		clients.Go(func() {
			for {
				child, err := applySplit(m, shard)
				if errors.Is(err, placement.ErrInvalidPlacementPlan) || errors.Is(err, ErrStaleRoute) {
					continue
				}
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				children[shard] = child
				mu.Unlock()
				if _, err := m.FinalizeSplit(context.Background(), SplitFinalizeRequest{ParentShardID: shard, ChildShardID: child}); err != nil {
					t.Error(err)
				}
				return
			}
		})
	}
	clients.Wait()
	cat := m.Placement()
	if len(children) != 8 || len(cat.Shards) != 16 {
		t.Fatalf("%d splits, %d shards", len(children), len(cat.Shards))
	}
	for parent, child := range children {
		a, b := cat.Shards[parent], cat.Shards[child]
		if a.State != placement.ShardStateActive || b.State != placement.ShardStateActive || a.Ranges[0].End != b.Ranges[0].Start || b.Fence == 0 {
			t.Errorf("the split of shard %d into %d is lost: %+v, %+v", parent, child, a, b)
		}
	}
}

// TestPlanWithoutFences applies a plan that came from a client that does not know
// the fences of the shards.
func TestPlanWithoutFences(t *testing.T) {
	m := openShards(t, 2)
	child, err := applySplit(m, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.FinalizeSplit(context.Background(), SplitFinalizeRequest{ParentShardID: 1, ChildShardID: child}); err != nil {
		t.Fatal(err)
	}
	fence := m.Placement().Shards[child].Fence
	plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: child})
	if err != nil {
		t.Fatal(err)
	}
	for _, cat := range []*placement.PlacementCatalog{&plan.Before, &plan.After} {
		for i := range cat.Shards {
			cat.Shards[i].Fence = 0
		}
	}
	for _, want := range []string{"ok", "already_applied"} {
		result, err := m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan})
		if err != nil || result.Steps[0].Status != want {
			t.Fatalf("result %+v, error %v, want status %q", result.Steps, err, want)
		}
	}
	if got := m.Placement().Shards; got[child].Fence != fence || fence == 0 || got[child+1].Fence != 0 {
		t.Fatalf("fences %d and %d, want %d and 0", got[child].Fence, got[child+1].Fence, fence)
	}
}

// TestCloseDuringAHandover closes a manager while it moves rows, and while another
// change waits for its turn.
func TestCloseDuringAHandover(t *testing.T) {
	for _, step := range []string{phaseCopying, "held", phaseVerified, "granted", phaseCleanup} {
		t.Run(step, func(t *testing.T) {
			m := openShards(t, 2)
			rows := newTestRows(t, "events", m)
			rows.change(t, 1)
			child, err := applySplit(m, 1)
			if err != nil {
				t.Fatal(err)
			}
			reached := make(chan struct{})
			m.testStep = func(at string) error {
				if at == step {
					close(reached)
					<-m.ctx.Done()
				}
				return nil
			}
			running, waiting := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := m.FinalizeSplit(context.Background(), SplitFinalizeRequest{ParentShardID: 1, ChildShardID: child})
				running <- err
			}()
			<-reached
			// The other change has its plan, and waits for its turn. To make the plan it reads a store, so it must
			// have done so before the manager closes: on a slow computer the plan came after that, and a store that
			// is closed panics.
			plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 0})
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				_, err := m.ApplyPlacement(context.Background(), placement.PlacementApplyRequest{Plan: plan})
				waiting <- err
			}()
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
			for _, change := range []struct {
				what  string
				ended chan error
				may   bool // come to its end: Close waits for the change that is running, and the last step has no other
			}{{"the change that was running", running, step == phaseCleanup}, {"the change that waited", waiting, false}} {
				select {
				case err := <-change.ended:
					if err == nil && !change.may {
						t.Errorf("%s succeeds on a closed manager", change.what)
					}
				case <-time.After(10 * time.Second):
					t.Fatalf("%s does not end", change.what)
				}
			}

			again, err := Open(context.Background(), m.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer again.Close()
			rows.nodes = []*Manager{again}
			if _, err := again.FinalizeSplit(context.Background(), SplitFinalizeRequest{ParentShardID: 1, ChildShardID: child}); err != nil {
				t.Fatal(err)
			}
			rows.check(t, "after the restart")
			rows.checkStores(t, "after the restart")
		})
	}
}

// TestOnlyTheLeaderChangesThePlacement asks each other node.
func TestOnlyTheLeaderChangesThePlacement(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 2, 0)
	c.waitHints(t)
	c.lead(t, 0, 0, 1)
	child, err := applySplit(c.nodes[0], 1)
	if err != nil {
		t.Fatal(err)
	}
	c.waitEpoch(t, c.nodes[0].RoutingEpoch())
	for _, m := range c.nodes[1:] {
		_, planErr := applySplit(m, 0)
		_, finalizeErr := m.FinalizeSplit(context.Background(), SplitFinalizeRequest{ParentShardID: 1, ChildShardID: child})
		_, rollbackErr := m.RollbackSplit(context.Background(), SplitRollbackRequest{ParentShardID: 1, ChildShardID: child})
		for what, err := range map[string]error{"apply": planErr, "finalize": finalizeErr, "roll back": rollbackErr} {
			// The client can go on to the leader: that is what this kind of error is for.
			var notLeader *pebble.NotLeaderError
			if !errors.As(err, &notLeader) {
				t.Errorf("%s: %s: error %v", m.cfg.SelfID, what, err)
			}
		}
	}
	if got := c.nodes[0].Placement(); len(got.Shards) != 3 || got.Shards[child].State != placement.ShardStateCreating {
		t.Fatalf("shards %+v", got.Shards)
	}
}

// TestVoterChangesKeepTheEpochsInStep changes the voters of a shard on a node that
// leads it, but not shard 0. It must still follow the placements that come after.
func TestVoterChangesKeepTheEpochsInStep(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 2, 0)
	c.waitHints(t)
	leader := c.leader(1)
	if leader == c.leader(0) {
		t.Fatal("one node leads both shards")
	}
	m := c.nodes[leader]
	other := "n2"
	if m.cfg.SelfID == other {
		other = "n0"
	}
	voters := func(m *Manager) []string {
		sh, _ := m.Shard(1)
		return sh.Voters
	}
	epoch := m.RoutingEpoch()
	for round := range 2 {
		if err := m.RemoveShardServer(1, other, 5*time.Second); err != nil {
			t.Fatal(err)
		}
		if got := voters(m); slices.Contains(got, other) || len(got) != 2 {
			t.Fatalf("round %d: voters %v without %s", round, got, other)
		}
		if err := m.AddShardVoter(1, other, c.cfgs[0].Peers[other], 5*time.Second); err != nil {
			t.Fatal(err)
		}
		if got := voters(m); !slices.Contains(got, other) || len(got) != 3 {
			t.Fatalf("round %d: voters %v with %s", round, got, other)
		}
	}
	if got := m.RoutingEpoch(); got != epoch {
		t.Fatalf("epoch %d, want %d: nobody published a placement", got, epoch)
	}

	// On the leader of both, the change reaches all nodes.
	c.lead(t, 0, 0, 1)
	if err := c.nodes[0].RemoveShardServer(1, "n2", 5*time.Second); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the voters on each node", func() error {
		for _, m := range c.nodes {
			if got := voters(m); !slices.Equal(got, []string{"n0", "n1"}) || m.RoutingEpoch() != epoch+1 {
				return fmt.Errorf("%s: voters %v, epoch %d", m.cfg.SelfID, got, m.RoutingEpoch())
			}
		}
		return nil
	})
	if err := c.nodes[0].AddShardVoter(9, "n2", "x", time.Second); err == nil {
		t.Error("added a voter to a shard that does not exist")
	}
}

// TestCloseWaitsForBackgroundWork: the refresh of a view is work of the store of shard 0
// that also reads the others. None may close under it.
func TestCloseWaitsForBackgroundWork(t *testing.T) {
	m := openShards(t, 4)
	shards := m.Shards()
	ended := shards[0].Storage.Go(func(ctx context.Context) {
		<-ctx.Done()
		time.Sleep(50 * time.Millisecond) // the end of a page
		for _, sh := range shards {
			if _, err := sh.Storage.ScanTable("events", 0); err != nil {
				t.Errorf("shard %d: %v", sh.ID, err)
			}
		}
	})
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ended:
	default:
		t.Error("the work goes on after the close")
	}
}
