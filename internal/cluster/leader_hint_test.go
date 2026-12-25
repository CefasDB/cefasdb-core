package cluster

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	craft "github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestHintedLeaderIsDown starts a node while the hinted leader of a shard is down. The
// node leads that shard meanwhile, and wants to give the lead to the other one. It must not
// try: Raft refuses writes for as long as the other one has the time to take the lead.
func TestHintedLeaderIsDown(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 3, 3)
	c.waitHints(t)
	const node, down = 1, 2
	shards := c.nodes[node].Shards()
	i := slices.IndexFunc(shards, func(sh *Shard) bool { return sh.LeaderHint == c.cfgs[down].SelfID })
	if i < 0 {
		t.Fatal("no shard has the hinted leader")
	}
	shard, pk := shards[i].ID, pkOf(t, shards[i].Ranges[0], 0)
	written, refused := 0, 0 // by a node that leads before and after that
	put := func() error {
		leader := c.leader(shard)
		if leader < 0 {
			return fmt.Errorf("shard %d has no leader", shard)
		}
		written++
		sh, _ := c.nodes[leader].Shard(shard)
		term := sh.Raft.Term()
		err := sh.Storage.PutItem("events", types.KeySchema{PK: "id", SK: "n"}, types.Item{
			"id": {T: types.AttrS, S: string(pk)}, "n": {T: types.AttrN, N: fmt.Sprint(written)},
		})
		if errors.Is(err, craft.ErrNotLeader) && sh.Raft.IsLeader() && sh.Raft.Term() == term {
			refused++
		}
		return err
	}
	eventually(t, "a write", put)

	c.stop(t, down)
	c.stop(t, node)
	c.start(t, node) // it looks after the leads for some time now
	c.lead(t, node, shard)
	refused = 0
	for started := time.Now(); time.Since(started) < 8*leaderHintReconcileInterval; time.Sleep(time.Millisecond) {
		if eventually(t, "a write without the hinted leader", put); refused > 0 {
			t.Fatalf("%v after the node has begun to lead, it wants to give the lead away, and takes no write", time.Since(started))
		}
	}

	c.start(t, down)
	eventually(t, "the hinted leader leads again", func() error {
		if now := c.leader(shard); now != down {
			if now >= 0 && now != node { // on a slow computer the third node can have got the lead, and that one does not look after the leads
				c.lead(t, node, shard)
			}
			return fmt.Errorf("the leader is n%d", now)
		}
		return nil
	})
	eventually(t, "a write on the hinted leader", put)
}

// TestStoppingNodeGetsNoLead: a node that is about to stop hands its leads over. A node that
// has just started looks after the leads, but it must not give one back before the other
// node has stopped and started again.
func TestStoppingNodeGetsNoLead(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 3, 3, 3)
	c.waitHints(t)
	const node, stopping = 1, 2
	shards := c.nodes[node].Shards()
	i := slices.IndexFunc(shards, func(sh *Shard) bool { return sh.LeaderHint == c.cfgs[stopping].SelfID })
	if i < 0 {
		t.Fatal("no shard has the hinted leader")
	}
	shard := shards[i].ID
	c.stop(t, node)
	c.start(t, node)
	raftOf := func(node int) *craft.DB {
		sh, _ := c.nodes[node].Shard(shard)
		return sh.Raft
	}
	// keepsIt hands the lead over, and says whether the other node keeps it. An election can end that lead
	// too, if the computer is slow. Then it says nothing.
	keepsIt := func() bool {
		c.lead(t, stopping, shard)
		c.lead(t, node, shard)
		term := raftOf(node).Term()
		for start := time.Now(); time.Since(start) < 5*leaderHintReconcileInterval; time.Sleep(5 * time.Millisecond) {
			if raftOf(node).IsLeader() && raftOf(node).Term() == term {
				continue
			}
			eventually(t, "the next leader", func() error {
				if c.leader(shard) < 0 {
					return errors.New("the shard has none")
				}
				return nil
			})
			if next := raftOf(stopping); next.IsLeader() && next.Term() == term+1 && next.GaveLead(c.cfgs[node].SelfID) {
				t.Fatalf("%v after n%d handed over its lead, it has it again", time.Since(start), stopping)
			}
			return false
		}
		return true
	}
	for try := 1; !keepsIt(); try++ {
		if try == 10 {
			t.Fatal("there were elections all the time")
		}
	}
	c.stop(t, stopping)
	c.start(t, stopping)
	eventually(t, "the hinted leader leads again", func() error {
		if now := c.leader(shard); now != stopping {
			return fmt.Errorf("the leader is n%d", now)
		}
		return nil
	})
}
