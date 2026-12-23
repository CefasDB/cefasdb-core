package cluster

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestHintedLeaderIsDown starts a node while the hinted leader of a shard is down. The
// node leads that shard meanwhile, and wants to give the lead to the other one.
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
	written := 0
	put := func() error {
		leader := c.leader(shard)
		if leader < 0 {
			return fmt.Errorf("shard %d has no leader", shard)
		}
		written++
		sh, _ := c.nodes[leader].Shard(shard)
		return sh.Storage.PutItem("events", types.KeySchema{PK: "id", SK: "n"}, types.Item{
			"id": {T: types.AttrS, S: string(pk)}, "n": {T: types.AttrN, N: fmt.Sprint(written)},
		})
	}
	eventually(t, "a write", put)

	c.stop(t, down)
	c.stop(t, node)
	c.start(t, node) // it looks after the leads for some time now
	c.lead(t, node, shard)
	started := time.Now()
	slowest := time.Duration(0)
	for time.Since(started) < 5*time.Second {
		start := time.Now()
		eventually(t, "a write without the hinted leader", put)
		slowest = max(slowest, time.Since(start))
		time.Sleep(time.Millisecond)
	}
	if limit := time.Second; slowest > limit {
		t.Errorf("a write took %v, want at most %v", slowest, limit)
	}
	t.Logf("%d writes, the slowest took %v", written, slowest)

	c.start(t, down)
	eventually(t, "the hinted leader leads again", func() error {
		if now := c.leader(shard); now != down {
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
	c.lead(t, node, shard)
	for start := time.Now(); time.Since(start) < 5*leaderHintReconcileInterval; time.Sleep(5 * time.Millisecond) {
		if now := c.leader(shard); now != node {
			t.Fatalf("%v after n%d handed over its lead, the leader is n%d", time.Since(start), stopping, now)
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
