package replication_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/cluster"
	craft "github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/testutil/ports"
)

// operatorLog has what a node tells its operator, without the log of Raft.
type operatorLog struct {
	mu  sync.Mutex
	raw bytes.Buffer
}

func (l *operatorLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if bytes.HasPrefix(p, []byte("raft: ")) {
		l.raw.Write(p)
	}
	return len(p), nil
}

func (l *operatorLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.raw.String()
}

// TestRemoveADeadNodeFromAClosedShard: two of three nodes lack rows of shard 0, and the third one is gone for good.
// So the shard waits, and with it all that needs the catalog. The operator does what docs/upgrading.md
// says, for each shard. That must not need the catalog.
func TestRemoveADeadNodeFromAClosedShard(t *testing.T) {
	t.Parallel()
	eventually := func(done func() error) {
		t.Helper()
		if err := craft.WaitUntilForTest(done); err != nil {
			t.Fatal(err)
		}
	}
	peers, logs, nodes := map[string]string{}, map[string]*operatorLog{}, map[string]*cluster.Manager{}
	for i := range 3 {
		peers[fmt.Sprintf("n%d", i)] = ports.Free(t)
	}
	for id, addr := range peers {
		logs[id] = new(operatorLog)
		m, err := cluster.Open(context.Background(), cluster.Config{
			Root: t.TempDir(), Shards: 2, ReplicationFactor: 3, SelfID: id, MuxAddr: addr, Peers: peers, Bootstrap: true,
			HeartbeatMS: 200, ElectionMS: 400, LeaderLeaseMS: 200, CommitMS: 10, ApplyTimeout: 2 * time.Second, LogOutput: logs[id],
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		nodes[id] = m
	}
	raftOf := func(id string, shard uint32) *craft.DB {
		sh, ok := nodes[id].Shard(shard)
		if !ok || sh.Raft == nil {
			t.Fatalf("%s has no replica of shard %d", id, shard)
		}
		return sh.Raft
	}
	leaderOf := func(shard uint32) (leader string) {
		t.Helper()
		eventually(func() error {
			for id := range nodes {
				if raftOf(id, shard).IsLeader() {
					leader = id
					return nil
				}
			}
			return fmt.Errorf("shard %d has no leader", shard)
		})
		return leader
	}
	eventually(func() error { // each node has the first entries of both groups
		for shard := range uint32(2) {
			leader := raftOf(leaderOf(shard), shard)
			if err := leader.Barrier(time.Second); err != nil {
				return err
			}
			if _, answer := leader.Voters(); len(answer) < 3 {
				return fmt.Errorf("only %v follow the leader of shard %d", answer, shard)
			}
		}
		return nil
	})

	gone := ""
	for id := range nodes {
		if id != leaderOf(0) {
			gone = id
		}
	}
	if err := nodes[gone].Close(); err != nil {
		t.Fatal(err)
	}
	delete(nodes, gone)
	for id := range nodes {
		raftOf(id, 0).LosesRowsForTest()
	}
	eventually(func() error {
		for id := range nodes {
			if raftOf(id, 0).IsLeader() && strings.Contains(logs[id].String(), "It waits for ["+gone+"]") {
				return nil
			}
		}
		return errors.New("no leader says for whom shard 0 waits")
	})
	remove := func(shard uint32) {
		t.Helper()
		eventually(func() error { return nodes[leaderOf(shard)].RemoveShardServer(shard, gone, 5*time.Second) })
	}
	remove(0)
	eventually(func() error {
		for id := range nodes {
			if raftOf(id, 0).NeedsRowsForTest() {
				return fmt.Errorf("%s still waits for rows: %s", id, logs[id])
			}
		}
		return raftOf(leaderOf(0), 0).Barrier(time.Second)
	})
	remove(1)
	remove(0) // its placement has the catalog, which works again
	eventually(func() error {
		for id := range nodes {
			for shard := range uint32(2) {
				if all, _ := raftOf(id, shard).Voters(); len(all) != 2 {
					return fmt.Errorf("%s has the voters %v for shard %d", id, all, shard)
				}
			}
			if sh, _ := nodes[id].Shard(0); len(sh.Voters) != 2 {
				return fmt.Errorf("%s has the voters %v for shard 0 in its placement", id, sh.Voters)
			}
		}
		return nil
	})
}
