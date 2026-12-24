package replication_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestTransferToANodeThatIsDown tries again and again to give the lead to a node that is
// down, as the leader hints do while a cluster starts. The leader must go on.
func TestTransferToANodeThatIsDown(t *testing.T) {
	nodes := startCluster(t)
	defer func() {
		for _, n := range nodes {
			n.close()
		}
	}()
	i := waitLeader(t, nodes)
	leader, down := nodes[i], nodes[(i+1)%len(nodes)]
	written := 0
	put := func() error {
		written++
		return leader.storage.PutItem("events", types.KeySchema{PK: "id"}, types.Item{"id": sAttr(fmt.Sprint(written))})
	}
	down.close()
	down.raft, down.storage = nil, nil
	for range 20 { // it lacks these
		if err := put(); err != nil {
			t.Fatal(err)
		}
	}

	stop := make(chan struct{})
	var attempts sync.WaitGroup
	attempts.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				if err := leader.raft.TransferLeadership(down.id, down.bind, time.Second); err == nil {
					t.Error("a node that is down got the lead")
					return
				}
			}
		}
	})
	slowest := time.Duration(0)
	for end := time.Now().Add(4 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		start := time.Now()
		err := put()
		for ; err != nil && time.Since(start) < 15*time.Second; err = put() {
			time.Sleep(time.Millisecond)
		}
		if err != nil {
			t.Errorf("no write for 15 s: %v", err)
			break
		}
		slowest = max(slowest, time.Since(start))
	}
	close(stop)
	attempts.Wait()
	if limit := 2 * time.Second; slowest > limit { // without the check, a write waits for a new election
		t.Errorf("a write took %v, want at most %v", slowest, limit)
	}
}
