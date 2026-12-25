package replication_test

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"

	craft "github.com/CefasDb/cefasdb/internal/replication"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// A slowLine is the network of a node that can keep what the others send for a while.
type slowLine struct {
	net.Listener
	mu sync.RWMutex // held while nothing gets through
}

type slowConn struct {
	net.Conn
	line *slowLine
}

func (c slowConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.line.mu.RLock()
	defer c.line.mu.RUnlock()
	return n, err
}

func (l *slowLine) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	return slowConn{conn, l}, err
}

func (*slowLine) Dial(to hraft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return net.DialTimeout("tcp", string(to), timeout)
}

// TestFollowerCatchesUpWhenTheWritesStop: a follower does not answer for a moment, while the
// clients write. When they stop, it must get what it lacks as fast as it takes that, and not
// one request after each Config.CommitMS.
func TestFollowerCatchesUpWhenTheWritesStop(t *testing.T) {
	const commitMS = 250
	lines := map[string]*slowLine{}
	nodes := startClusterWith(t, pebble.Options{}, func(cfg *craft.Config, _ *pebble.DB) {
		listener, err := net.Listen("tcp", cfg.BindAddr)
		if err != nil {
			t.Fatal(err)
		}
		line := &slowLine{Listener: listener}
		lines[cfg.SelfID] = line
		cfg.StreamLayer, cfg.CommitMS = line, commitMS
		cfg.HeartbeatMS, cfg.ElectionMS, cfg.LeaderLeaseMS = 1000, 1000, 500 // longer than the pause
	})
	defer func() {
		for _, n := range nodes {
			n.close()
		}
	}()
	i := waitLeader(t, nodes)
	leader, slow := nodes[i], nodes[(i+1)%len(nodes)]
	keys := types.KeySchema{PK: "id"}
	last := types.Item{"id": sAttr("last")}
	if err := leader.storage.PutItem("events", keys, types.Item{"id": sAttr("first")}); err != nil {
		t.Fatal(err)
	}

	line := lines[slow.id]
	line.mu.Lock()
	const writes = 1200 // one after another, so that each is an entry of its own
	var err error
	for n := 1; n < writes && err == nil; n++ {
		err = leader.storage.PutItem("events", keys, types.Item{"id": sAttr(fmt.Sprint(n))})
	}
	if err == nil {
		err = leader.storage.PutItem("events", keys, last)
	}
	line.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for time.Since(start) < 30*time.Second {
		if _, err = slow.storage.GetItem("events", keys, last); !errors.Is(err, types.ErrItemNotFound) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	// With 64 entries at a time it would take 19 times CommitMS, or up to twice as long.
	if took := time.Since(start); err != nil || took > 12*commitMS*time.Millisecond {
		t.Errorf("the follower has the last of %d writes %v after them, error %v", writes, took, err)
	}
}
