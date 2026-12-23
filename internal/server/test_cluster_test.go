package server_test

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/server"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// testCluster is some nodes that can stop and start again, or a server with one store.
type testCluster struct {
	*replicatedCluster
	path    string // of the only store
	storage pebble.PebbleTuning
	db      *pebble.DB
	expires bool
	stops   map[*multiRaftServerNode]func()
}

func newTestCluster(t *testing.T, nodes, shards, replicationFactor int, expires bool, memtable ...uint64) *testCluster {
	t.Helper()
	c := &testCluster{replicatedCluster: &replicatedCluster{}, expires: expires, stops: map[*multiRaftServerNode]func(){}}
	if nodes == 0 {
		c.path, c.storage = t.TempDir(), testStorage(memtable)
		c.nodes = []*multiRaftServerNode{{id: "the server"}}
	} else {
		c.nodes = startMultiRaftServerNodes(t, nodes, shards, replicationFactor, memtable...)
	}
	for _, node := range c.nodes {
		c.serve(t, node)
		t.Cleanup(func() { c.stop(node) })
	}
	for shard := range shards {
		waitShardLeader(t, c.nodes, uint32(shard))
	}
	return c
}

// serve lets others call a node that is open.
func (c *testCluster) serve(t *testing.T, node *multiRaftServerNode) {
	t.Helper()
	db := c.db
	var httpServer *server.Server
	if c.path != "" {
		var err error
		if db, err = pebble.Open(pebble.Options{Path: c.path, Tuning: c.storage}); err != nil {
			t.Fatal(err)
		}
		if node.cat, err = catalog.New(db); err != nil {
			t.Fatal(err)
		}
		node.server, node.http = server.NewGRPCServer(db, node.cat, nil), http.NewServeMux()
		httpServer = server.New(db, node.cat)
		httpServer.Routes(node.http)
		c.db = db
	} else {
		shard0, _ := node.manager.Shard(0)
		httpServer = server.New(shard0.Storage, node.cat)
		httpServer.AttachCluster(shard0.Raft)
		httpServer.AttachManager(node.manager)
	}
	sweeps := func() {}
	if c.expires {
		sweeps = httpServer.StartTTLReapers(context.Background(), pebble.ReaperConfig{Interval: 20 * time.Millisecond})
	}
	if c.path != "" {
		c.stops[node] = func() { sweeps(); _ = db.Close() }
		return
	}
	calls := node.serveGRPC(t)
	c.stops[node] = func() { sweeps(); calls(); _ = node.manager.Close() }
}

func (c *testCluster) stop(node *multiRaftServerNode) {
	if stop := c.stops[node]; stop != nil {
		delete(c.stops, node)
		stop()
	}
}

func (c *testCluster) start(t *testing.T, node *multiRaftServerNode) {
	t.Helper()
	if c.path == "" {
		if err := node.open(); err != nil {
			t.Fatal(err)
		}
	}
	c.serve(t, node)
	if len(c.nodes) > 1 || c.path != "" {
		return
	}
	// Until a node has applied its log again, what it answers can be old.
	for _, sh := range node.manager.Shards() {
		waitShardLeader(t, c.nodes, sh.ID)
		if err := sh.Storage.ReadBarrierCtx(context.Background(), 10*time.Second); err != nil {
			t.Fatal(err)
		}
	}
}

// stores returns the stores of a node.
func (c *testCluster) stores(node *multiRaftServerNode) (stores []*pebble.DB) {
	if node.manager == nil {
		return []*pebble.DB{c.db}
	}
	for _, sh := range node.manager.Shards() {
		if sh.HasReplica() {
			stores = append(stores, sh.Storage)
		}
	}
	return stores
}

// moveLead gives a random shard another leader.
func (c *testCluster) moveLead(t *testing.T, random int) {
	t.Helper()
	shards := c.nodes[0].manager.Placement().Shards
	shard := shards[random%len(shards)]
	voters := slices.DeleteFunc(slices.Clone(c.nodes), func(n *multiRaftServerNode) bool { return !slices.Contains(shard.Voters, n.id) })
	c.lead(t, uint32(random%len(shards)), voters[random%len(voters)])
}

// anywhere runs do on one node after another, until one can do it.
func (c *testCluster) anywhere(t *testing.T, what string, do func(n *multiRaftServerNode) error) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for _, node := range c.nodes {
			if c.stops[node] == nil {
				continue
			}
			if err = do(node); err == nil {
				return
			}
			if !notNow(err) && !notYet(err) {
				t.Fatalf("%s on %s: %v", what, node.id, err)
			}
		}
	}
	t.Fatalf("%s: no node can do it: %v", what, err)
}

// notYet reports whether a node does not know a new table, view or index, since it is
// behind.
func notYet(err error) bool {
	return status.Code(err) == codes.NotFound || strings.Contains(err.Error(), types.ErrTableNotFound.Error()) ||
		strings.Contains(err.Error(), "no ann index") || strings.Contains(err.Error(), "not registered; create")
}
