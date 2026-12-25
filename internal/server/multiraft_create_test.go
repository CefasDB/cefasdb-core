package server_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/server"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/testutil/ports"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

type multiRaftServerNode struct {
	id       string
	grpcAddr string
	cfg      cluster.Config
	manager  *cluster.Manager
	cat      *catalog.Catalog
	server   *server.GRPCServer
	http     *http.ServeMux
	log      *recentLog
	guards   []grpc.ServerOption // of the gRPC port
	loads    bool                // see startLoading

	// See peerStream. One that is older does not know ChangePart either.
	older   atomic.Bool
	breaks  atomic.Bool
	unnamed atomic.Int32
}

// recentLog keeps the end of what is written to it, to explain a failure.
type recentLog struct {
	mu   sync.Mutex
	text []byte
}

func (l *recentLog) Write(p []byte) (int, error) {
	const most = 32 << 10
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.text = append(l.text, p...); len(l.text) > 2*most {
		l.text = append(l.text[:0], l.text[len(l.text)-most:]...)
	}
	return len(p), nil
}

func (l *recentLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return string(l.text)
}

// leads says which node leads each shard, as this one sees it.
func (n *multiRaftServerNode) leads() string {
	var b strings.Builder
	for _, sh := range n.manager.Shards() {
		if sh.Raft == nil {
			continue
		}
		leader, _ := sh.Raft.LeaderInfo()
		fmt.Fprintf(&b, "shard %d: %q leads in term %d, this one does: %v; ", sh.ID, leader, sh.Raft.Term(), sh.Raft.IsLeader())
	}
	return b.String()
}

// open starts a node, also again after its manager was closed.
func (n *multiRaftServerNode) open() error {
	mgr, err := cluster.Open(context.Background(), n.cfg)
	if err != nil {
		return fmt.Errorf("open manager %s: %w", n.id, err)
	}
	shard0, ok := mgr.Shard(0)
	if !ok || shard0 == nil {
		_ = mgr.Close()
		return fmt.Errorf("%s missing shard 0", n.id)
	}
	if n.loads {
		if err := shard0.Storage.Whole(context.Background(), 10*time.Second); err != nil {
			_ = mgr.Close()
			return fmt.Errorf("%s: %w", n.id, err)
		}
		shard0.Storage.StoreReplacing()
	}
	cat, err := catalog.Open(shard0.Storage)
	if err != nil {
		_ = mgr.Close()
		return fmt.Errorf("%s catalog: %w", n.id, err)
	}
	srv := server.NewGRPCServer(shard0.Storage, cat, shard0.Raft)
	srv.AttachManager(mgr)
	httpServer := server.New(shard0.Storage, cat)
	httpServer.AttachCluster(shard0.Raft)
	httpServer.AttachManager(mgr)
	mux := http.NewServeMux()
	httpServer.Routes(mux)
	n.manager, n.cat, n.server, n.http = mgr, cat, srv, mux
	return nil
}

// peerStream is a call that a node gets from another one. A node of an older version does
// not know which shard of an index the other one asks for. One that breaks ends each search
// after the first row.
type peerStream struct {
	grpc.ServerStream
	node *multiRaftServerNode
	rows int
}

func (s *peerStream) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if req, ok := m.(*cefaspb.QueryIndexRequest); ok && err == nil {
		if req.ShardId == nil {
			s.node.unnamed.Add(1)
		}
		if s.node.older.Load() {
			req.ShardId = nil
		}
	}
	return err
}

func (s *peerStream) SendMsg(m any) error {
	if _, ok := m.(*cefaspb.IndexCandidate); ok {
		if s.rows++; s.rows > 1 && s.node.breaks.Load() {
			return status.Error(codes.Unavailable, "the connection is broken")
		}
	}
	return s.ServerStream.SendMsg(m)
}

// serveGRPC lets the other nodes call this one, until the returned func runs.
func (n *multiRaftServerNode) serveGRPC(t *testing.T) (stop func()) {
	t.Helper()
	ln, err := net.Listen("tcp", n.grpcAddr)
	if err != nil {
		t.Fatal(err)
	}
	// Stop waits for the requests that still run, which end because it cancels them. The node closes its stores
	// right after that, and a request that reads a closed store panics.
	srv := grpc.NewServer(append(append(slices.Clone(n.guards), server.WaitForCatalog(n.cat)...), grpc.WaitForHandlers(true), grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, &peerStream{ServerStream: stream, node: n})
	}), grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if n.older.Load() && info.FullMethod == cefaspb.Replica_ChangePart_FullMethodName {
			return nil, status.Error(codes.Unimplemented, "unknown method ChangePart")
		}
		return handler(ctx, req)
	}))...)
	cefaspb.RegisterCefasServer(srv, n.server)
	cefaspb.RegisterReplicaServer(srv, n.server)
	go func() { _ = srv.Serve(ln) }()
	return srv.Stop
}

func TestMultiRaftCreateTableReplicatesMetadataShard(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	nodes := startMultiRaftServerNodes(t, 4, 5, 2)
	defer func() {
		for _, node := range nodes {
			_ = node.manager.Close()
		}
	}()
	assertRemoteDataShardsStayClosed(t, nodes)

	waitHints(t, nodes)
	leader := waitShardLeader(t, nodes, 0)
	done := make(chan error, 1)
	go func() {
		_, err := leader.server.CreateTable(ctx, &cefaspb.CreateTableRequest{
			Descriptor_: &cefaspb.TableDescriptor{
				Name:      "Orders",
				KeySchema: &cefaspb.KeySchema{Pk: "pk", Sk: "sk"},
			},
		})
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("CreateTable via %s: %v", leader.id, err)
		}
	case <-time.After(20 * time.Second): // nobody serves gRPC here, so it waits some seconds for the other nodes
		t.Fatalf("CreateTable via %s timed out", leader.id)
	}

	for _, node := range nodes {
		shard0, ok := node.manager.Shard(0)
		if !ok || shard0 == nil {
			t.Fatalf("%s missing shard 0", node.id)
		}
		waitCatalogTable(t, node.id, shard0.Storage, "Orders")
	}
}

func assertRemoteDataShardsStayClosed(t *testing.T, nodes []*multiRaftServerNode) {
	t.Helper()
	var remote int
	for _, node := range nodes {
		for _, sh := range node.manager.Shards() {
			if sh == nil || sh.ID == 0 || sh.IsLocalVoter || sh.IsLocalNonVoter {
				continue
			}
			remote++
			if sh.Storage != nil || sh.Raft != nil || sh.RaftStorage != nil {
				t.Fatalf("%s opened remote shard %d: storage=%v raft=%v raftStorage=%v", node.id, sh.ID, sh.Storage != nil, sh.Raft != nil, sh.RaftStorage != nil)
			}
		}
	}
	if remote == 0 {
		t.Fatalf("test placement did not produce any remote data shards")
	}
}

// smallMemtable has a store write and merge files all the time, and treat many batches as
// large ones. That of a server does so only with much more data. It is slow, so not every
// test cluster has it, unless CEFAS_TEST_MEMTABLE says so.
const smallMemtable = 64 << 10

func testStorage(memtable []uint64) pebble.PebbleTuning {
	size, _ := strconv.ParseUint(os.Getenv("CEFAS_TEST_MEMTABLE"), 10, 64)
	if len(memtable) > 0 {
		size = memtable[0]
	}
	return pebble.PebbleTuning{MemTableSizeBytes: size} // 0 is the usual size
}

func startMultiRaftServerNodes(t *testing.T, nodeCount, shards, replicationFactor int, memtable ...uint64) []*multiRaftServerNode {
	t.Helper()
	ids := make([]string, nodeCount)
	raftAddrs := make(map[string]string, nodeCount)
	grpcAddrs := make(map[string]string, nodeCount)
	httpAddrs := make(map[string]string, nodeCount)
	for i := 0; i < nodeCount; i++ {
		id := fmt.Sprintf("n%d", i)
		ids[i] = id
		raftAddrs[id] = ports.Free(t)
		grpcAddrs[id] = ports.Free(t)
		httpAddrs[id] = "http://" + ports.Free(t)
	}

	nodes := make([]*multiRaftServerNode, 0, nodeCount)
	for _, id := range ids {
		node := &multiRaftServerNode{id: id, grpcAddr: grpcAddrs[id], log: &recentLog{}}
		node.cfg = cluster.Config{
			Root:              t.TempDir(),
			Shards:            shards,
			ReplicationFactor: replicationFactor,
			SelfID:            id,
			MuxAddr:           raftAddrs[id],
			Peers:             raftAddrs,
			PeerHTTPAddrs:     httpAddrs,
			PeerGRPCAddrs:     grpcAddrs,
			Bootstrap:         true,
			// Shorter ones make the leaders give up on a busy machine: with 200 ms the CI, which runs four
			// packages with the race detector on four processors, lost a leader in every third run.
			HeartbeatMS:   500,
			ElectionMS:    1000,
			LeaderLeaseMS: 500,
			CommitMS:      10,
			ApplyTimeout:  2 * time.Second,
			LogOutput:     node.log,
			StorageTuning: testStorage(memtable),
			RaftTuning:    testStorage(memtable),
		}
		if err := node.open(); err != nil {
			for _, node := range nodes {
				_ = node.manager.Close()
			}
			t.Fatal(err)
		}
		nodes = append(nodes, node)
	}
	return nodes
}

func waitShardLeader(t *testing.T, nodes []*multiRaftServerNode, shardID uint32) *multiRaftServerNode {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, node := range nodes {
			shard, ok := node.manager.Shard(shardID)
			if ok && shard != nil && shard.Raft != nil && shard.Raft.IsLeader() {
				return node
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no leader elected for shard %d", shardID)
	return nil
}

// waitHints waits until every shard is led by the voter that the placement hints at. The nodes move
// the leads there after their start, and a leader refuses writes while it gives its lead away. So a
// test that began before would get "not leader" by chance, more often on a slow computer. Leads that a
// test moves afterwards stay where it puts them.
func waitHints(t *testing.T, nodes []*multiRaftServerNode) {
	t.Helper()
	settled := func() bool {
		for _, node := range nodes {
			for _, sh := range node.manager.Shards() {
				if sh.Raft == nil || !sh.State.Routable() || len(sh.Voters) < 2 || !slices.Contains(sh.Voters, sh.LeaderHint) {
					continue
				}
				if leader, _ := sh.Raft.LeaderInfo(); leader != sh.LeaderHint {
					return false
				}
			}
		}
		return true
	}
	for deadline := time.Now().Add(10 * time.Second); !settled() && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond) // a test that needs a lead somewhere says so itself
	}
}

func waitCatalogTable(t *testing.T, nodeID string, db *pebble.DB, table string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		cat, err := catalog.New(db)
		if err != nil {
			last = err
		} else if _, err := cat.Describe(table); err != nil {
			last = err
		} else {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s Describe replicated table %s: %v", nodeID, table, last)
}
