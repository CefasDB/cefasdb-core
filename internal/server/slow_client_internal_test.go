package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/placement"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// openOnShards returns the server of a node with some shards, or with one store that is no
// shard, and with two tables.
func openOnShards(t *testing.T, cfg cluster.Config) *GRPCServer {
	t.Helper()
	var db *pebble.DB
	var mgr *cluster.Manager
	var err error
	if cfg.Shards == 0 {
		if db, err = pebble.Open(pebble.Options{Path: cfg.Root}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
	} else {
		if mgr, err = cluster.Open(context.Background(), cfg); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = mgr.Close() })
		shard0, _ := mgr.Shard(0)
		db = shard0.Storage
	}
	cat, err := catalog.New(db)
	if err != nil {
		t.Fatal(err)
	}
	srv := NewGRPCServer(db, cat, nil)
	if mgr != nil {
		srv.AttachManager(mgr)
	}
	create := func() error {
		if err := cat.Create(types.TableDescriptor{Name: "big", KeySchema: types.KeySchema{PK: "id"}}); err != nil {
			return err
		}
		return cat.Create(types.TableDescriptor{Name: "memory", KeySchema: types.KeySchema{PK: "id"}, StorageClass: types.StorageClassMemory})
	}
	for until := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if err = create(); err == nil {
			return srv
		}
		if !leaderChanged(err) || time.Now().After(until) {
			t.Fatal(err)
		}
	}
}

// TestScanKeepsFewRows: the client of a scan can be slow. The scan must take the rows to it
// again and again, and not keep a table in memory first. It ends when the client is gone.
func TestScanKeepsFewRows(t *testing.T) {
	const rows = 3000
	ctx := context.Background()
	for name, shards := range map[string]int{"one store": 0, "one shard": 1, "two shards": 2} {
		s := openOnShards(t, cluster.Config{Root: t.TempDir(), Shards: shards, SelfID: "n1"})
		if _, err := s.cat.CreateView(types.MaterializedViewDescriptor{Name: "copies", BaseTable: "big", KeySchema: types.KeySchema{PK: "id"}, RefreshPolicy: types.RefreshPolicy{Mode: types.RefreshModeEager}}); err != nil {
			t.Fatal(err)
		}
		for i := range rows {
			item := map[string]*cefaspb.AttributeValue{}
			for name, v := range map[string]string{"id": fmt.Sprint(i), "v": strings.Repeat("x", 4<<10)} {
				item[name] = attrToPB(types.AttributeValue{T: types.AttrS, S: v})
			}
			for _, table := range []string{"big", "memory"} {
				if _, err := s.PutItem(ctx, &cefaspb.PutItemRequest{Table: table, Item: item}); err != nil {
					t.Fatal(err)
				}
			}
		}
		for _, table := range []string{"big", "memory", "copies"} {
			sent, kept, most := 0, 0, 0
			err := s.sendTable(ctx, table, func(types.Item) (bool, error) {
				kept++
				most = max(most, kept)
				return true, nil
			}, func() error {
				sent += kept
				kept = 0
				return nil
			})
			if err != nil || sent != rows || most > rows/3 {
				t.Errorf("%s: a scan of %q sent %d of %d rows and kept %d, %v", name, table, sent, rows, most, err)
			}

			// An error like this one makes a read run again if it is one of the read.
			gone, tries := fmt.Errorf("the client is gone: %w", pebble.ErrLoading), 0
			err = s.sendTable(ctx, table, func(types.Item) (bool, error) { return true, nil }, func() error {
				tries++
				return gone
			})
			if !errors.Is(err, gone) || tries != 1 {
				t.Errorf("%s: a scan of %q for a client that is gone sends %d times and ends with %v", name, table, tries, err)
			}
		}
	}
}

// rowByRow is a node that sends a row of a shard only when the client has got the one before.
type rowByRow struct {
	cefaspb.UnimplementedReplicaServer
	rows int
	got  chan struct{}
}

func (p *rowByRow) ScanShard(_ *cefaspb.ScanShardRequest, peer cefaspb.Replica_ScanShardServer) error {
	for i := range p.rows {
		id := attrToPB(types.AttributeValue{T: types.AttrS, S: fmt.Sprint(i)})
		if err := peer.Send(&cefaspb.Item{Attributes: map[string]*cefaspb.AttributeValue{"id": id}}); err != nil {
			return err
		}
		select {
		case <-p.got:
		case <-time.After(10 * time.Second):
			return status.Errorf(codes.DeadlineExceeded, "the client did not get row %d", i)
		}
	}
	return nil
}

type scanClient struct {
	cefaspb.Cefas_ScanServer
	got  chan struct{}
	rows int
}

func (*scanClient) Context() context.Context { return context.Background() }

func (c *scanClient) Send(*cefaspb.Item) error {
	c.rows++
	c.got <- struct{}{}
	return nil
}

// TestRowsOfAPeerGoOn is TestScanKeepsFewRows for the rows of a shard on another node.
func TestRowsOfAPeerGoOn(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	peer := &rowByRow{rows: 20, got: make(chan struct{}, 100)}
	node := grpc.NewServer()
	cefaspb.RegisterReplicaServer(node, peer)
	go func() { _ = node.Serve(ln) }()
	defer node.Stop()
	cfg := cluster.Config{
		Root: t.TempDir(), Shards: 2, ReplicationFactor: 1, SelfID: "n1", MuxAddr: "127.0.0.1:0", Bootstrap: true, HeartbeatMS: 100, ElectionMS: 100, LeaderLeaseMS: 100,
		Peers: map[string]string{"n1": "127.0.0.1:1", "n2": "127.0.0.1:2"}, PeerGRPCAddrs: map[string]string{"n2": ln.Addr().String()}, LogOutput: io.Discard,
	}
	nodes := placement.DefaultPlacementWithReplicationFactor(cfg.Shards, cfg.SelfID, cfg.Peers, nil, placement.NodeCapacity{}, placement.PlacementStrategyTokenRange, cfg.ReplicationFactor)
	nodes.Shards[0].Voters = []string{cfg.SelfID} // the other one has no raft
	if err := placement.SavePlacementFile(filepath.Join(cfg.Root, "placement.json"), nodes); err != nil {
		t.Fatal(err)
	}
	s := openOnShards(t, cfg)
	if sh, _ := s.manager.Shard(1); sh.HasReplica() {
		t.Fatal("this node has all shards")
	}
	client := &scanClient{got: peer.got}
	if err := s.Scan(&cefaspb.ScanRequest{Table: "big"}, client); err != nil || client.rows != peer.rows {
		t.Errorf("the client has %d of %d rows, %v", client.rows, peer.rows, err)
	}
}
