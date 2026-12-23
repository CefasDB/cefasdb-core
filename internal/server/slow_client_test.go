package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestClientsThatStopReading begins more scans than a shard has workers for reads, and takes
// one row of each. Whoever reads after that must not wait for those clients.
func TestClientsThatStopReading(t *testing.T) {
	const rows = 400
	id := func(i int) string { return fmt.Sprintf("row-%d", i) }
	// Much less than the rows need, and gRPC does not make it more.
	const window = 1 << 16
	dial := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithInitialWindowSize(window), grpc.WithInitialConnWindowSize(window)}
	for name, topology := range map[string]struct{ nodes, shards, replicationFactor int }{
		"one store": {0, 0, 0}, "one node": {1, 2, 0}, "a shard that one of three nodes has": {3, 2, 1},
	} {
		for _, kind := range []string{"table", "memory table", "view"} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				c := newTestCluster(t, topology.nodes, topology.shards, topology.replicationFactor, false)
				if topology.nodes > 1 {
					for _, n := range c.nodes {
						c.stop(n)
						n.cfg.PeerDialOptions = dial
					}
					c.startAll(t, func(*multiRaftServerNode) {})
				}
				desc := &cefaspb.TableDescriptor{Name: "big", KeySchema: &cefaspb.KeySchema{Pk: "id"}}
				if kind == "memory table" {
					desc.StorageClass = types.StorageClassMemory
				}
				c.anywhere(t, "create the table", func(n *multiRaftServerNode) error {
					_, err := n.server.CreateTable(ctx, &cefaspb.CreateTableRequest{Descriptor_: desc})
					return err
				})
				scanned := "big"
				if kind == "view" {
					scanned = "copies"
					c.anywhere(t, "create the view", func(n *multiRaftServerNode) error {
						_, err := n.server.CreateMaterializedView(ctx, &cefaspb.CreateMaterializedViewRequest{Descriptor_: &cefaspb.MaterializedViewDescriptor{
							Name: scanned, BaseTable: "big", KeySchema: &cefaspb.KeySchema{Pk: "kind", Sk: "id"}, RefreshPolicy: &cefaspb.RefreshPolicy{Mode: cefaspb.RefreshPolicy_EAGER},
						}})
						return err
					})
				}
				for i := range rows {
					c.anywhere(t, "put", func(n *multiRaftServerNode) error {
						_, err := n.server.PutItem(ctx, &cefaspb.PutItemRequest{Table: "big", Item: pbItem{"id": pbString(id(i)), "kind": pbString("k"), "v": pbString(strings.Repeat("x", 8<<10))}})
						return err
					})
				}

				var servers sync.WaitGroup
				defer servers.Wait()
				var addrs []string
				for _, n := range c.nodes {
					ln, err := net.Listen("tcp", "127.0.0.1:0")
					if err != nil {
						t.Fatal(err)
					}
					srv := grpc.NewServer()
					cefaspb.RegisterCefasServer(srv, n.server)
					servers.Go(func() { _ = srv.Serve(ln) })
					defer srv.Stop()
					if topology.replicationFactor == 1 {
						if sh, _ := n.manager.Shard(1); sh.HasReplica() {
							continue // all the slow clients get their rows through another node
						}
					}
					addrs = append(addrs, ln.Addr().String())
				}
				stuck := time.AfterFunc(20*time.Second, cancel)
				var slow []cefaspb.Cefas_ScanClient
				for i := range max(16, 2*runtime.GOMAXPROCS(0)) + 4 {
					conn, err := grpc.NewClient(addrs[i%len(addrs)], dial...)
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = conn.Close() }()
					scan, err := cefaspb.NewCefasClient(conn).Scan(ctx, &cefaspb.ScanRequest{Table: scanned})
					if err != nil {
						t.Fatal(err)
					}
					slow = append(slow, scan)
				}
				got := make([]map[string]bool, len(slow))
				for i, scan := range slow {
					item, err := scan.Recv()
					if err != nil {
						t.Fatalf("the first row of scan %d: %v", i, err)
					}
					got[i] = map[string]bool{item.GetAttributes()["id"].GetS(): true}
				}
				stuck.Stop()
				time.Sleep(200 * time.Millisecond) // until they get no further

				others := make(chan error, 1)
				go func() {
					others <- func() error {
						for _, n := range c.nodes {
							some := &itemStream{}
							if err := n.server.Scan(&cefaspb.ScanRequest{Table: scanned, Limit: 5}, some); err != nil || len(some.items) != 5 {
								return fmt.Errorf("a scan of 5 rows on %s returned %d (%w)", n.id, len(some.items), err)
							}
						}
						for i := range 30 {
							found := false
							for _, n := range c.nodes {
								out, err := n.server.GetItem(ctx, &cefaspb.GetItemRequest{Table: "big", Key: pbItem{"id": pbString(id(i))}})
								found = found || err == nil && out.GetFound()
							}
							if !found {
								return fmt.Errorf("no node finds %s", id(i))
							}
						}
						return nil
					}()
				}()
				select {
				case err := <-others:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(20 * time.Second):
					t.Fatal("the other reads wait for the clients that do not read")
				}

				for i, scan := range slow {
					for {
						item, err := scan.Recv()
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil {
							t.Fatal(err)
						}
						id := item.GetAttributes()["id"].GetS()
						if got[i][id] {
							t.Fatalf("scan %d has %s twice", i, id)
						}
						got[i][id] = true
					}
					if len(got[i]) != rows {
						t.Errorf("scan %d has %d rows, want %d", i, len(got[i]), rows)
					}
				}
			})
		}
	}
}
