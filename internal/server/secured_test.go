package server_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	bootstrap "github.com/CefasDb/cefasdb/internal/bootstrap/server"
	"github.com/CefasDb/cefasdb/internal/server"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// TestSecuredCluster: with identity on, a node refuses every call without a token. The nodes
// have no tokens of clients. They need one of their own to read the shards of each other, to
// build a view and to clear a table that was dropped.
func TestSecuredCluster(t *testing.T) {
	t.Parallel()
	const rows = 60
	ctx := context.Background()
	keys := newMockJWKS(t)
	validator, err := auth.NewValidator(auth.Config{JwksURL: keys.server.URL, Issuer: "grpc-issuer", Audience: "grpc-aud"})
	if err != nil {
		t.Fatal(err)
	}
	for name, secret := range map[string]auth.PeerToken{"with a token": "the secret of the nodes", "without": ""} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c := newTestCluster(t, 3, 4, 1, false)
			dial, err := bootstrap.PeerDialOptions(secret, "", "", "")
			if err != nil {
				t.Fatal(err)
			}
			for _, n := range c.nodes {
				c.stop(n)
				unary, stream := server.AuthInterceptor(validator, secret, nil)
				n.guards = []grpc.ServerOption{grpc.ChainUnaryInterceptor(unary), grpc.ChainStreamInterceptor(stream)}
				n.cfg.PeerDialOptions = dial
			}
			c.startAll(t, func(*multiRaftServerNode) {})
			createEvents(t, c)
			want := map[string]string{}
			put := func(from, to int) {
				for i := from; i < to; i++ {
					id := fmt.Sprintf("e%d", i)
					want[id] = "1"
					c.put(t, eventItem("o", id, "1"))
				}
			}
			scan := func(n *multiRaftServerNode) (map[string]string, error) {
				out := &itemStream{}
				err := n.server.Scan(&cefaspb.ScanRequest{Table: "events"}, out)
				return pbValues(pbItems(out.items), err)
			}
			put(0, rows/2)
			if secret == "" {
				refused := 0
				for _, n := range c.nodes {
					if _, err := scan(n); status.Code(err) == codes.Unavailable {
						refused++
					} else if err != nil {
						t.Error(err)
					}
				}
				if refused == 0 {
					t.Error("nodes that cannot call each other scan all shards")
				}
				return
			}
			createEventViews(t, c)
			for _, name := range []string{eventsView, eventsCount, eventsIndex} {
				c.anywhere(t, "build "+name, func(n *multiRaftServerNode) error { return refresh(ctx, n, name) })
			}
			put(rows/2, rows)
			c.derive(t, "60 puts", "o", want)
			for _, n := range c.nodes {
				if got, err := scan(n); err != nil || !maps.Equal(got, want) {
					t.Errorf("%s has %d of %d rows, %v", n.id, len(got), rows, err)
				}
			}

			c.anywhere(t, "drop the table", func(n *multiRaftServerNode) error {
				_, err := n.server.DropTable(ctx, &cefaspb.DropTableRequest{Name: "events"})
				return err
			})
			createEvents(t, c)
			for _, n := range c.nodes {
				var got map[string]string
				err := errors.New("not asked yet")
				for until := time.Now().Add(5 * time.Second); err != nil && time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
					got, err = scan(n) // the node may not know the new table yet
				}
				if err != nil || len(got) != 0 {
					t.Errorf("%s has %d rows in the new table, %v", n.id, len(got), err)
				}
			}
		})
	}
}
