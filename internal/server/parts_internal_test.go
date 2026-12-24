package server

import (
	"context"
	"math/rand/v2"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/core/index"
	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestFirstPage takes the first rows of tables that the hashes of their keys spread over
// some parts. The first page of each part must nearly always do, and not have much more.
func TestFirstPage(t *testing.T) {
	half := placement.TokenRange{Start: 1 << 63}
	quarter := placement.TokenRange{Start: 1 << 62, End: 1 << 63}
	eighths := []placement.TokenRange{{End: 1 << 61}, {Start: 1 << 61, End: 1 << 62}}
	byRange := func(ranges ...[]placement.TokenRange) (parts []pebble.Part) {
		for _, r := range ranges {
			parts = append(parts, pebble.Part{Ranges: r})
		}
		return parts
	}
	var byNumber []pebble.Part
	for i := range uint64(9) {
		byNumber = append(byNumber, pebble.Part{Owns: func(token uint64) bool { return token%9 == i }})
	}
	for name, of := range map[string]struct {
		within placement.TokenRange
		parts  []pebble.Part
	}{
		"one part":        {parts: byRange([]placement.TokenRange{{}})},
		"unequal parts":   {parts: byRange([]placement.TokenRange{half}, []placement.TokenRange{quarter}, eighths[:1], eighths[1:])},
		"several ranges":  {parts: byRange([]placement.TokenRange{half, eighths[0]}, []placement.TokenRange{quarter, eighths[1]})},
		"a half of all":   {within: placement.TokenRange{End: 1 << 63}, parts: byRange([]placement.TokenRange{quarter}, eighths)},
		"parts by number": {parts: byNumber},
	} {
		q := ordered{within: of.within}
		for _, limit := range []int{1, 2, 10, 50, 500, 3000} {
			pages := make([]int, len(of.parts))
			read := 0
			for i, part := range of.parts {
				pages[i] = q.firstPage(part, len(of.parts), limit)
				read += pages[i]
			}
			if most := min(2*limit+3*len(pages), limit*len(pages)); read > most {
				t.Errorf("%s: the first pages for %d rows have %d, want at most %d", name, limit, read, most)
			}
			rng := rand.New(rand.NewPCG(uint64(limit), 7))
			reads := min(400, 100_000/limit)
			again := 0
			for range reads {
				got := make([]int, len(pages))
				for n := 1; n <= limit; {
					token := rng.Uint64()
					if !of.within.Contains(token) {
						continue
					}
					for i, part := range of.parts {
						// The rows after the last one of a page can be those of this part.
						if part.Has(token) {
							if got[i]++; got[i] == pages[i] && n < limit {
								again++
								n = limit
							}
						}
					}
					n++
				}
			}
			if again > reads/10 {
				t.Errorf("%s: %d of %d reads of %d rows need a second page", name, again, reads, limit)
			}
		}
	}

	sums := ordered{table: &derived.Table{}}
	if n := sums.firstPage(byNumber[0], 9, 50); n != 50 {
		t.Errorf("the first page of rows that all parts add to has %d, want 50", n)
	}
}

// aNode is a replica of a shard. The one that leads it takes a minute for each answer.
type aNode struct {
	cefaspb.UnimplementedReplicaServer
	leads bool
}

func (n aNode) answer(ctx context.Context, needsLeader bool) error {
	switch {
	case n.leads:
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Minute):
		}
	case needsLeader:
		return status.Error(codes.Unavailable, "not the leader")
	}
	return nil
}

func (n aNode) ReadPart(ctx context.Context, req *cefaspb.ReadPartRequest) (*cefaspb.ReadPartResponse, error) {
	return &cefaspb.ReadPartResponse{Rows: []*cefaspb.PartRow{{}}}, n.answer(ctx, req.GetStrong())
}

func (n aNode) ChangePart(ctx context.Context, _ *cefaspb.ChangePartRequest) (*cefaspb.ChangePartResponse, error) {
	return &cefaspb.ChangePartResponse{Rows: 1}, n.answer(ctx, true)
}

func (n aNode) QueryIndex(_ *cefaspb.QueryIndexRequest, stream cefaspb.Replica_QueryIndexServer) error {
	if err := n.answer(stream.Context(), true); err != nil {
		return err
	}
	return stream.Send(&cefaspb.IndexCandidate{Key: map[string]*cefaspb.AttributeValue{"pk": {Value: &cefaspb.AttributeValue_S{S: "a"}}}})
}

// TestSlowNodes asks for what a shard on other nodes has while its leader is slow. If the
// other replica can answer too, it does soon. If not, the leader gets the time it takes.
func TestSlowNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nodes := map[string]*bufconn.Listener{}
		for id, leads := range map[string]bool{"n2": true, "n3": false} {
			srv, ln := grpc.NewServer(cluster.AllowPings()), bufconn.Listen(1<<20)
			cefaspb.RegisterReplicaServer(srv, aNode{leads: leads})
			nodes[id] = ln
			go func() { _ = srv.Serve(ln) }()
			defer srv.Stop()
		}
		mgr, err := cluster.Open(t.Context(), cluster.Config{Root: t.TempDir(), Shards: 1, SelfID: "n1",
			PeerGRPCAddrs: map[string]string{"n2": "passthrough:///n2", "n3": "passthrough:///n3"},
			PeerDialOptions: []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, id string) (net.Conn, error) { return nodes[id].DialContext(ctx) }),
			}})
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()
		s := &GRPCServer{}
		s.manager = mgr
		sh := &cluster.Shard{ID: 1, Voters: []string{"n2", "n3"}, LeaderHint: "n2"}
		table := types.TableDescriptor{Name: "t", KeySchema: types.KeySchema{PK: "pk"}}
		for _, ask := range []struct {
			name string
			do   func() (rows int, err error)
			took time.Duration
		}{
			{"a read", func() (int, error) {
				rows, _, err := s.readPart(t.Context(), sh, pebble.Part{}, ordered{table: &derived.Table{}}, 1, false)
				return len(rows), err
			}, 2 * time.Second},
			{"a strong read", func() (int, error) {
				rows, _, err := s.readPart(t.Context(), sh, pebble.Part{}, ordered{table: &derived.Table{}}, 1, true)
				return len(rows), err
			}, time.Minute},
			{"a rebuild", func() (int, error) {
				rows, err := s.changePart(t.Context(), sh, pebble.Part{}, &cefaspb.ChangePartRequest{Change: cefaspb.ChangePartRequest_CHANGE_BUILD})
				return int(rows), err
			}, time.Minute},
			{"a search", func() (int, error) {
				x := &pluginIndexOf{server: s, stored: index.Descriptor{Table: "t", Name: "i"}, table: table}
				found, err := x.queryPeer(t.Context(), sh, pebble.Part{Ranges: []placement.TokenRange{{}}}, pluginQuery{})
				return len(found), err
			}, time.Minute},
		} {
			began := time.Now()
			if rows, err := ask.do(); err != nil || rows != 1 || time.Since(began) != ask.took {
				t.Errorf("%s: %d rows, error %v after %s; want 1 after %s", ask.name, rows, err, time.Since(began), ask.took)
			}
		}
	})
}
