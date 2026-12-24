package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/CefasDb/cefasdb/internal/placement"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// fakeReplica is a hand-written ReplicaServer used to drive ScanPeer
// without standing up a real cluster. Each fake serves one bufconn
// listener; callers wire several into a peerDialer to simulate peers.
type fakeReplica struct {
	cefaspb.UnimplementedReplicaServer
	items   []*cefaspb.Item
	respond func(req *cefaspb.ScanShardRequest, send func(*cefaspb.Item) error) error
	stream  func(ctx context.Context)
}

func (f *fakeReplica) ScanShard(req *cefaspb.ScanShardRequest, stream cefaspb.Replica_ScanShardServer) error {
	if f.stream != nil {
		f.stream(stream.Context())
	}
	if f.respond != nil {
		return f.respond(req, stream.Send)
	}
	for _, it := range f.items {
		if err := stream.Send(it); err != nil {
			return err
		}
	}
	return nil
}

type fakePeer struct {
	addr   string
	server *grpc.Server
	lis    *bufconn.Listener
}

func startFakePeer(t *testing.T, addr string, rep *fakeReplica) *fakePeer {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(AllowPings())
	cefaspb.RegisterReplicaServer(srv, rep)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return &fakePeer{addr: addr, server: srv, lis: lis}
}

func bufconnDialer(peers map[string]*fakePeer) peerDialer {
	return func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
		p, ok := peers[addr]
		if !ok {
			return nil, fmt.Errorf("no fake peer at %q", addr)
		}
		return grpc.NewClient(
			"passthrough://"+addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return p.lis.DialContext(ctx)
			}),
		)
	}
}

func newPeerScanManager(self string, sh *Shard, peerAddrs map[string]string, dialer peerDialer) *Manager {
	m := testManager(Config{SelfID: self, PeerGRPCAddrs: peerAddrs}, sh)
	m.peerDialer = dialer
	return m
}

func mkItem(pk string) *cefaspb.Item {
	return &cefaspb.Item{Attributes: map[string]*cefaspb.AttributeValue{
		"pk": {Value: &cefaspb.AttributeValue_S{S: pk}},
	}}
}

// TestScanPeer scans a shard through peers that answer in different ways.
func TestScanPeer(t *testing.T) {
	rows := func(pks ...string) *fakeReplica {
		f := &fakeReplica{}
		for _, pk := range pks {
			f.items = append(f.items, mkItem(pk))
		}
		return f
	}
	fails := func(code codes.Code, after ...string) *fakeReplica {
		return &fakeReplica{respond: func(_ *cefaspb.ScanShardRequest, send func(*cefaspb.Item) error) error {
			for _, pk := range after {
				if err := send(mkItem(pk)); err != nil {
					return err
				}
			}
			return status.Error(code, "the peer says no")
		}}
	}
	cases := []struct {
		name       string
		shard      Shard
		peers      map[string]*fakeReplica // nil: nothing listens there
		want       []string
		wantErr    codes.Code // OK: no error
		wantMoving bool
	}{
		{name: "the leader first", shard: Shard{Voters: []string{"n3", "n2"}, LeaderHint: "n2"},
			peers: map[string]*fakeReplica{"n2": rows("a", "b"), "n3": rows("WRONG")}, want: []string{"a", "b"}},
		{name: "not itself", shard: Shard{Voters: []string{"n1", "n2"}, LeaderHint: "n1"},
			peers: map[string]*fakeReplica{"n2": rows("a")}, want: []string{"a"}},
		{name: "a replica without a vote", shard: Shard{Voters: []string{"n2"}, NonVoters: []string{"n3"}},
			peers: map[string]*fakeReplica{"n2": nil, "n3": rows("a")}, want: []string{"a"}},
		{name: "an empty shard", shard: Shard{Voters: []string{"n2"}},
			peers: map[string]*fakeReplica{"n2": rows()}},
		{name: "past a peer that is down", shard: Shard{Voters: []string{"n2", "n3"}},
			peers: map[string]*fakeReplica{"n2": nil, "n3": rows("a")}, want: []string{"a"}},
		{name: "past a peer that is unavailable", shard: Shard{Voters: []string{"n2", "n3"}},
			peers: map[string]*fakeReplica{"n2": fails(codes.Unavailable), "n3": rows("a")}, want: []string{"a"}},
		{name: "past a peer that is behind", shard: Shard{Voters: []string{"n2", "n3"}},
			peers: map[string]*fakeReplica{"n2": fails(codes.Aborted), "n3": rows("a")}, want: []string{"a"}},
		{name: "all unavailable", shard: Shard{Voters: []string{"n2", "n3"}},
			peers: map[string]*fakeReplica{"n2": fails(codes.Unavailable), "n3": nil}, wantErr: codes.Unavailable},
		{name: "one behind, one unavailable", shard: Shard{Voters: []string{"n2", "n3"}},
			peers: map[string]*fakeReplica{"n2": fails(codes.Aborted), "n3": nil}, wantErr: codes.Unknown, wantMoving: true},
		{name: "a peer that does not know the shard yet", shard: Shard{Voters: []string{"n2"}},
			peers: map[string]*fakeReplica{"n2": fails(codes.NotFound)}, wantErr: codes.Unknown, wantMoving: true},
		{name: "another error", shard: Shard{Voters: []string{"n2", "n3"}},
			peers: map[string]*fakeReplica{"n2": fails(codes.Internal), "n3": rows("WRONG")}, wantErr: codes.Internal},
		// The next peer would send the first rows again.
		{name: "unavailable after some rows", shard: Shard{Voters: []string{"n2", "n3"}},
			peers: map[string]*fakeReplica{"n2": fails(codes.Unavailable, "a", "b"), "n3": rows("a", "b", "c")}, want: []string{"a", "b"}, wantErr: codes.Unavailable},
		{name: "aborted after some rows", shard: Shard{Voters: []string{"n2", "n3"}},
			peers: map[string]*fakeReplica{"n2": fails(codes.Aborted, "a"), "n3": rows("a", "b")}, want: []string{"a"}, wantErr: codes.Aborted},
		{name: "no address", shard: Shard{Voters: []string{"n9"}}, wantErr: codes.Unknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			addrs, up := map[string]string{"n1": "n1:9090"}, map[string]*fakePeer{}
			for id, rep := range tc.peers {
				addrs[id] = id + ":9090"
				if rep != nil {
					up[addrs[id]] = startFakePeer(t, addrs[id], rep)
				}
			}
			m := newPeerScanManager("n1", &tc.shard, addrs, bufconnDialer(up))
			defer m.closePeerWriters()
			var got []string
			err := m.ScanPeer(context.Background(), &tc.shard, pebble.Part{Ranges: []placement.TokenRange{{}}}, "T", func(it *cefaspb.Item) (bool, error) {
				got = append(got, it.GetAttributes()["pk"].GetS())
				return true, nil
			})
			if !slices.Equal(got, tc.want) {
				t.Errorf("rows %q, want %q", got, tc.want)
			}
			code := codes.OK
			if err != nil {
				code = codes.Unknown
				var st interface{ GRPCStatus() *status.Status }
				if errors.As(err, &st) {
					code = st.GRPCStatus().Code()
				}
			}
			if code != tc.wantErr || Moving(err) != tc.wantMoving {
				t.Errorf("error %v (code %v, moving %v), want code %v, moving %v", err, code, Moving(err), tc.wantErr, tc.wantMoving)
			}
		})
	}
}

// TestScanPeerStops checks that a scan ends at once when its visitor or its client
// has enough, though the peer has more rows.
func TestScanPeerStops(t *testing.T) {
	gone := make(chan struct{}, 3)
	peer := startFakePeer(t, "n2:9090", &fakeReplica{respond: func(_ *cefaspb.ScanShardRequest, send func(*cefaspb.Item) error) error {
		defer func() { gone <- struct{}{} }()
		for {
			if err := send(mkItem("row")); err != nil {
				return err
			}
		}
	}})
	sh := &Shard{Voters: []string{"n2"}}
	m := newPeerScanManager("n1", sh, map[string]string{"n2": "n2:9090"}, bufconnDialer(map[string]*fakePeer{"n2:9090": peer}))
	defer m.closePeerWriters()
	boom := errors.New("boom")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, stop := range []struct {
		at   func() (bool, error)
		want error
	}{
		{func() (bool, error) { return false, nil }, nil},
		{func() (bool, error) { return true, boom }, boom},
		{func() (bool, error) { cancel(); return true, nil }, context.Canceled},
	} {
		rows := 0
		err := m.ScanPeer(ctx, sh, pebble.Part{}, "T", func(*cefaspb.Item) (bool, error) {
			if rows++; rows == 3 {
				return stop.at()
			}
			return true, nil
		})
		if stop.want == context.Canceled {
			if status.Code(errors.Unwrap(err)) != codes.Canceled {
				t.Errorf("the client is gone: error %v", err)
			}
		} else if err != stop.want || rows != 3 {
			t.Errorf("%d rows, error %v, want 3 and %v", rows, err, stop.want)
		}
		select {
		case <-gone:
		case <-time.After(5 * time.Second):
			t.Fatal("the peer still sends rows")
		}
	}
}

// frozenConn is a connection to a machine that is gone: what is sent is lost, and nothing
// comes back.
type frozenConn struct {
	net.Conn
	frozen <-chan struct{}
	closed chan struct{}
	once   sync.Once
}

func (c *frozenConn) isFrozen() bool {
	select {
	case <-c.frozen:
		return true
	default:
		return false
	}
}

func (c *frozenConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.isFrozen() {
		<-c.closed
		return 0, net.ErrClosed
	}
	return n, err
}

func (c *frozenConn) Write(p []byte) (int, error) {
	if c.isFrozen() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

func (c *frozenConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// TestPeerThatDoesNotAnswer asks for the rows of a shard while the first peer is slow, or its
// machine is gone.
func TestPeerThatDoesNotAnswer(t *testing.T) {
	all := []string{"a", "b"}
	for _, tc := range []struct {
		name          string
		others        bool          // there is another peer
		first, second time.Duration // before the first and the second row; 0: at once
		freeze        int           // the machine is gone before it sends this row; 0: never
		want          []string
		code          codes.Code
		most          time.Duration
	}{
		{name: "it is at work", others: true, second: time.Hour, want: all, most: time.Hour},
		{name: "it is too slow", others: true, first: time.Hour, want: all, most: 2 * time.Second},
		{name: "it is slow, but nobody else has the rows", first: time.Hour, want: all, most: time.Hour},
		{name: "it answers at the last moment, or a bit later", others: true, first: 2 * time.Second, want: all, most: 2 * time.Second},
		{name: "it is gone", others: true, first: time.Second, freeze: 1, want: all, most: 2 * time.Second},
		{name: "it is gone, and nobody else has the rows", first: time.Second, freeze: 1, code: codes.Unavailable, most: 15 * time.Second},
		{name: "it is gone after some rows", others: true, second: time.Second, freeze: 2, want: all[:1], code: codes.Unavailable, most: 15 * time.Second},
	} {
		play := func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				frozen := make(chan struct{})
				var client context.Context
				first := &fakeReplica{stream: func(ctx context.Context) { client = ctx }}
				first.respond = func(_ *cefaspb.ScanShardRequest, send func(*cefaspb.Item) error) error {
					for i, wait := range []time.Duration{tc.first, tc.second} {
						if tc.freeze == i+1 {
							time.AfterFunc(wait/2, func() { close(frozen) })
						}
						select {
						case <-time.After(wait):
						case <-client.Done():
						}
						if err := send(mkItem(all[i])); err != nil {
							return err
						}
					}
					return nil
				}
				peers := map[string]*fakePeer{"n2": startFakePeer(t, "n2", first)}
				sh := &Shard{Voters: []string{"n2"}, LeaderHint: "n2"}
				addrs := map[string]string{"n2": "passthrough:///n2"}
				if tc.others {
					sh.Voters, addrs["n3"] = append(sh.Voters, "n3"), "passthrough:///n3"
					peers["n3"] = startFakePeer(t, "n3", &fakeReplica{items: []*cefaspb.Item{mkItem("a"), mkItem("b")}})
				}
				m := testManager(Config{SelfID: "n1", PeerGRPCAddrs: addrs, PeerDialOptions: []grpc.DialOption{
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
						conn, err := peers[addr].lis.DialContext(ctx)
						if addr == "n2" && err == nil {
							conn = &frozenConn{Conn: conn, frozen: frozen, closed: make(chan struct{})}
						}
						return conn, err
					}),
				}}, sh)
				defer m.closePeerWriters()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Hour)
				defer cancel()
				var got []string
				begin := time.Now()
				err := m.ScanPeer(ctx, sh, pebble.Part{}, "T", func(row *cefaspb.Item) (bool, error) {
					got = append(got, row.GetAttributes()["pk"].GetS())
					return true, nil
				})
				if took := time.Since(begin); !slices.Equal(got, tc.want) || status.Code(err) != tc.code || took > tc.most {
					t.Errorf("rows %q, error %v after %s; want %q and %s after at most %s", got, err, took, tc.want, tc.code, tc.most)
				}
			})
		}
		t.Run(tc.name, func(t *testing.T) {
			for range 30 { // what happens at the same moment has no order
				play(t)
			}
		})
	}
}

// TestPeerBeginsTooLate: a peer can begin to answer while AskPeer gives it up.
func TestPeerBeginsTooLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sh := &Shard{Voters: []string{"n2", "n3"}}
		m := testManager(Config{SelfID: "n1", PeerGRPCAddrs: map[string]string{"n2": "passthrough:///n2", "n3": "passthrough:///n3"}}, sh)
		defer m.closePeerWriters()
		asked := 0
		err := m.AskPeer(t.Context(), sh, pebble.Part{}, func(_ context.Context, _ cefaspb.ReplicaClient, begins func() error) (bool, error) {
			if asked++; asked == 1 {
				time.Sleep(3 * time.Second)
			}
			err := begins()
			return err == nil, err
		})
		if err != nil || asked != 2 {
			t.Errorf("%d peers are asked, error %v; want 2, since the first one began too late", asked, err)
		}
	})
}

// TestPeerThatComesBack asks for the rows of a shard while the machine of the first peer is
// gone for long, and after it is back.
func TestPeerThatComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var gone atomic.Bool
		peers := map[string]*fakePeer{
			"n2": startFakePeer(t, "n2", &fakeReplica{items: []*cefaspb.Item{mkItem("n2")}}),
			"n3": startFakePeer(t, "n3", &fakeReplica{items: []*cefaspb.Item{mkItem("n3")}}),
		}
		sh := &Shard{Voters: []string{"n2", "n3"}, LeaderHint: "n2"}
		m := testManager(Config{
			SelfID:        "n1",
			PeerGRPCAddrs: map[string]string{"n2": "passthrough:///n2", "n3": "passthrough:///n3"},
			PeerDialOptions: []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
					if addr == "n2" && gone.Load() {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return peers[addr].lis.DialContext(ctx)
				}),
			}}, sh)
		defer m.closePeerWriters()
		read := func(when, want string, most time.Duration) {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()
			var got string
			begin := time.Now()
			err := m.ScanPeer(ctx, sh, pebble.Part{}, "T", func(row *cefaspb.Item) (bool, error) {
				got = row.GetAttributes()["pk"].GetS()
				return true, nil
			})
			if took := time.Since(begin); err != nil || got != want || took > most {
				t.Errorf("%s: %q, error %v after %s; want %q after at most %s", when, got, err, took, want, most)
			}
		}
		gone.Store(true)
		read("at first", "n3", 2*time.Second)
		time.Sleep(5 * time.Second)
		for range 100 {
			read("later", "n3", 0)
			time.Sleep(7 * time.Second)
		}
		gone.Store(false)
		time.Sleep(5 * time.Second)
		read("it is back", "n2", 0)
	})
}

// TestNobodyToAsk asks about a shard whose other replica is on a node without an address. The
// caller should try again only as long as this node can lead the shard.
func TestNobodyToAsk(t *testing.T) {
	t.Parallel()
	c := openRaftNodes(t, 2, 1, 2)
	c.lead(t, 0, 0)
	ask := func(node int, leader string, want codes.Code) {
		t.Helper()
		sh, _ := c.nodes[node].Shard(0)
		for range 500 {
			if leaderOf(sh) == leader {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := c.nodes[node].AskPeer(context.Background(), sh, pebble.Part{}, nil); status.Code(err) != want {
			t.Errorf("n%d says %v while %q leads, want %s", node, err, leader, want)
		}
	}
	ask(0, "n0", codes.Unavailable) // it may have come to lead after the caller tried
	ask(1, "n0", codes.Unknown)
	c.stop(t, 0)
	ask(1, "", codes.Unavailable)
}

// TestWantedPart sends the request for a part to a peer that is in step, behind or
// ahead, or that has no such header.
func TestWantedPart(t *testing.T) {
	lower := placement.TokenRange{End: 1 << 63}
	cat := placement.DefaultPlacement(2, "n1", nil, nil, placement.NodeCapacity{}, placement.PlacementStrategyTokenRange)
	cat.Epoch = 7
	record, err := pebble.NewOwnership(0, cat)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                string
		record              *pebble.Ownership
		askFence, peerFence uint64
		modulo              bool
		want                *pebble.Part
		behind              bool
	}{
		{name: "nothing ever moved", want: &pebble.Part{Ranges: []placement.TokenRange{lower}}},
		{name: "in step", record: record, askFence: 7, peerFence: 7, want: &pebble.Part{Ranges: []placement.TokenRange{lower}}},
		{name: "the peer has the rows, and an old placement", record: record, askFence: 7, want: &pebble.Part{Ranges: []placement.TokenRange{lower}}},
		{name: "the peer lacks the rows, and has an old placement", askFence: 7, behind: true},
		{name: "the peer lacks the rows, and the asker has an old placement", peerFence: 7, behind: true},
		{name: "an older record", record: record, askFence: 9, behind: true},
		{name: "modulo", modulo: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := pebble.Open(pebble.Options{Path: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if tc.record != nil {
				if err := db.SetOwnership(tc.record, 0); err != nil {
					t.Fatal(err)
				}
			}
			peerManager := testManager(Config{SelfID: "n2"}, &Shard{Fence: tc.peerFence, Storage: db})
			var got *pebble.Part
			var gotErr error
			peer := startFakePeer(t, "n2:9090", &fakeReplica{stream: func(ctx context.Context) {
				sh, _ := peerManager.Shard(0)
				got, gotErr = peerManager.WantedPart(ctx, sh)
			}})
			sh := &Shard{Voters: []string{"n2"}, Fence: tc.askFence}
			m := newPeerScanManager("n1", sh, map[string]string{"n2": "n2:9090"}, bufconnDialer(map[string]*fakePeer{"n2:9090": peer}))
			defer m.closePeerWriters()
			part := pebble.Part{Ranges: []placement.TokenRange{lower}}
			if tc.modulo {
				part = pebble.Part{Owns: func(uint64) bool { return true }}
			}
			if err := m.ScanPeer(context.Background(), sh, part, "T", nil); err != nil {
				t.Fatal(err)
			}
			if errors.Is(gotErr, ErrReplicaBehind) != tc.behind || (gotErr != nil) != tc.behind {
				t.Fatalf("error %v, want ErrReplicaBehind = %v", gotErr, tc.behind)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("part %+v, want %+v", got, tc.want)
			}
		})
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(partHeader, "{"))
	if _, err := testManager(Config{}).WantedPart(ctx, &Shard{}); err == nil {
		t.Error("a header that is no JSON: want an error")
	}
}
