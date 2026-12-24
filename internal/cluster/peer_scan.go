package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/placement"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// peerDialer is overridable so tests can swap real gRPC dials for an
// in-process bufconn or a fake.
type peerDialer func(ctx context.Context, addr string) (*grpc.ClientConn, error)

// partHeader is the gRPC header that asks a peer for a part of a shard. A peer of
// an older version ignores it and sends all the rows it has.
const partHeader = "cefas-shard-part"

// peerWait is how long AskPeer waits for an answer to begin before it asks the next peer.
const peerWait = 2 * time.Second

var errNoAnswer = status.Errorf(codes.Unavailable, "no answer within %s", peerWait)

// A machine that is gone does not close its connections. So a peer that says nothing for a
// while must answer a ping. gRPC does not ask sooner.
var pings = keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 5 * time.Second}

// AllowPings is an option for the server of a node. By default, gRPC closes a connection when
// it gets so many pings, as during a call that takes a minute.
func AllowPings() grpc.ServerOption {
	return grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: pings.Time / 2})
}

type wantedPart struct {
	Ranges []placement.TokenRange `json:"ranges"`
	Fence  uint64                 `json:"fence,omitempty"`
}

// PeerCall is a call for AskPeer. It returns final if no other peer can go on after it,
// whatever its error. It runs begins once the peer has begun to answer, or at once if the
// peer may take its time. If that returns an error, AskPeer has given the peer up.
type PeerCall func(ctx context.Context, peer cefaspb.ReplicaClient, begins func() error) (final bool, err error)

// AskPeer makes a call about a part of a shard to a peer that has a replica of it: the leader
// if that answers soon, or else any other. An error that Moving accepts means that a peer
// answered, and does not have the part, or not yet.
func (m *Manager) AskPeer(ctx context.Context, sh *Shard, part pebble.Part, call PeerCall) error {
	peers := m.candidatePeersForShard(sh)
	if len(peers) == 0 {
		if leader := leaderOf(sh); sh.Raft != nil && (leader == "" || leader == m.cfg.SelfID) {
			return status.Errorf(codes.Unavailable, "cluster: shard %d has no leader yet", sh.ID) // it can be this node in a moment
		}
		return fmt.Errorf("cluster: shard %d has no reachable peer (voters=%v nonVoters=%v)", sh.ID, sh.Voters, sh.NonVoters)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if part.Owns == nil {
		raw, err := json.Marshal(wantedPart{Ranges: part.Ranges, Fence: sh.Fence})
		if err != nil {
			return err
		}
		ctx = metadata.AppendToOutgoingContext(ctx, partHeader, string(raw))
	}
	ask := func(p peerCandidate, only bool) (final bool, err error) {
		conn, err := m.peerWriteConn(ctx, p.id, p.addr)
		if err != nil {
			return false, status.Errorf(codes.Unavailable, "dial peer %s: %v", p.id, err)
		}
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		begins := func() error { return nil }
		if !only {
			timer := time.AfterFunc(peerWait, func() { cancel(errNoAnswer) })
			defer timer.Stop()
			begins = func() error {
				if !timer.Stop() {
					return errNoAnswer
				}
				return nil
			}
		}
		if final, err = call(ctx, cefaspb.NewReplicaClient(conn), begins); err != nil {
			if errors.Is(context.Cause(ctx), errNoAnswer) {
				err = errNoAnswer
			}
			err = fmt.Errorf("shard %d on peer %s (%s): %w", sh.ID, p.id, p.addr, err)
		}
		return final, err
	}
	var behind, last error
	for i, p := range peers {
		final, err := ask(p, i == len(peers)-1)
		if err == nil || final || ctx.Err() != nil {
			return err
		}
		switch status.Code(err) {
		case codes.Aborted, codes.NotFound: // the peer may not know the shard yet
			behind = err
		case codes.Unavailable:
			if last != nil {
				err = fmt.Errorf("%w; %v", last, err)
			}
			last = err
		default:
			return err
		}
	}
	if behind != nil {
		return fmt.Errorf("%w: %v", ErrReplicaBehind, behind)
	}
	return fmt.Errorf("cluster: shard %d unreachable: %w", sh.ID, last)
}

// ScanPeer visits the rows of a part of a shard that has no replica on this node. It
// visits the rows that the peer sends, which may also be of other partitions.
func (m *Manager) ScanPeer(ctx context.Context, sh *Shard, part pebble.Part, table string, visit func(*cefaspb.Item) (more bool, err error)) error {
	var stopped error // by visit
	err := m.AskPeer(ctx, sh, part, func(ctx context.Context, peer cefaspb.ReplicaClient, begins func() error) (started bool, err error) {
		stream, err := peer.ScanShard(ctx, &cefaspb.ScanShardRequest{Table: table, ShardId: sh.ID})
		if err != nil {
			return false, err
		}
		for {
			item, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return started, nil
			}
			if err == nil && !started {
				err = begins()
			}
			if err != nil {
				return started, err
			}
			started = true
			var more bool
			if more, stopped = visit(item); stopped != nil || !more {
				return true, nil
			}
		}
	})
	if err == nil {
		err = stopped
	}
	return err
}

// WantedPart returns the part of a shard that a peer asks for with AskPeer, nil
// for all its rows, and checks that this node has a replica which has got its rows.
func (m *Manager) WantedPart(ctx context.Context, sh *Shard) (*pebble.Part, error) {
	if !sh.HasReplica() {
		return nil, m.Local(sh)
	}
	want := wantedPart{Fence: sh.Fence}
	asked := false
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		for _, raw := range md.Get(partHeader) {
			if err := json.Unmarshal([]byte(raw), &want); err != nil {
				return nil, fmt.Errorf("header %s: %w", partHeader, err)
			}
			asked = true
		}
	}
	// The peer can know of a newer placement than this node.
	if sh.Storage.Ownership().Epoch() < max(want.Fence, sh.Fence) {
		return nil, fmt.Errorf("%w (shard %d)", ErrReplicaBehind, sh.ID)
	}
	if !asked {
		return nil, nil
	}
	return &pebble.Part{Ranges: want.Ranges}, nil
}

type peerCandidate struct {
	id   string
	addr string
}

// candidatePeersForShard returns the ordered set of peers worth trying
// for a ScanShard call on the given shard: leader first (if known and
// not self), then remaining voters, then non-voters. Peers without a
// known gRPC address are dropped — without an address there is no way
// to dial them.
func (m *Manager) candidatePeersForShard(sh *Shard) []peerCandidate {
	self := m.cfg.SelfID
	addrs := m.cfg.PeerGRPCAddrs

	seen := make(map[string]struct{}, len(sh.Voters)+len(sh.NonVoters))
	out := make([]peerCandidate, 0, len(sh.Voters)+len(sh.NonVoters))

	add := func(id string) {
		if id == "" || id == self {
			return
		}
		if _, dup := seen[id]; dup {
			return
		}
		addr, ok := addrs[id]
		if !ok || addr == "" {
			return
		}
		seen[id] = struct{}{}
		out = append(out, peerCandidate{id: id, addr: addr})
	}

	add(leaderOf(sh))
	add(sh.LeaderHint)
	for _, v := range sh.Voters {
		add(v)
	}
	for _, nv := range sh.NonVoters {
		add(nv)
	}
	return out
}

func (m *Manager) dialer() peerDialer {
	if m.peerDialer != nil {
		return m.peerDialer
	}
	opts := m.cfg.PeerDialOptions
	if opts == nil {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	// While gRPC tries to connect, calls wait, by default for up to 20 s. After that they fail
	// at once, also for up to 2 minutes after the peer is back.
	opts = append(slices.Clone(opts), grpc.WithKeepaliveParams(pings), grpc.WithConnectParams(grpc.ConnectParams{
		MinConnectTimeout: 3 * time.Second,
		Backoff:           backoff.Config{BaseDelay: 100 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
	}))
	return func(_ context.Context, addr string) (*grpc.ClientConn, error) { return grpc.NewClient(addr, opts...) }
}
