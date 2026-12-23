package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/placement"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// peerDialer is overridable so tests can swap real gRPC dials for an
// in-process bufconn or a fake. Production uses dialPeerGRPC.
type peerDialer func(ctx context.Context, addr string) (*grpc.ClientConn, error)

func dialPeerGRPC(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
}

// partHeader is the gRPC header that asks a peer for a part of a shard. A peer of
// an older version ignores it and sends all the rows it has.
const partHeader = "cefas-shard-part"

type wantedPart struct {
	Ranges []placement.TokenRange `json:"ranges"`
	Fence  uint64                 `json:"fence,omitempty"`
}

// ScanPeer visits the rows of a part of a shard that has no replica on this node,
// from a peer that has one: its leader if that answers, or else any other. It visits
// the rows that the peer sends, which may also be of other partitions.
//
// Another peer cannot go on where one stopped, so a peer that fails after its first
// row fails the scan. Before that, an error that Moving accepts means that a peer
// answered, and does not have the part, or not yet.
func (m *Manager) ScanPeer(ctx context.Context, sh *Shard, part pebble.Part, table string, visit func(*cefaspb.Item) (more bool, err error)) error {
	peers := m.candidatePeersForShard(sh)
	if len(peers) == 0 {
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
	var behind, last error
	for _, p := range peers {
		started, err := m.scanFromPeer(ctx, p, sh.ID, table, visit)
		if err == nil || started || ctx.Err() != nil {
			return err
		}
		switch status.Code(err) {
		case codes.Aborted, codes.NotFound: // the peer may not know the shard yet
			behind = err
		case codes.Unavailable:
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

func (m *Manager) scanFromPeer(ctx context.Context, p peerCandidate, shardID uint32, table string, visit func(*cefaspb.Item) (bool, error)) (started bool, err error) {
	conn, err := m.peerWriteConn(ctx, p.id, p.addr)
	if err != nil {
		return false, status.Errorf(codes.Unavailable, "dial peer %s: %v", p.id, err)
	}
	stream, err := cefaspb.NewReplicaClient(conn).ScanShard(ctx, &cefaspb.ScanShardRequest{Table: table, ShardId: shardID})
	if err != nil {
		return false, err
	}
	for {
		item, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return started, nil
		}
		if err != nil {
			return started, fmt.Errorf("peer %s (%s) ScanShard(%s, %d): %w", p.id, p.addr, table, shardID, err)
		}
		started = true
		if more, err := visit(item); err != nil || !more {
			return true, err
		}
	}
}

// WantedPart returns the part of a shard that a peer asks for with ScanPeer, nil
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
	return dialPeerGRPC
}
