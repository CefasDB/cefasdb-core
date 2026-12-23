package cluster

import (
	"context"
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// peerWriterCache caches one *grpc.ClientConn per peer SelfID so the
// cross-shard write path does not pay a dial + handshake on every
// cascade bucket. Connections are lazily opened on first use and
// closed by Manager.Close().
type peerWriterCache struct {
	mu    sync.RWMutex
	conns map[string]*grpc.ClientConn
}

// LeaderEndpoint resolves the node that the placement names as the leader
// of a shard into routing information the caller can act on. isSelf=true
// means that it is this one, which should write directly to its pebble.DB;
// isSelf=false means the caller should forward via grpcAddr.
//
// Returns an error when the leader hint is empty, or the leader's gRPC
// address is not configured.
func (m *Manager) LeaderEndpoint(sh *Shard) (peerID, grpcAddr string, isSelf bool, err error) {
	hint := sh.LeaderHint
	if hint == "" {
		return "", "", false, fmt.Errorf("cluster: shard %d has no leader hint", sh.ID)
	}
	if hint == m.cfg.SelfID {
		return hint, "", true, nil
	}
	addr, ok := m.cfg.PeerGRPCAddrs[hint]
	if !ok || addr == "" {
		return "", "", false, fmt.Errorf("cluster: shard %d leader %s has no gRPC address", sh.ID, hint)
	}
	return hint, addr, false, nil
}

// peerWriteConn returns a cached gRPC connection to peerID, dialing
// addr on first access. Subsequent calls with the same peerID reuse
// the same conn — gRPC handles per-call multiplexing internally.
func (m *Manager) peerWriteConn(ctx context.Context, peerID, addr string) (*grpc.ClientConn, error) {
	m.peerWriters.mu.RLock()
	conn := m.peerWriters.conns[peerID]
	m.peerWriters.mu.RUnlock()
	if conn != nil {
		return conn, nil
	}
	m.peerWriters.mu.Lock()
	defer m.peerWriters.mu.Unlock()
	if conn := m.peerWriters.conns[peerID]; conn != nil {
		return conn, nil
	}
	conn, err := m.dialer()(ctx, addr)
	if err != nil {
		return nil, err
	}
	if m.peerWriters.conns == nil {
		m.peerWriters.conns = make(map[string]*grpc.ClientConn)
	}
	m.peerWriters.conns[peerID] = conn
	return conn, nil
}

// BatchWriteItemToPeer forwards a BatchWriteItem call to the given peer
// over the cached gRPC connection. The caller resolved peerID + addr
// via LeaderEndpoint; this method just dials (or reuses) and invokes.
func (m *Manager) BatchWriteItemToPeer(ctx context.Context, peerID, addr string, req *cefaspb.BatchWriteItemRequest) error {
	conn, err := m.peerWriteConn(ctx, peerID, addr)
	if err != nil {
		return fmt.Errorf("dial peer %s: %w", peerID, err)
	}
	_, err = cefaspb.NewCefasClient(conn).BatchWriteItem(ctx, req)
	return err
}

// BatchWriteMVToPeer forwards an MV cascade bucket to the peer that
// owns the routed shard. The receiver applies the ops without raft —
// MVs are RF=1 by design (see Replica.BatchWriteMV in cefas.proto).
func (m *Manager) BatchWriteMVToPeer(ctx context.Context, peerID, addr string, req *cefaspb.BatchWriteMVRequest) error {
	return m.toReplica(ctx, peerID, addr, func(peer cefaspb.ReplicaClient) error {
		_, err := peer.BatchWriteMV(ctx, req)
		return err
	})
}

// AtomicUpdateMVToPeer forwards aggregate-MV counter deltas to the
// peer that owns the routed view row.
func (m *Manager) AtomicUpdateMVToPeer(ctx context.Context, peerID, addr string, req *cefaspb.AtomicUpdateMVRequest) error {
	return m.toReplica(ctx, peerID, addr, func(peer cefaspb.ReplicaClient) error {
		_, err := peer.AtomicUpdateMV(ctx, req)
		return err
	})
}

// BatchWriteGIToPeer forwards a global-index cascade bucket. Same
// RF=1 contract as BatchWriteMVToPeer; see Replica.BatchWriteGI.
func (m *Manager) BatchWriteGIToPeer(ctx context.Context, peerID, addr string, req *cefaspb.BatchWriteGIRequest) error {
	return m.toReplica(ctx, peerID, addr, func(peer cefaspb.ReplicaClient) error {
		_, err := peer.BatchWriteGI(ctx, req)
		return err
	})
}

// toReplica runs a call to the peer. When that answers with ABORTED, because the
// partitions move or it routes by another placement, the error is one that Moving
// accepts: the caller must route again.
func (m *Manager) toReplica(ctx context.Context, peerID, addr string, call func(cefaspb.ReplicaClient) error) error {
	conn, err := m.peerWriteConn(ctx, peerID, addr)
	if err != nil {
		return fmt.Errorf("dial peer %s: %w", peerID, err)
	}
	err = call(cefaspb.NewReplicaClient(conn))
	if status.Code(err) == codes.Aborted {
		return fmt.Errorf("%w: peer %s: %v", ErrReplicaBehind, peerID, err)
	}
	return err
}

// PeerDescribeView calls DescribeMaterializedView on the named peer
// to confirm the catalog entry has propagated. Returns nil when the
// peer's catalog can resolve the view; gRPC NotFound surfaces as a
// distinct error so the caller can retry until raft catches up.
func (m *Manager) PeerDescribeView(ctx context.Context, peerID, name string) error {
	addr, ok := m.cfg.PeerGRPCAddrs[peerID]
	if !ok || addr == "" {
		return fmt.Errorf("peer %s: no gRPC address", peerID)
	}
	conn, err := m.peerWriteConn(ctx, peerID, addr)
	if err != nil {
		return fmt.Errorf("dial peer %s: %w", peerID, err)
	}
	_, err = cefaspb.NewCefasClient(conn).DescribeMaterializedView(ctx, &cefaspb.DescribeMaterializedViewRequest{Name: name})
	return err
}

// PeerIDs returns every peer's SelfID excluding the local node.
// Empty when single-node or when no PeerGRPCAddrs are configured.
func (m *Manager) PeerIDs() []string {
	self := m.cfg.SelfID
	out := make([]string, 0, len(m.cfg.PeerGRPCAddrs))
	for id := range m.cfg.PeerGRPCAddrs {
		if id == self {
			continue
		}
		out = append(out, id)
	}
	return out
}

// closePeerWriters tears down every cached peer connection. Called from
// Manager.Close().
func (m *Manager) closePeerWriters() {
	m.peerWriters.mu.Lock()
	defer m.peerWriters.mu.Unlock()
	for _, conn := range m.peerWriters.conns {
		if conn != nil {
			_ = conn.Close()
		}
	}
	m.peerWriters.conns = nil
}
