package cluster

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"google.golang.org/grpc"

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
// over the cached gRPC connection.
func (m *Manager) BatchWriteItemToPeer(ctx context.Context, peerID, addr string, req *cefaspb.BatchWriteItemRequest) error {
	conn, err := m.peerWriteConn(ctx, peerID, addr)
	if err != nil {
		return fmt.Errorf("dial peer %s: %w", peerID, err)
	}
	_, err = cefaspb.NewCefasClient(conn).BatchWriteItem(ctx, req)
	return err
}

// EachPeer runs do for every other node at the same time, and returns their errors.
func (m *Manager) EachPeer(ctx context.Context, do func(ctx context.Context, id string, peer *grpc.ClientConn) error) error {
	ids := m.PeerIDs()
	errs := make([]error, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Go(func() {
			conn, err := m.peerWriteConn(ctx, id, m.cfg.PeerGRPCAddrs[id])
			if err == nil {
				err = do(ctx, id, conn)
			}
			errs[i] = err
		})
	}
	wg.Wait()
	return errors.Join(errs...)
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
