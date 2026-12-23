package cluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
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

// ErrNoPeerAddr is that of a request to a node without a gRPC address in the configuration
// of this one.
var ErrNoPeerAddr = errors.New("cluster: the node is not in cluster.grpcPeers")

// EachPeer runs do for every other node of the cluster at the same time, and returns the
// error for each, nil or not.
func (m *Manager) EachPeer(ctx context.Context, do func(ctx context.Context, peer *grpc.ClientConn) error) map[string]error {
	errs := make(map[string]error)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for id, addr := range m.peers() {
		wg.Go(func() {
			err := ErrNoPeerAddr
			if addr != "" {
				var conn *grpc.ClientConn
				if conn, err = m.peerWriteConn(ctx, id, addr); err == nil {
					err = do(ctx, conn)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			errs[id] = err
		})
	}
	wg.Wait()
	return errs
}

// EveryPeerHasAddr says whether EachPeer can ask every other node.
func (m *Manager) EveryPeerHasAddr() bool {
	for _, addr := range m.peers() {
		if addr == "" {
			return false
		}
	}
	return true
}

// peers returns the gRPC addresses of the other nodes, "" if the configuration has none.
func (m *Manager) peers() map[string]string {
	addrs := make(map[string]string)
	for id := range m.cfg.Peers {
		addrs[id] = ""
	}
	maps.Copy(addrs, m.cfg.PeerGRPCAddrs)
	delete(addrs, m.cfg.SelfID)
	return addrs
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
