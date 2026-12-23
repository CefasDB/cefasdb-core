package cluster

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/routing"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
)

// A view is a placement with the shards that this node has under it. It never
// changes: the node follows a new placement by switching to another view, so what
// a request reads from one belongs together.
type view struct {
	cat    placement.PlacementCatalog
	router *routing.Router
	shards []*Shard // by ID
}

var placementSystemKey = []byte(storage.Namespace + "cluster/placement")

var errClosed = errors.New("cluster: the manager is closed")

// followRetry is how long the node waits before it tries again to follow a
// placement, or to give the lead of a shard to another node.
const followRetry = 250 * time.Millisecond

// follow makes the node use a placement, unless it already uses one as new.
func (m *Manager) follow(cat placement.PlacementCatalog) error {
	m.followMu.Lock()
	defer m.followMu.Unlock()
	if cat.Epoch <= m.now.Load().cat.Epoch {
		return nil
	}
	return m.use(cat)
}

// use switches to a placement, after it opens the shards that the node has under
// it and lacks now. The caller holds followMu.
func (m *Manager) use(cat placement.PlacementCatalog) error {
	if m.closed {
		return errClosed
	}
	cat = cat.Clone()
	cat.Normalize()
	router, err := routing.NewRouterFromCatalog(cat)
	if err != nil {
		return err
	}
	now := m.now.Load()
	if len(cat.Shards) < len(now.shards) {
		return fmt.Errorf("cluster: placement shard count %d is less than open shards %d", len(cat.Shards), len(now.shards))
	}
	next := &view{cat: cat, router: router, shards: make([]*Shard, len(cat.Shards))}
	var opened []*Shard
	for i, meta := range cat.Shards {
		sh := shardFromPlacement(meta, m.cfg.SelfID)
		next.shards[i] = sh
		if i < len(now.shards) {
			old := now.shards[i]
			sh.Storage, sh.RaftStorage, sh.Raft = old.Storage, old.RaftStorage, old.Raft
		}
		if sh.Storage != nil || !m.keeps(sh) {
			continue
		}
		if err := m.openShard(sh, len(cat.Shards)); err != nil {
			for _, sh := range opened {
				_ = m.closeShard(sh)
			}
			return fmt.Errorf("open shard %d: %w", sh.ID, err)
		}
		opened = append(opened, sh)
	}
	for _, sh := range opened {
		for _, f := range m.onOpen {
			f(sh)
		}
	}
	m.now.Store(next)
	if err := placement.SavePlacementFile(m.placementPath, cat); err != nil {
		// The node reads the placement from shard 0 too, once that is open.
		fmt.Fprintf(m.cfg.LogOutput, "cluster: save placement file: %v\n", err)
	}
	return nil
}

// keeps reports whether this node must have a replica of a shard.
func (m *Manager) keeps(sh *Shard) bool {
	return m.mux == nil && len(m.cfg.Peers) == 0 || sh.member()
}

// OnOpen runs f for every shard that has a replica on this node: now for those
// that are open, and before they serve requests for those that will be.
func (m *Manager) OnOpen(f func(*Shard)) {
	m.followMu.Lock()
	defer m.followMu.Unlock()
	m.onOpen = append(m.onOpen, f)
	for _, sh := range m.now.Load().shards {
		if sh.Storage != nil {
			f(sh)
		}
	}
}

// RefreshPlacement makes the node use the placement that its replica of shard 0
// has. The node does so by itself soon after another one publishes it. A request
// does not need this: what it meets on a shard tells it to follow the placement
// (see Route).
func (m *Manager) RefreshPlacement() error {
	shard0 := m.now.Load().shards[0].Storage
	if shard0 == nil {
		return nil
	}
	if last := m.refreshed.Load(); last != nil {
		if same, err := shard0.HasValue(placementSystemKey, *last); err != nil || same {
			return err
		}
	}
	raw, err := shard0.Get(placementSystemKey)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil // nobody has changed the first placement
	}
	if err != nil {
		return err
	}
	cat, err := placement.ParsePlacement(raw)
	if err != nil {
		return err
	}
	if err := m.follow(cat); err != nil {
		return err
	}
	m.refreshed.Store(&raw)
	return nil
}

// followShard0 follows each placement as soon as this node's replica of shard 0
// has it, whatever node published it. So the replicas of a new shard are there
// when they are needed.
func (m *Manager) followShard0(ctx context.Context) {
	var failed string
	var moving []uint32 // the shards whose leads this node helps to bring together
	attempts := 0       // that failed
	for {
		var again <-chan time.Time
		if err := m.RefreshPlacement(); err != nil {
			if msg := err.Error(); msg != failed {
				failed = msg
				fmt.Fprintf(m.cfg.LogOutput, "cluster: follow placement: %v\n", err)
			}
			again = time.After(followRetry)
		} else {
			failed = ""
		}
		if now := m.gatherLeads(&attempts); now != nil {
			moving, again = now, time.After(followRetry<<min(attempts, 4))
		} else if moving != nil {
			m.startLeaderHintReconciliation(leaderHintReturnWindow, moving...)
			moving, attempts = nil, 0
		}
		select {
		case <-ctx.Done():
			return
		case <-m.wake:
		case <-again:
		}
	}
}
