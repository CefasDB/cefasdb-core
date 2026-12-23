package server

import (
	"context"
	"sync"
	"time"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// mvScheduler refreshes the SCHEDULED and FAST views when their interval has elapsed
// since the last refresh, and builds the derived tables whose build did not end: the node
// stopped, or an older version made them. It looks every 30 s. ON_DEMAND views refresh
// only on request.
//
// Only one node does this, the one that can record that it did: the leader of shard 0. A
// new one begins at once.
type mvScheduler struct {
	srv      *GRPCServer
	interval time.Duration

	stop  context.CancelFunc
	ended <-chan struct{}
}

func newMVScheduler(srv *GRPCServer, interval time.Duration) *mvScheduler {
	if interval <= 0 {
		interval = 30 * time.Second
	}
	return &mvScheduler{srv: srv, interval: interval}
}

// Start kicks off the scheduler goroutine, which ends with Stop, and at the latest when
// the store closes.
func (m *mvScheduler) Start() {
	stopped, stop := context.WithCancel(context.Background())
	m.stop = stop
	m.ended = m.srv.db.Go(func(ctx context.Context) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(stopped, cancel)()
		m.loop(ctx)
	})
}

// Stop interrupts the refreshes that are running and waits for their end.
// Idempotent.
func (m *mvScheduler) Stop() {
	m.stop()
	<-m.ended
}

func (m *mvScheduler) loop(ctx context.Context) {
	var refreshes sync.WaitGroup
	defer refreshes.Wait()
	soon := min(m.interval, time.Second)
	timer := time.NewTimer(soon)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if m.leads() {
			timer.Reset(m.interval)
			refreshes.Go(func() { m.srv.learnUpgraded(ctx) })
		} else {
			timer.Reset(soon)
		}
		for _, refresh := range m.due() {
			refreshes.Go(func() { refresh(ctx) })
		}
	}
}

func (m *mvScheduler) leads() bool { return m.srv.cluster == nil || m.srv.cluster.IsLeader() }

// due returns a refresh for each view that needs one. They have their own
// single-flight.
func (m *mvScheduler) due() (refreshes []func(ctx context.Context)) {
	if !m.leads() {
		return nil
	}
	rebuild := func(name string) {
		refreshes = append(refreshes, func(ctx context.Context) { _, _ = m.srv.rebuild(ctx, name) })
	}
	now := time.Now().Unix()
	for _, mv := range m.srv.cat.ListViews("") {
		d := mv.Derivation
		switch {
		case mv.Status == types.MVStatusPaused:
		case mv.RefreshPolicy.Mode == types.RefreshModeEager && d.Built < max(d.Generation, 1):
			rebuild(mv.Name)
		case !dueForRefreshUnix(mv, now):
		case mv.RefreshPolicy.Mode == types.RefreshModeScheduled:
			rebuild(mv.Name)
		case mv.RefreshPolicy.Mode == types.RefreshModeFast: // incremental, from the changelog
			refreshes = append(refreshes, func(ctx context.Context) { _, _ = m.srv.refreshFast(ctx, mv.Name) })
		}
	}
	for _, gi := range m.srv.cat.ListGlobalIndexes("") {
		if d := gi.Derivation; !gi.Paused && d.Built < max(d.Generation, 1) {
			rebuild(gi.Name)
		}
	}
	return refreshes
}

// dueForRefresh decides whether the view's interval has elapsed
// since the last successful refresh. A view that has never been
// refreshed (LastRefreshAtUnix == 0) fires immediately; otherwise
// we wait at least IntervalSeconds.
func dueForRefreshUnix(mv types.MaterializedViewDescriptor, nowUnix int64) bool {
	if mv.RefreshPolicy.IntervalSeconds <= 0 {
		return false
	}
	if mv.LastRefreshAtUnix == 0 {
		return true
	}
	return nowUnix-mv.LastRefreshAtUnix >= mv.RefreshPolicy.IntervalSeconds
}
