package server

import (
	"context"
	"sync"
	"time"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// mvScheduler iterates SCHEDULED materialized views, invoking
// refreshComplete when each view's interval has elapsed since the
// last refresh.
//
// One goroutine per server. Tick cadence is fixed at 30s; this is
// the smallest window an operator can ask for is REFRESH EVERY 30
// SECONDS, anything finer would burn CPU on busy polling. ON_DEMAND
// views are not scheduled — they only refresh via the explicit RPC.
//
// The scheduler delegates the single-flight guard to
// refreshSingleFlight (defined alongside refreshComplete), so a
// long-running refresh blocks subsequent scheduled triggers for the
// same view without blocking other views.
//
// Only one node refreshes the views, the one that can record that it did: the
// leader of shard 0.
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

// Start kicks off the scheduler goroutine. Call it once. It ends with Stop, and at
// the latest when the store closes.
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
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, refresh := range m.due() {
				refreshes.Go(func() { refresh(ctx) })
			}
		}
	}
}

// due returns a refresh for each view that needs one. They have their own
// single-flight.
func (m *mvScheduler) due() (refreshes []func(ctx context.Context)) {
	if m.srv.cluster != nil && !m.srv.cluster.IsLeader() {
		return nil
	}
	now := time.Now().Unix()
	for _, mv := range m.srv.cat.ListViews("") {
		if mv.Status == types.MVStatusPaused || !dueForRefreshUnix(mv, now) {
			continue
		}
		switch mv.RefreshPolicy.Mode {
		case types.RefreshModeScheduled: // complete rescan
			refreshes = append(refreshes, func(ctx context.Context) { _, _ = m.srv.refreshComplete(ctx, mv.Name) })
		case types.RefreshModeFast: // incremental, from the changelog
			refreshes = append(refreshes, func(ctx context.Context) { _, _ = m.srv.refreshFast(ctx, mv.Name) })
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
