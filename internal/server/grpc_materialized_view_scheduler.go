package server

import (
	"context"
	"sync"
	"time"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// mvScheduler refreshes the SCHEDULED and FAST views when their interval has elapsed
// since the last refresh, and builds the derived tables that follow the writes if their
// build did not end. Those of an earlier version have no rows to read before they are built
// again, so it does that for ON_DEMAND views too, which otherwise refresh only on request.
//
// It looks every 30 s, and every second while a node runs an earlier version. Only one node
// does this, the one that can record that it did: the leader of shard 0. A new one begins at
// once.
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
		if !m.leads() || !m.srv.learnUpgraded(ctx) {
			timer.Reset(soon)
			continue
		}
		timer.Reset(m.interval)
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
	add := func(name string, refresh func(ctx context.Context, name string) (int64, error)) {
		refreshes = append(refreshes, func(ctx context.Context) { _, _ = refresh(ctx, name) })
	}
	now := time.Now().Unix()
	for _, mv := range m.srv.cat.ListViews("") {
		d, mode := mv.Derivation, mv.RefreshPolicy.Mode
		timed := mode == types.RefreshModeScheduled || mode == types.RefreshModeFast
		switch {
		case mv.Status == types.MVStatusPaused:
		case d.Created == 0, mode == types.RefreshModeEager && d.Built < d.Generation, timed && dueForRefreshUnix(mv, now):
			if mode == types.RefreshModeFast { // incremental, from the changelog
				add(mv.Name, m.srv.refreshFast)
			} else {
				add(mv.Name, m.srv.rebuild)
			}
		}
	}
	for _, gi := range m.srv.cat.ListGlobalIndexes("") {
		if d := gi.Derivation; !gi.Paused && (d.Created == 0 || d.Built < d.Generation) {
			add(gi.Name, m.srv.rebuild)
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
