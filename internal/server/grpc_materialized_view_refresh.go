package server

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/tracing"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// refreshSingleFlight guards a single in-flight RefreshComplete per
// view. Concurrent attempts coalesce on the same channel; a long
// refresh in progress short-circuits subsequent triggers without
// returning an error so the scheduler can keep its cadence.
var refreshSingleFlight = struct {
	mu      sync.Mutex
	pending map[string]chan struct{}
}{
	pending: map[string]chan struct{}{},
}

// RefreshMaterializedView is the operator-facing RPC: invoke a
// REFRESH COMPLETE for a named view regardless of its policy. Used
// by ON_DEMAND views, by ad-hoc operator triggers (CLI in PR C), and
// by the scheduler (MV-7) for SCHEDULED views.
func (s *GRPCServer) RefreshMaterializedView(ctx context.Context, req *cefaspb.RefreshMaterializedViewRequest) (*cefaspb.RefreshMaterializedViewResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "RefreshMaterializedView")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableCreate); err != nil {
		return nil, err
	}
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}
	rows, err := s.refreshComplete(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	return &cefaspb.RefreshMaterializedViewResponse{RowsIndexed: rows}, nil
}

// refreshComplete is the in-process driver: re-derives every base row
// into the MV and overwrites the MV's rows. Single-flight per view
// name. Updates LastRefreshAtUnix + Status on success; flags Failed
// on error so the next tick or RPC retries.
func (s *GRPCServer) refreshComplete(ctx context.Context, viewName string) (int64, error) {
	mv, err := s.cat.DescribeView(viewName)
	if err != nil {
		return 0, mapStorageErr(err)
	}

	// Single-flight: if another goroutine is refreshing the same
	// view, wait on its result rather than starting a parallel
	// rebuild. Reduces wasted IO and avoids overwriting in
	// inconsistent order.
	refreshSingleFlight.mu.Lock()
	if existing, busy := refreshSingleFlight.pending[viewName]; busy {
		refreshSingleFlight.mu.Unlock()
		select {
		case <-existing:
			return 0, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	done := make(chan struct{})
	refreshSingleFlight.pending[viewName] = done
	refreshSingleFlight.mu.Unlock()
	defer func() {
		refreshSingleFlight.mu.Lock()
		delete(refreshSingleFlight.pending, viewName)
		refreshSingleFlight.mu.Unlock()
		close(done)
	}()

	return s.runCompleteRefresh(ctx, mv)
}

// runCompleteRefresh drives a COMPLETE rescan + status transitions
// without re-entering refreshSingleFlight. Callers that already
// hold the single-flight (e.g. refreshFast's stale-cursor
// fallback in #541) invoke this directly to avoid self-deadlock.
func (s *GRPCServer) runCompleteRefresh(ctx context.Context, mv types.MaterializedViewDescriptor) (int64, error) {
	// Update status → building so observability sees the rebuild in
	// progress. A node that cannot do this, such as one that does not lead,
	// could not record the refresh either.
	if err := s.setViewStatus(mv.Name, types.MVStatusBuilding); err != nil {
		return 0, err
	}
	rows, err := s.driveRefresh(ctx, mv)
	if err != nil {
		_ = s.setViewStatus(mv.Name, types.MVStatusFailed)
		return rows, err
	}
	return rows, s.setViewStatus(mv.Name, types.MVStatusActive)
}

// setViewStatus records how a refresh goes: active means that it is complete. A view
// that somebody pauses, even during the refresh, stays paused.
func (s *GRPCServer) setViewStatus(view, status string) error {
	_, err := s.cat.ChangeView(view, func(mv *types.MaterializedViewDescriptor) error {
		if status == types.MVStatusActive {
			mv.LastRefreshAtUnix = time.Now().Unix()
		}
		if mv.Status != types.MVStatusPaused {
			mv.Status = status
		}
		return nil
	})
	if err != nil {
		return mapStorageErr(err)
	}
	return nil
}

// driveRefresh writes the view row of every row of the base table.
func (s *GRPCServer) driveRefresh(ctx context.Context, mv types.MaterializedViewDescriptor) (int64, error) {
	return s.deriveAll(ctx, mv.BaseTable, func(base types.Item) types.Item {
		return deriveMVItem(mv, base)
	}, func(ops []pebble.BatchOp) error {
		if err := s.writeView(ctx, mv, ops); err != nil {
			return fmt.Errorf("mv %s write: %w", mv.Name, err)
		}
		return nil
	})
}
