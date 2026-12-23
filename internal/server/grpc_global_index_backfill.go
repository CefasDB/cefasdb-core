package server

import (
	"context"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/catalog"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/tracing"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// rebuildGISingleFlight guards a concurrent RebuildGlobalIndex per
// name so a second invocation joins the in-flight rebuild instead
// of duplicating the scan.
var rebuildGISingleFlight = struct {
	mu      sync.Mutex
	pending map[string]chan struct{}
}{pending: make(map[string]chan struct{})}

// RebuildGlobalIndex scans the base table, derives a pointer row
// from every base item, and writes it to the index's owning shard.
// Pointer writes are upserts so the rebuild is idempotent and
// concurrent-safe with live mutations from the Phase 2 hook
// (last-writer-wins per (indexed value, base PK)).
//
// v1 limitation (locked in ADR 0005 §3): there is no resume cursor,
// so a crashed rebuild restarts from scratch. Idempotency keeps the
// data correct; only the cost is wasted.
func (s *GRPCServer) RebuildGlobalIndex(ctx context.Context, req *cefaspb.RebuildGlobalIndexRequest) (*cefaspb.RebuildGlobalIndexResponse, error) {
	_, span := tracing.Tracer().Start(ctx, "RebuildGlobalIndex")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableCreate); err != nil {
		return nil, err
	}
	rows, err := s.rebuildGlobalIndex(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	return &cefaspb.RebuildGlobalIndexResponse{RowsIndexed: rows}, nil
}

func (s *GRPCServer) rebuildGlobalIndex(ctx context.Context, name string) (int64, error) {
	if s.cat == nil {
		return 0, status.Error(codes.FailedPrecondition, "catalog not attached")
	}
	gi, err := s.cat.DescribeGlobalIndex(name)
	if err != nil {
		return 0, mapStorageErr(err)
	}
	base, err := s.cat.Describe(gi.BaseTable)
	if err != nil {
		return 0, mapStorageErr(err)
	}

	rebuildGISingleFlight.mu.Lock()
	if existing, busy := rebuildGISingleFlight.pending[name]; busy {
		rebuildGISingleFlight.mu.Unlock()
		select {
		case <-existing:
			return 0, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	done := make(chan struct{})
	rebuildGISingleFlight.pending[name] = done
	rebuildGISingleFlight.mu.Unlock()
	defer func() {
		rebuildGISingleFlight.mu.Lock()
		delete(rebuildGISingleFlight.pending, name)
		rebuildGISingleFlight.mu.Unlock()
		close(done)
	}()

	// Mark building → active on success / failed on error. An index that somebody
	// pauses meanwhile stays paused.
	setStatus := func(status string) error {
		_, err := s.cat.ChangeGlobalIndex(name, func(gi *types.GlobalIndexDescriptor) error {
			if gi.Paused {
				return catalog.NoChange
			}
			gi.Status = status
			return nil
		})
		return err
	}
	_ = setStatus(types.GlobalIndexStatusBuilding)
	rows, err := s.driveGIBackfill(ctx, gi, base)
	if err != nil {
		_ = setStatus(types.GlobalIndexStatusFailed)
		return rows, err
	}
	if err := setStatus(types.GlobalIndexStatusActive); err != nil {
		return rows, mapStorageErr(err)
	}
	return rows, nil
}

// driveGIBackfill writes the pointer row of every row of the base table.
func (s *GRPCServer) driveGIBackfill(ctx context.Context, gi types.GlobalIndexDescriptor, base types.TableDescriptor) (int64, error) {
	return s.deriveAll(ctx, gi.BaseTable, func(item types.Item) types.Item {
		return deriveGIItem(gi, base.KeySchema, item)
	}, func(ops []pebble.BatchOp) error {
		return s.writeGlobalIndex(ctx, gi, base.KeySchema.PK, ops)
	})
}
