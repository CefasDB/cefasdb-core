package server

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// applyGlobalIndexPut runs every GlobalIndex attached to td against
// the just-written base item. Phase 2 of epic #509 — mirror of the
// MV eager hook (#491 + #535/#537 cross-shard cascade).
//
// Limitation (locked in ADR 0005 §3 for Phase 2): when the indexed
// column is not part of the base table's key schema, an update that
// changes its value cannot evict the old index entry without a
// prior read. v1 leaves stale pointers; the Phase 4 rebuild (#513)
// reconciles. Same constraint MV carries today.
func (s *GRPCServer) applyGlobalIndexPut(ctx context.Context, td types.TableDescriptor, item types.Item) error {
	if len(td.GlobalIndexes) == 0 || s.cat == nil {
		return nil
	}
	for _, idxName := range td.GlobalIndexes {
		gi, err := s.cat.DescribeGlobalIndex(idxName)
		if err != nil {
			return status.Errorf(codes.Internal, "gi lookup %s: %v", idxName, err)
		}
		if gi.Paused {
			continue
		}
		giItem := deriveGIItem(gi, td.KeySchema, item)
		if giItem == nil {
			continue
		}
		started := time.Now()
		if err := s.writeGlobalIndex(ctx, gi, td.KeySchema.PK, []pebble.BatchOp{{Op: pebble.BatchOpPut, Item: giItem}}); err != nil {
			return status.Errorf(codes.Internal, "gi %s write: %v", gi.Name, err)
		}
		s.giObserveDuration(gi.Name, "put", started)
	}
	return nil
}

// applyGlobalIndexDelete cascades a base delete to every attached
// global index. Derives the index key from baseKey via deriveGIItem;
// when IndexedColumn is not in the base key the call no-ops (the
// rebuild path #513 reconciles).
func (s *GRPCServer) applyGlobalIndexDelete(ctx context.Context, td types.TableDescriptor, baseKey types.Item) error {
	if len(td.GlobalIndexes) == 0 || s.cat == nil {
		return nil
	}
	for _, idxName := range td.GlobalIndexes {
		gi, err := s.cat.DescribeGlobalIndex(idxName)
		if err != nil {
			return status.Errorf(codes.Internal, "gi lookup %s: %v", idxName, err)
		}
		if gi.Paused {
			continue
		}
		giItem := deriveGIItem(gi, td.KeySchema, baseKey)
		if giItem == nil {
			continue
		}
		giKey := giKeyOnly(giItem, gi.IndexedColumn, td.KeySchema.PK)
		started := time.Now()
		if err := s.writeGlobalIndex(ctx, gi, td.KeySchema.PK, []pebble.BatchOp{{Op: pebble.BatchOpDelete, Key: giKey}}); err != nil {
			return status.Errorf(codes.Internal, "gi %s delete: %v", gi.Name, err)
		}
		s.giObserveDuration(gi.Name, "delete", started)
	}
	return nil
}

// applyGlobalIndexBatch fans out a BatchWriteItem's worth of puts +
// deletes to every attached GI. Coalesces per (gi, shard) bucket
// and dispatches in parallel through the cross-shard plumbing
// shared with MV (#535 / #537).
func (s *GRPCServer) applyGlobalIndexBatch(ctx context.Context, td types.TableDescriptor, ops []pebble.BatchOp) error {
	if len(td.GlobalIndexes) == 0 || s.cat == nil {
		return nil
	}
	for _, idxName := range td.GlobalIndexes {
		gi, err := s.cat.DescribeGlobalIndex(idxName)
		if err != nil {
			return status.Errorf(codes.Internal, "gi lookup %s: %v", idxName, err)
		}
		if gi.Paused {
			continue
		}
		if err := s.applyGlobalIndexBatchOneIndex(ctx, td, gi, ops); err != nil {
			return err
		}
	}
	return nil
}

func (s *GRPCServer) applyGlobalIndexBatchOneIndex(ctx context.Context, td types.TableDescriptor, gi types.GlobalIndexDescriptor, ops []pebble.BatchOp) error {
	giOps := make([]pebble.BatchOp, 0, len(ops))
	for _, op := range ops {
		switch op.Op {
		case pebble.BatchOpPut:
			giItem := deriveGIItem(gi, td.KeySchema, op.Item)
			if giItem == nil {
				continue
			}
			giOps = append(giOps, pebble.BatchOp{Op: pebble.BatchOpPut, Item: giItem})
		case pebble.BatchOpDelete:
			giItem := deriveGIItem(gi, td.KeySchema, op.Key)
			if giItem == nil {
				continue
			}
			giOps = append(giOps, pebble.BatchOp{
				Op:  pebble.BatchOpDelete,
				Key: giKeyOnly(giItem, gi.IndexedColumn, td.KeySchema.PK),
			})
		}
	}
	started := time.Now()
	if err := s.writeGlobalIndex(ctx, gi, td.KeySchema.PK, giOps); err != nil {
		return status.Errorf(codes.Internal, "gi %s: %v", gi.Name, err)
	}
	s.giObserveDuration(gi.Name, "batch", started)
	return nil
}

// deriveGIItem builds the pointer-row item from a base mutation.
// Includes the indexed column value, the base PK (so reads can
// hydrate the full base on demand), and any projected columns.
// Returns nil when the base item lacks the indexed column or the
// base PK — the cascade then no-ops for that op.
func deriveGIItem(gi types.GlobalIndexDescriptor, baseKS types.KeySchema, base types.Item) types.Item {
	if base == nil {
		return nil
	}
	idxVal, ok := base[gi.IndexedColumn]
	if !ok {
		return nil
	}
	baseKey, hasBaseKey := base[baseKS.PK]
	if !hasBaseKey {
		return nil
	}
	out := types.Item{
		gi.IndexedColumn: idxVal,
		baseKS.PK:        baseKey,
	}
	for _, a := range gi.ProjectedColumns {
		if a == gi.IndexedColumn || a == baseKS.PK {
			continue
		}
		if v, ok := base[a]; ok {
			out[a] = v
		}
	}
	return out
}

func giKeyOnly(item types.Item, indexedCol, baseKeyCol string) types.Item {
	out := make(types.Item, 2)
	if v, ok := item[indexedCol]; ok {
		out[indexedCol] = v
	}
	if v, ok := item[baseKeyCol]; ok {
		out[baseKeyCol] = v
	}
	return out
}

func giSyntheticTableDescriptor(gi types.GlobalIndexDescriptor, basePKCol string) types.TableDescriptor {
	sk := basePKCol
	if sk == "" {
		sk = "_base_pk"
	}
	return types.TableDescriptor{
		Name:      gi.Name,
		KeySchema: types.KeySchema{PK: gi.IndexedColumn, SK: sk},
	}
}

func (s *GRPCServer) giObserveDuration(idx, op string, started time.Time) {
	if s.metrics == nil {
		return
	}
	s.metrics.Observe("gi_"+op, idx, "ok", time.Since(started).Seconds())
}
