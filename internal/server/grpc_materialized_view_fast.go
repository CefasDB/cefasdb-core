package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// fastRefreshBatchLimit is how many change records one FAST refresh applies. The next
// one goes on from there.
const fastRefreshBatchLimit = 4096

// refreshFast applies to a view what changed in the base table since the last refresh.
// It reads the change log, so its cost does not depend on the size of the table. If the
// log does not tell all, it rebuilds the view: the first time, after the retention removed
// a part, and when a record has no old image of the row, which only a stream with
// OLD_IMAGE or NEW_AND_OLD_IMAGES has. With several shards it always rebuilds the view,
// since each has its own log.
func (s *GRPCServer) refreshFast(ctx context.Context, view string) (rows int64, err error) {
	mv, err := s.cat.DescribeView(view)
	if err != nil {
		return 0, mapStorageErr(err)
	}
	if mv.RefreshPolicy.Mode != types.RefreshModeFast {
		return 0, status.Errorf(codes.FailedPrecondition, "view %s not in FAST mode", view)
	}
	t, ok := s.cat.DerivedTable(view)
	if !ok {
		return 0, mapStorageErr(types.ErrTableNotFound)
	}
	return s.rebuilds.do(ctx, t, func() (generation uint64, rows int64, err error) {
		if s.manager != nil {
			return s.runRebuild(ctx, view)
		}
		cursor, err := s.readMVCursor(view)
		if err != nil {
			return 0, 0, err
		}
		// The view will have every change up to here.
		head := s.db.SettledChangeIndex()
		ops, last, n, err := s.fastOps(t, cursor, head)
		if errors.Is(err, errLogTooShort) {
			generation, rows, err := s.runRebuild(ctx, view)
			if err == nil {
				err = s.writeMVCursor(view, head)
			}
			return generation, rows, err
		}
		if err != nil {
			return 0, 0, err
		}
		if err := s.db.WriteDerived(ops); err != nil {
			return 0, 0, err
		}
		if last != cursor {
			if err := s.writeMVCursor(view, last); err != nil {
				return 0, n, err
			}
		}
		return t.Generation, n, s.cat.EndRebuild(t, nil)
	})
}

var errLogTooShort = errors.New("the change log does not have every change since the last refresh")

// fastOps returns what the records after cursor change in a view, up to head or to a limit,
// and the last record that it used.
func (s *GRPCServer) fastOps(t *derived.Table, cursor, head uint64) (ops []derived.Op, last uint64, n int64, err error) {
	if cursor == 0 {
		return nil, 0, 0, errLogTooShort
	}
	var records []pebble.ChangeRecord
	if cursor < head {
		if records, err = s.db.ChangeRecordsAfter(t.Base, cursor, head, 0); err != nil {
			return nil, 0, 0, fmt.Errorf("read change log: %w", err)
		}
	}
	// The retention can have removed some until now.
	stats, err := s.db.StreamRetentionStats(t.Base)
	if err != nil {
		return nil, 0, 0, err
	}
	if stats.OldestSequence > 0 && cursor+1 < stats.OldestSequence {
		return nil, 0, 0, errLogTooShort
	}
	last = max(cursor, head)
	if len(records) > fastRefreshBatchLimit {
		records = records[:fastRefreshBatchLimit]
		last = records[len(records)-1].Index
	}
	for _, rec := range records {
		if rec.OldItem == nil && rec.OpKind != string(pebble.ChangeEventInsert) {
			return nil, 0, 0, errLogTooShort
		}
		var now types.Item
		if rec.Op == pebble.ChangePut {
			now = rec.Item
		}
		changes, err := t.Changes(rec.OldItem, now)
		if err != nil {
			return nil, 0, 0, err
		}
		ops = append(ops, changes...)
	}
	return ops, last, int64(len(records)), nil
}

func (s *GRPCServer) readMVCursor(name string) (uint64, error) {
	raw, err := s.db.Get(storage.KeyMVRefreshCursor(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read mv cursor: %w", err)
	}
	if len(raw) != 8 {
		return 0, fmt.Errorf("mv cursor: invalid length %d", len(raw))
	}
	return binary.BigEndian.Uint64(raw), nil
}

func (s *GRPCServer) writeMVCursor(name string, index uint64) error {
	return s.db.Set(storage.KeyMVRefreshCursor(name), binary.BigEndian.AppendUint64(nil, index))
}
