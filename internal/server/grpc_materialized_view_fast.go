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
// log does not tell all, it rebuilds the view: the first time, if the table has no stream or
// got a new one, after the retention removed a part, and when a record does not tell which
// row of the view was there before. For that it needs the old image, which only a stream
// with OLD_IMAGE or NEW_AND_OLD_IMAGES has, or a view with no key attributes but those of
// the base table. With several shards it always rebuilds the view, since each has its own
// log.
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
		head, err := s.logHead(t.Base)
		if err != nil {
			return 0, 0, err
		}
		ops, last, n, err := s.fastOps(t, cursor, head)
		if errors.Is(err, errLogTooShort) {
			return s.runRebuild(ctx, view)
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
		return t.Generation, n, s.cat.EndRebuild(t, 0, nil)
	})
}

var errLogTooShort = errors.New("the change log does not have every change since the last refresh")

// mvCursor is how far a FAST view has followed the change log. The log has every change of
// the base table since then if it still has the same stream: without one, or while it has
// none, the changes are not there.
type mvCursor struct {
	index  uint64
	stream string // its ARN; "" is none
}

// logHead returns how far the change log of a table goes. Who reads the rows of the table
// from now on finds all changes up to there.
func (s *GRPCServer) logHead(table string) (mvCursor, error) {
	td, err := s.cat.Describe(table)
	if err != nil {
		return mvCursor{}, err
	}
	head := mvCursor{index: s.db.SettledChangeIndex()}
	if s.db.LogsStreams() {
		head.stream = td.LatestStreamArn
	}
	return head, nil
}

// skipLog is for a rebuild that begins. A FAST view goes on after it from where the change
// log is now, as soon as ended runs: what the log has from before would take the view back.
// If the rebuild does not end, the next refresh has to be one.
func (s *GRPCServer) skipLog(t *derived.Table) (ended func() error, err error) {
	mv, err := s.cat.DescribeView(t.Name)
	if err != nil || mv.RefreshPolicy.Mode != types.RefreshModeFast || s.manager != nil {
		return func() error { return nil }, nil // nobody reads the log for it
	}
	head, err := s.logHead(t.Base)
	if err == nil {
		err = s.writeMVCursor(t.Name, mvCursor{})
	}
	return func() error { return s.writeMVCursor(t.Name, head) }, err
}

// fastOps returns what the records after cursor change in a view, up to head or to a limit,
// and the last record that it used.
func (s *GRPCServer) fastOps(t *derived.Table, cursor, head mvCursor) (ops []derived.Op, last mvCursor, n int64, err error) {
	last = cursor
	if head.stream == "" || cursor.stream != head.stream {
		return nil, last, 0, errLogTooShort
	}
	var records []pebble.ChangeRecord
	if cursor.index < head.index {
		if records, err = s.db.ChangeRecordsAfter(t.Base, cursor.index, head.index, 0); err != nil {
			return nil, last, 0, fmt.Errorf("read change log: %w", err)
		}
	}
	// The retention can have removed some until now.
	stats, err := s.db.StreamRetentionStats(t.Base)
	if err != nil {
		return nil, last, 0, err
	}
	if stats.OldestSequence > 0 && cursor.index+1 < stats.OldestSequence {
		return nil, last, 0, errLogTooShort
	}
	last.index = max(cursor.index, head.index)
	if len(records) > fastRefreshBatchLimit {
		records = records[:fastRefreshBatchLimit]
		last.index = records[len(records)-1].Index
	}
	for _, rec := range records {
		before, now := rec.OldItem, types.Item(nil)
		if rec.Op == pebble.ChangePut {
			now = rec.Item
		}
		switch {
		case before != nil || rec.OpKind == string(pebble.ChangeEventInsert):
		case rec.Op == pebble.ChangeDelete && !rec.StreamRecord:
			continue // it found no row: the stream has only those that did
		case t.KeysOfBase():
			before = rec.Key
		default:
			return nil, last, 0, errLogTooShort
		}
		changes, err := t.Changes(before, now)
		if err != nil {
			return nil, last, 0, err
		}
		ops = append(ops, changes...)
	}
	return ops, last, int64(len(records)), nil
}

func (s *GRPCServer) readMVCursor(name string) (mvCursor, error) {
	raw, err := s.db.Get(storage.KeyMVRefreshCursor(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return mvCursor{}, nil
	}
	if err != nil {
		return mvCursor{}, fmt.Errorf("read mv cursor: %w", err)
	}
	if len(raw) < 8 {
		return mvCursor{}, fmt.Errorf("mv cursor: invalid length %d", len(raw))
	}
	return mvCursor{binary.BigEndian.Uint64(raw), string(raw[8:])}, nil // an earlier version did not write the stream
}

func (s *GRPCServer) writeMVCursor(name string, cursor mvCursor) error {
	return s.db.Set(storage.KeyMVRefreshCursor(name), append(binary.BigEndian.AppendUint64(nil, cursor.index), cursor.stream...))
}
