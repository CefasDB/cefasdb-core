package pebble

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/cespare/xxhash/v2"
	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// The functions of this file move the rows of a token range from one store to
// another. They write no change records, because the rows do not change, and they
// ignore who owns the range (see commitMoved).

// A batch of moved rows is one Raft entry.
const (
	movedBatchRows  = 512
	movedBatchBytes = 1 << 20
)

// MovedTable is a table whose rows move, with the derived tables that have what the rows
// give them.
type MovedTable struct {
	types.TableDescriptor
	Derived []*derived.Table
}

// ClearTables deletes the rows and index entries of every table.
func (d *DB) ClearTables() error {
	b := d.Batch()
	defer b.Close()
	lower, upper := storage.PrefixTables()
	if err := b.DeleteRange(lower, upper, nil); err != nil {
		return err
	}
	return d.commitMoved(b)
}

// CopyRange makes the rows that d has in a token range of a table the same as
// those of src, with their index entries and what they give to derived tables. It
// returns how many rows src has there, and how many it had to write: a second call
// writes only what changed since the first one. Both calls must get the same
// descriptor and the same tables.
func (d *DB) CopyRange(ctx context.Context, src *DB, td MovedTable, rng placement.TokenRange) (rows, written int64, err error) {
	w := newMovedRows(ctx, d, td)
	defer w.close()
	for _, bounds := range tokenBounds(td.Name, rng) {
		n, err := w.copy(src, bounds[0], bounds[1])
		rows += n
		if err != nil {
			return rows, w.rows, fmt.Errorf("copy table %q: %w", td.Name, err)
		}
	}
	if err := w.commit(); err != nil {
		return rows, w.rows, fmt.Errorf("copy table %q: %w", td.Name, err)
	}
	return rows, w.rows, nil
}

// CopyRows is CopyRange for the rows of a table with some primary keys, which must
// be sorted.
func (d *DB) CopyRows(ctx context.Context, src *DB, td MovedTable, keys []string) (written int64, err error) {
	w := newMovedRows(ctx, d, td)
	defer w.close()
	if err := w.copyRows(src, keys); err != nil {
		return w.rows, fmt.Errorf("copy table %q: %w", td.Name, err)
	}
	if err := w.commit(); err != nil {
		return w.rows, fmt.Errorf("copy table %q: %w", td.Name, err)
	}
	return w.rows, nil
}

// DropRange deletes the rows that d has in a token range of a table, with their
// index entries and what they gave to derived tables, and returns how many they were.
func (d *DB) DropRange(ctx context.Context, td MovedTable, rng placement.TokenRange) (int64, error) {
	// First: while the store has base rows of the range, those who read a derived table
	// leave out what they gave (see hasOthers).
	term, err := d.LeadTerm()
	if err != nil {
		return 0, err
	}
	for _, t := range td.Derived {
		job := derivedJob{d, t, term}
		if err := job.take(ctx, func(row storage.Derived) bool { return rng.Contains(row.Token()) }); err != nil {
			return 0, fmt.Errorf("%s: drop rows of table %q: %w", t, td.Name, err)
		}
	}
	td.Derived = nil
	w := newMovedRows(ctx, d, td)
	defer w.close()
	for _, bounds := range tokenBounds(td.Name, rng) {
		if err := w.drop(bounds[0], bounds[1]); err != nil {
			return w.rows, fmt.Errorf("drop rows of table %q: %w", td.Name, err)
		}
	}
	if err := w.commit(); err != nil {
		return w.rows, fmt.Errorf("drop rows of table %q: %w", td.Name, err)
	}
	return w.rows, nil
}

// ClearTable deletes the rows of a table, and those of the derived tables.
func (d *DB) ClearTable(td MovedTable) error {
	for _, t := range td.Derived {
		if err := d.DeleteTableData(t.Name); err != nil {
			return err
		}
	}
	return d.DeleteTableData(td.Name)
}

// A RangeSnapshot is the rows of a token range at one moment.
type RangeSnapshot struct {
	snap *pebbledb.Snapshot
	rng  placement.TokenRange
}

// SnapshotRange takes a snapshot. The caller must Close it.
func (d *DB) SnapshotRange(rng placement.TokenRange) *RangeSnapshot {
	return &RangeSnapshot{d.db.NewSnapshot(), rng}
}

func (s *RangeSnapshot) Close() error { return s.snap.Close() }

// Digest counts the rows of some tables, and sums them up: two snapshots with the
// same rows have the same digest, whatever the order of the tables.
func (s *RangeSnapshot) Digest(ctx context.Context, tables []MovedTable) (rows int64, sum uint64, err error) {
	h := xxhash.New()
	for _, td := range tables {
		for _, bounds := range tokenBounds(td.Name, s.rng) {
			it, err := s.snap.NewIter(&pebbledb.IterOptions{LowerBound: bounds[0], UpperBound: bounds[1]})
			if err != nil {
				return rows, sum, err
			}
			for ok := it.First(); ok && ctx.Err() == nil; ok = it.Next() {
				h.Reset()
				_, _ = h.Write(it.Key())
				_, _ = h.Write([]byte{0})
				_, _ = h.Write(it.Value())
				sum ^= h.Sum64()
				rows++
			}
			if err := errors.Join(ctx.Err(), it.Close()); err != nil {
				return rows, sum, err
			}
		}
	}
	return rows, sum, nil
}

// tokenBounds returns the key ranges of a token range: two, if it wraps around the
// end of the token space.
func tokenBounds(table string, rng placement.TokenRange) [][2][]byte {
	var out [][2][]byte
	for _, r := range rng.Unwrap() {
		lower, upper := storage.RangePrimaryByToken(table, r.Start, r.End)
		out = append(out, [2][]byte{lower, upper})
	}
	return out
}

// movedRows writes the rows of one table in batches.
type movedRows struct {
	ctx     context.Context
	db      *DB
	td      types.TableDescriptor
	indexed bool
	derived []*derived.Table
	batch   *pebbledb.Batch
	ops     []derived.Op
	pending int
	rows    int64
}

func newMovedRows(ctx context.Context, db *DB, td MovedTable) *movedRows {
	return &movedRows{
		ctx:     ctx,
		db:      db,
		td:      td.TableDescriptor,
		derived: td.Derived,
		batch:   db.Batch(),
		indexed: len(td.GSIs)+len(td.LSIs)+len(td.SpatialIndexes)+len(td.TextIndexes) > 0 ||
			td.TTLAttribute != "",
	}
}

func (w *movedRows) close() { _ = w.batch.Close() }

// copy makes the rows of w.db in [lower, upper) the same as those of src.
func (w *movedRows) copy(src *DB, lower, upper []byte) (rows int64, err error) {
	from, err := src.Iter(lower, upper)
	if err != nil {
		return 0, err
	}
	defer from.Close()
	to, err := w.db.Iter(lower, upper)
	if err != nil {
		return 0, err
	}
	defer to.Close()
	from.First()
	to.First()
	for from.Valid() || to.Valid() {
		var order int
		switch {
		case !to.Valid():
			order = -1
		case !from.Valid():
			order = 1
		default:
			order = bytes.Compare(from.Key(), to.Key())
		}
		switch {
		case order < 0:
			err = w.write(from.Key(), nil, from.Value())
		case order > 0:
			err = w.write(to.Key(), to.Value(), nil)
		case !bytes.Equal(from.Value(), to.Value()):
			err = w.write(from.Key(), to.Value(), from.Value())
		}
		if err != nil {
			return rows, err
		}
		if order <= 0 {
			rows++
			from.Next()
		}
		if order >= 0 {
			to.Next()
		}
	}
	return rows, errors.Join(from.Error(), to.Error())
}

func (w *movedRows) copyRows(src *DB, keys []string) error {
	bounds := tokenBounds(w.td.Name, placement.TokenRange{})[0]
	var its [2]*pebbledb.Iterator
	for i, db := range []*DB{w.db, src} {
		it, err := db.Iter(bounds[0], bounds[1])
		if err != nil {
			return err
		}
		defer it.Close()
		its[i] = it
	}
	for _, key := range keys {
		key := []byte(key)
		var rows [2][]byte // nil: no row
		for i, it := range its {
			if it.SeekGE(key) && bytes.Equal(it.Key(), key) {
				rows[i] = it.Value()
			}
			if err := it.Error(); err != nil {
				return err
			}
		}
		if !bytes.Equal(rows[0], rows[1]) {
			if err := w.write(key, rows[0], rows[1]); err != nil {
				return err
			}
		}
	}
	return nil
}

// drop deletes the rows of w.db in [lower, upper).
func (w *movedRows) drop(lower, upper []byte) error {
	it, err := w.db.Iter(lower, upper)
	if err != nil {
		return err
	}
	defer it.Close()
	for ok := it.First(); ok; ok = it.Next() {
		if err := w.write(it.Key(), it.Value(), nil); err != nil {
			return err
		}
	}
	return it.Error()
}

// write replaces the row prior by next, and its index entries. A nil row is one
// that does not exist.
func (w *movedRows) write(key, prior, next []byte) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	var err error
	if next == nil {
		err = w.batch.Delete(key, nil)
	} else {
		err = w.batch.Set(key, next, nil)
	}
	if err != nil {
		return err
	}
	if w.indexed || len(w.derived) > 0 {
		if err := w.writeIndexes(prior, next); err != nil {
			return fmt.Errorf("row %q: %w", key, err)
		}
	}
	w.rows++
	w.pending++
	if w.pending >= movedBatchRows || w.batch.Len() >= movedBatchBytes {
		return w.commit()
	}
	return nil
}

func (w *movedRows) writeIndexes(prior, next []byte) error {
	var items [2]types.Item
	for i, row := range [][]byte{prior, next} {
		if row == nil {
			continue
		}
		var err error
		if items[i], err = storage.DecodeItem(row); err != nil {
			return err
		}
	}
	for _, t := range w.derived {
		ops, err := t.Changes(items[0], items[1])
		if err != nil {
			return err
		}
		w.ops = append(w.ops, ops...)
	}
	ops, err := planIndexes(w.td, items[0], items[1])
	if err != nil {
		return err
	}
	if items[1] == nil {
		// The change log stays, but not the images of a row that is gone.
		if err := deleteNativeCustody(w.batch, w.td, items[0]); err != nil {
			return err
		}
	}
	return applyIndexOps(w.batch, ops)
}

// planIndexes returns the index entries that change when prior becomes next.
func planIndexes(td types.TableDescriptor, prior, next types.Item) ([]storage.IndexOp, error) {
	gsi, err := storage.PlanGSI(td.Name, td.KeySchema, td.GSIs, prior, next)
	if err != nil {
		return nil, fmt.Errorf("plan gsi: %w", err)
	}
	lsi, err := storage.PlanLSI(td.Name, td.KeySchema, td.LSIs, prior, next)
	if err != nil {
		return nil, fmt.Errorf("plan lsi: %w", err)
	}
	spatial, err := planSpatial(td.Name, td.KeySchema, td.SpatialIndexes, prior, next)
	if err != nil {
		return nil, fmt.Errorf("plan spatial: %w", err)
	}
	ttl, err := planTTL(td.Name, td.KeySchema, td.TTLAttribute, prior, next)
	if err != nil {
		// The row is older than the TTL setting, and its value is not a time.
		if ttl, err = planTTL(td.Name, td.KeySchema, td.TTLAttribute, prior, nil); err != nil {
			return nil, fmt.Errorf("plan ttl: %w", err)
		}
	}
	text, err := planText(td, prior, next)
	if err != nil {
		return nil, fmt.Errorf("plan text: %w", err)
	}
	return slices.Concat(gsi, lsi, spatial, ttl, text), nil
}

func (w *movedRows) commit() error {
	if w.pending == 0 {
		return nil
	}
	// A client's write would fail under write pressure.
	if err := w.db.waitForRoom(w.ctx); err != nil {
		return err
	}
	if len(w.ops) > 0 {
		defer w.db.lockDerived(w.ops)()
		if err := w.db.applyDerived(w.batch, w.ops); err != nil {
			return err
		}
	}
	if err := w.db.commitMoved(w.batch); err != nil {
		return err
	}
	w.batch.Reset()
	w.ops = nil
	w.pending = 0
	return nil
}

// waitForRoom waits while the store refuses writes because of too many.
func (d *DB) waitForRoom(ctx context.Context) error {
	for {
		err := d.checkWritePressure()
		if !errors.Is(err, ErrThrottled) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
