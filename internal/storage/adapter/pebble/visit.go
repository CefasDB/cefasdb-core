package pebble

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// RowVisitor receives the rows of a read one at a time, still encoded: a
// caller that drops a row, or only counts it, does not pay to decode it.
// key and row are valid only during the call and must not be modified. The
// read stops when more is false or err is set. A visitor must not start
// another read: it could wait for a Close that waits for this one.
type RowVisitor func(key, row []byte) (more bool, err error)

// VisitTable streams every row of a table in key order.
func (d *DB) VisitTable(table string, visit RowVisitor) error {
	return d.VisitTableCtx(context.Background(), table, visit)
}

// VisitTableCtx is VisitTable through the request's service level read lane.
func (d *DB) VisitTableCtx(ctx context.Context, table string, visit RowVisitor) error {
	return d.Owned().VisitTableCtx(ctx, table, visit)
}

// PartReader reads some partitions of a store. A read fails with ErrNotOwner or
// ErrLoading, before it visits any row, if the store does not have them all.
type PartReader struct {
	db      *DB
	part    *Part        // nil: those that the store owns
	between func() error // see Between
}

// Part returns a reader of some partitions.
func (d *DB) Part(part Part) PartReader { return PartReader{db: d, part: &part} }

// Owned returns a reader of all the partitions that the store owns.
func (d *DB) Owned() PartReader { return PartReader{db: d} }

// Between returns a reader of tables and views for a visitor that keeps rows, as to send them
// to a client, and do, which takes them. do can wait for the client: it runs when the read
// holds no worker of the read lane. A visitor that waited itself would keep a worker, so some
// clients that stop reading would stop every other read. do runs again after the last row.
func (r PartReader) Between(do func() error) PartReader {
	r.between = do
	return r
}

// VisitTableCtx streams the rows of a table in key order.
func (r PartReader) VisitTableCtx(ctx context.Context, table string, visit RowVisitor) error {
	lower, upper := storage.PrefixPrimaryAll(table)
	var mine *Part
	s := scan{lower: lower, upper: upper, between: r.between}
	s.owner = func(before owned) (err error) {
		mine, err = r.db.checkPart(before, r.part)
		return err
	}
	return r.db.visitRowsCtx(ctx, table, s, func(key, row []byte) (bool, error) {
		if mine != nil {
			if token, ok := storage.PrimaryTokenFromKey(key); !ok || !mine.Has(token) {
				return true, nil
			}
		}
		return visit(key, row)
	})
}

// ScanTableWithCtx is VisitTableCtx for decoded items.
func (r PartReader) ScanTableWithCtx(ctx context.Context, table string, visit func(types.Item) bool) error {
	return r.VisitTableCtx(ctx, table, decodeRows(visit))
}

// VisitPartition streams the rows of one partition in sort key order.
func (d *DB) VisitPartition(table string, ks types.KeySchema, pkVal types.AttributeValue, r KeyRange, visit RowVisitor) error {
	return d.visitPartitionCtx(context.Background(), table, ks, pkVal, r, visit)
}

func (d *DB) visitPartitionCtx(ctx context.Context, table string, ks types.KeySchema, pkVal types.AttributeValue, r KeyRange, visit RowVisitor) error {
	pk, err := storage.AttrCanonicalBytes(pkVal)
	if err != nil {
		return fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	if ks.SK == "" && r.Bounded() {
		return fmt.Errorf("table %q has no sort key", table)
	}
	lower, upper, err := storage.RangePrimary(table, ks, pk, r)
	if err != nil {
		return fmt.Errorf("SK %q: %w", ks.SK, err)
	}
	owner := func(before owned) error { return d.checkOwner(before, lower) }
	return d.visitRowsCtx(ctx, table, scan{lower: lower, upper: upper, desc: r.Desc, owner: owner}, func(key, row []byte) (bool, error) {
		// The bucket is pk_hash8, which a colliding partition key shares.
		if ks.PK != "" {
			ok, err := storage.EncodedItemPKMatches(row, ks.PK, pkVal.T, pk)
			if err != nil {
				return false, fmt.Errorf("decode at key %q: %w", key, err)
			}
			if !ok {
				return true, nil
			}
		}
		return visit(key, row)
	})
}

// visitRowsCtx streams the visible primary rows of a scan.
func (d *DB) visitRowsCtx(ctx context.Context, table string, s scan, visit RowVisitor) error {
	if d.memoryHasTable(table) {
		return d.iterateMemory(ctx, table, s, visit)
	}
	td, err := d.visibilityDescriptor(table)
	if err != nil {
		return err
	}
	return d.iterate(ctx, s, func(_ pebbledb.Reader, key, row []byte) (bool, error) {
		if td.TTLAttribute != "" {
			item, err := storage.DecodeItemAttrs(row, []string{td.TTLAttribute})
			if err != nil {
				return false, fmt.Errorf("decode at key %q: %w", key, err)
			}
			if itemExpired(td, item, time.Now()) {
				return true, nil
			}
		}
		return visit(key, row)
	})
}

// GSIReader reads the GSI entries of some partitions of the table.
type GSIReader interface {
	VisitGSI(td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, r KeyRange, visit RowVisitor) error
}

// EachGSIPart runs read for the readers that together have every GSI entry: here,
// the DB itself.
func (d *DB) EachGSIPart(ctx context.Context, read func(context.Context, GSIReader) error) error {
	return read(ctx, d)
}

// VisitGSI streams the rows of one GSI partition in index sort key order.
// INCLUDE / ALL projections give the projected row; KEYS_ONLY, and r.Whole with
// INCLUDE, cost one Get of the primary row per entry.
func (d *DB) VisitGSI(td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, r KeyRange, visit RowVisitor) error {
	return d.Owned().VisitGSICtx(context.Background(), td, idxName, gsiPKVal, r, visit)
}

// VisitGSI is DB.VisitGSI for the rows of the reader's partitions.
func (p PartReader) VisitGSI(td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, r KeyRange, visit RowVisitor) error {
	return p.VisitGSICtx(context.Background(), td, idxName, gsiPKVal, r, visit)
}

// VisitGSICtx is VisitGSI through the request's service level read lane.
func (p PartReader) VisitGSICtx(ctx context.Context, td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, r KeyRange, visit RowVisitor) error {
	d := p.db
	descriptor, ok := findGSI(td, idxName)
	if !ok {
		return fmt.Errorf("table %q has no GSI named %q", td.Name, idxName)
	}
	gsiPK, err := storage.AttrCanonicalBytes(gsiPKVal)
	if err != nil {
		return fmt.Errorf("gsi PK: %w", err)
	}
	if descriptor.KeySchema.SK == "" && r.Bounded() {
		return fmt.Errorf("gsi %q has no sort key", idxName)
	}
	lower, upper, inRange, err := storage.RangeGSI(td.Name, idxName, td.KeySchema, gsiPK, r)
	if err != nil {
		return fmt.Errorf("gsi SK %q: %w", descriptor.KeySchema.SK, err)
	}
	var mine *Part
	owner := func(before owned) (err error) {
		mine, err = d.checkPart(before, p.part)
		return err
	}
	// The GSI bucket is hash8(gsi_pk): keep only items of this gsi_pk.
	// An INCLUDE projection may omit the gsi_pk attribute; then the
	// primary row decides.
	match := func(snap pebbledb.Reader, ptrPK, ptrSK, row []byte) (bool, error) {
		if mine != nil && !mine.Has(storage.TokenForPK(ptrPK)) {
			return false, nil
		}
		t, pk, ok, err := storage.EncodedKeyAttr(row, descriptor.KeySchema.PK)
		if err != nil {
			return false, err
		}
		if ok {
			return t == gsiPKVal.T && bytes.Equal(pk, gsiPK), nil
		}
		primary, err := d.getFrom(snap, storage.KeyPrimary(td.Name, ptrPK, ptrSK))
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if td.KeySchema.PK != "" {
			if ok, err := storage.EncodedItemPKMatches(primary, td.KeySchema.PK, storage.AnyPKType, ptrPK); err != nil || !ok {
				return false, err
			}
		}
		return storage.EncodedItemPKMatches(primary, descriptor.KeySchema.PK, gsiPKVal.T, gsiPK)
	}
	switch {
	case r.After != nil && r.Desc:
		upper = r.After
	case r.After != nil:
		lower = append(bytes.Clone(r.After), 0)
	}
	return d.visitIndexCtx(ctx, td, scan{lower: lower, upper: upper, desc: r.Desc, owner: owner}, r.Whole, inRange, match, visit)
}

// indexMatch says whether the row that an index entry points to is one of those
// to return. snap is what the read reads from.
type indexMatch func(snap pebbledb.Reader, ptrPK, ptrSK, row []byte) (bool, error)

// visitIndexCtx streams the rows that the index entries of a scan point to, as
// one snapshot has both. INCLUDE / ALL pointers avoid the dereference Get by
// carrying the projected row, unless the caller wants whole rows. inRange, when set,
// sees each index key before that Get. match drops the entries that a hashed index
// bucket shares with another partition; it gets the pointer's primary PK/SK bytes
// and the row.
func (d *DB) visitIndexCtx(ctx context.Context, td types.TableDescriptor, s scan, whole bool, inRange func(key []byte) bool, match indexMatch, visit RowVisitor) error {
	s.gets = true
	return d.iterate(ctx, s, func(snap pebbledb.Reader, key, value []byte) (bool, error) {
		if inRange != nil && !inRange(key) {
			return true, nil
		}
		pk, sk, row, mode, err := storage.DecodeProjectedPointer(value)
		if err != nil {
			return false, fmt.Errorf("decode pointer: %w", err)
		}
		if len(td.TextIndexes) > 0 && td.TTLAttribute != "" {
			raw, err := d.getFrom(snap, storage.KeyPrimary(td.Name, pk, sk))
			if errors.Is(err, ErrNotFound) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			primary, err := storage.DecodeItemAttrs(raw, []string{td.TTLAttribute})
			if err != nil {
				return false, err
			}
			if itemExpired(td, primary, time.Now()) {
				return true, nil
			}
		}
		if mode == "KEYS_ONLY" || whole && mode != "ALL" {
			row, err = d.getFrom(snap, storage.KeyPrimary(td.Name, pk, sk))
			if errors.Is(err, ErrNotFound) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			// The primary row may belong to a colliding partition key.
			if td.KeySchema.PK != "" {
				ok, err := storage.EncodedItemPKMatches(row, td.KeySchema.PK, storage.AnyPKType, pk)
				if err != nil {
					return false, fmt.Errorf("decode item: %w", err)
				}
				if !ok {
					return true, nil
				}
			}
		}
		ok, err := match(snap, pk, sk, row)
		if err != nil {
			return false, fmt.Errorf("decode %s item: %w", mode, err)
		}
		if !ok {
			return true, nil
		}
		return visit(key, row)
	})
}

// readTurn is how long a read runs before it lets others go first: it leaves
// its lane worker for the end of the queue, and yields the CPU. Short reads
// would otherwise wait for the last row of the long ones ahead of them. A
// switch costs about 6 µs, 2% of a turn.
const readTurn = 250 * time.Microsecond

// scan is a read of the keys in [lower, upper), from the last to the first when
// desc is set.
type scan struct {
	lower, upper []byte
	desc         bool
	gets         bool // the visitor reads other keys too
	// owner says whether the store had the rows of the scan. It runs once the
	// scan has its snapshot, and before the first visit.
	owner   func(before owned) error
	between func() error // see PartReader.Between
}

// iterate calls visit for each key of a scan. It takes turns in the read lane,
// but reads one snapshot, which visit gets for its own reads: the iterator stays
// open from the first turn to the last.
func (d *DB) iterate(ctx context.Context, s scan, visit func(snap pebbledb.Reader, key, value []byte) (more bool, err error)) error {
	d.reads.RLock()
	defer d.reads.RUnlock()
	if s.upper != nil && bytes.Compare(s.lower, s.upper) >= 0 {
		return s.owner(d.own()) // a client can ask for that, but Pebble does not take it
	}
	var (
		snap pebbledb.Reader = d.db
		it   *pebbledb.Iterator
		next func() bool
	)
	defer func() {
		if it != nil {
			it.Close()
		}
		if snap != pebbledb.Reader(d.db) {
			snap.Close()
		}
	}()
	return d.inTurns(ctx, s.between, func() (more bool, err error) {
		if it == nil {
			before := d.own()
			if s.gets {
				snap = d.db.NewSnapshot()
			}
			if it, err = snap.NewIter(&pebbledb.IterOptions{LowerBound: s.lower, UpperBound: s.upper}); err != nil {
				return false, err
			}
			if err := s.owner(before); err != nil {
				return false, err
			}
			if s.desc {
				next, more = it.Prev, it.Last()
			} else {
				next, more = it.Next, it.First()
			}
		} else {
			more = next()
		}
		if !more {
			return false, it.Error()
		}
		return visit(snap, it.Key(), it.Value())
	})
}

// iterateMemory is iterate for the rows of a table that is in memory.
func (d *DB) iterateMemory(ctx context.Context, table string, s scan, visit RowVisitor) error {
	var rows []memRow
	begun := false
	return d.inTurns(ctx, s.between, func() (more bool, err error) {
		if !begun {
			begun = true
			before := d.own()
			rows = d.memorySorted(table, s.lower, s.upper, s.desc)
			if err := s.owner(before); err != nil {
				return false, err
			}
		}
		if len(rows) == 0 {
			return false, nil
		}
		row := rows[0]
		rows = rows[1:]
		return visit([]byte(row.key), row.row)
	})
}

// inTurns calls step in the read lane until it wants no more, and between after each turn.
func (d *DB) inTurns(ctx context.Context, between func() error, step func() (more bool, err error)) error {
	for more := true; more; {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.stopCh:
			return pebbledb.ErrClosed
		default:
		}
		err := d.runReadCtx(ctx, func() (err error) {
			start := time.Now()
			for n := 1; ; n++ {
				if more, err = step(); err != nil || !more {
					return err
				}
				if n%16 == 0 && time.Since(start) > readTurn {
					runtime.Gosched()
					return nil
				}
			}
		})
		if err == nil && between != nil {
			err = between()
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// view runs read on one snapshot of the store. owner is that of a scan.
func (d *DB) view(owner func(before owned) error, read func(snap *pebbledb.Snapshot) error) error {
	d.reads.RLock()
	defer d.reads.RUnlock()
	select {
	case <-d.stopCh:
		return pebbledb.ErrClosed
	default:
	}
	before := d.own()
	snap := d.db.NewSnapshot()
	defer snap.Close()
	if err := owner(before); err != nil {
		return err
	}
	return read(snap)
}

// decodeRows adapts a visitor of decoded items.
func decodeRows(visit func(types.Item) bool) RowVisitor {
	return func(key, row []byte) (bool, error) {
		item, err := storage.DecodeItem(row)
		if err != nil {
			return false, fmt.Errorf("decode at key %q: %w", key, err)
		}
		return visit(item), nil
	}
}

// collectRows returns the first limit items that read visits; limit ≤ 0
// means all of them.
func collectRows(limit int, read func(RowVisitor) error) ([]types.Item, error) {
	var out []types.Item
	err := read(decodeRows(func(item types.Item) bool {
		out = append(out, item)
		return limit <= 0 || len(out) < limit
	}))
	if err != nil {
		return nil, err
	}
	return out, nil
}
