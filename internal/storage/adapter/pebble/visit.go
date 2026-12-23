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

// KeyRange is the part of a partition a read visits, and in which order.
type KeyRange struct {
	// Low / High, when their type is not AttrNull, constrain the sort key
	// to [Low, High).
	Low, High types.AttributeValue
	// Desc visits from the last sort key to the first.
	Desc bool
	// After, in a read of a GSI partition, leaves out what comes before a key that an
	// earlier visit got, and this key.
	After []byte
}

func (r KeyRange) bytes() (low, high []byte, err error) {
	if r.Low.T != types.AttrNull {
		if low, err = storage.AttrCanonicalBytes(r.Low); err != nil {
			return nil, nil, fmt.Errorf("SK low: %w", err)
		}
	}
	if r.High.T != types.AttrNull {
		if high, err = storage.AttrCanonicalBytes(r.High); err != nil {
			return nil, nil, fmt.Errorf("SK high: %w", err)
		}
	}
	return low, high, nil
}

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
	db   *DB
	part *Part // nil: those that the store owns
}

// Part returns a reader of some partitions.
func (d *DB) Part(part Part) PartReader { return PartReader{d, &part} }

// Owned returns a reader of all the partitions that the store owns.
func (d *DB) Owned() PartReader { return PartReader{db: d} }

// VisitTableCtx streams the rows of a table in key order.
func (r PartReader) VisitTableCtx(ctx context.Context, table string, visit RowVisitor) error {
	lower, upper := storage.PrefixPrimaryAll(table)
	var mine *Part
	return r.db.visitRowsCtx(ctx, table, lower, upper, false, func(before owned) (err error) {
		mine, err = r.db.checkPart(before, r.part)
		return err
	}, func(key, row []byte) (bool, error) {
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
	low, high, err := r.bytes()
	if err != nil {
		return err
	}
	if ks.SK == "" && (low != nil || high != nil) {
		return fmt.Errorf("table %q has no sort key", table)
	}
	lower, upper := storage.RangePrimaryBySK(table, pk, low, high)
	owner := func(before owned) error { return d.checkOwner(before, lower) }
	return d.visitRowsCtx(ctx, table, lower, upper, r.Desc, owner, func(key, row []byte) (bool, error) {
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

// visitRowsCtx streams the visible primary rows in [lower, upper), from the
// last key to the first when desc is set. owner is that of a scan.
func (d *DB) visitRowsCtx(ctx context.Context, table string, lower, upper []byte, desc bool, owner func(owned) error, visit RowVisitor) error {
	if d.memoryHasTable(table) {
		return d.runReadCtx(ctx, func() error {
			before := d.own()
			rows := d.memorySorted(table, lower, upper, desc)
			if err := owner(before); err != nil {
				return err
			}
			for _, r := range rows {
				if more, err := visit([]byte(r.key), r.row); err != nil || !more {
					return err
				}
			}
			return nil
		})
	}
	td, err := d.visibilityDescriptor(table)
	if err != nil {
		return err
	}
	return d.iterate(ctx, scan{lower: lower, upper: upper, desc: desc, owner: owner}, func(_ pebbledb.Reader, key, row []byte) (bool, error) {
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
// INCLUDE / ALL projections give the projected row; KEYS_ONLY costs one Get
// of the primary row per entry.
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
	low, high, err := r.bytes()
	if err != nil {
		return fmt.Errorf("gsi %w", err)
	}
	if descriptor.KeySchema.SK == "" && (low != nil || high != nil) {
		return fmt.Errorf("gsi %q has no sort key", idxName)
	}
	inRange := func(key []byte) bool {
		sk := storage.GSIKeySK(td.Name, idxName, key)
		return bytes.Compare(sk, low) >= 0 && (high == nil || bytes.Compare(sk, high) < 0)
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
	lower, upper := storage.RangeGSIBySK(td.Name, idxName, gsiPK, low, high)
	switch {
	case r.After != nil && r.Desc:
		upper = r.After
	case r.After != nil:
		lower = append(bytes.Clone(r.After), 0)
	}
	return d.visitIndexCtx(ctx, td, scan{lower: lower, upper: upper, desc: r.Desc, owner: owner}, inRange, match, visit)
}

// indexMatch says whether the row that an index entry points to is one of those
// to return. snap is what the read reads from.
type indexMatch func(snap pebbledb.Reader, ptrPK, ptrSK, row []byte) (bool, error)

// visitIndexCtx streams the rows that the index entries of a scan point to, as
// one snapshot has both. INCLUDE / ALL pointers avoid the dereference Get by
// carrying the projected row. inRange, when set, sees each index key before that
// Get. match drops the entries that a hashed index bucket shares with another
// partition; it gets the pointer's primary PK/SK bytes and the row.
func (d *DB) visitIndexCtx(ctx context.Context, td types.TableDescriptor, s scan, inRange func(key []byte) bool, match indexMatch, visit RowVisitor) error {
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
		if mode == "KEYS_ONLY" {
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
	owner func(before owned) error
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
		snap  pebbledb.Reader = d.db
		it    *pebbledb.Iterator
		next  func() bool
		valid bool
	)
	defer func() {
		if it != nil {
			it.Close()
		}
		if snap != pebbledb.Reader(d.db) {
			snap.Close()
		}
	}()
	for done := false; !done; {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.stopCh:
			return pebbledb.ErrClosed
		default:
		}
		err := d.runReadCtx(ctx, func() (err error) {
			if it == nil {
				before := d.own()
				if s.gets {
					snap = d.db.NewSnapshot()
				}
				if it, err = snap.NewIter(&pebbledb.IterOptions{LowerBound: s.lower, UpperBound: s.upper}); err != nil {
					return err
				}
				if err := s.owner(before); err != nil {
					return err
				}
				if s.desc {
					next, valid = it.Prev, it.Last()
				} else {
					next, valid = it.Next, it.First()
				}
			}
			start := time.Now()
			for n := 1; valid; n++ {
				if more, err := visit(snap, it.Key(), it.Value()); err != nil || !more {
					done = true
					return err
				}
				valid = next()
				if n%16 == 0 && time.Since(start) > readTurn {
					runtime.Gosched()
					return nil
				}
			}
			done = true
			return it.Error()
		})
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
