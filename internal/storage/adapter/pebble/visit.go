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
	lower, upper := storage.PrefixPrimaryAll(table)
	return d.visitRowsCtx(ctx, table, lower, upper, false, visit)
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
	return d.visitRowsCtx(ctx, table, lower, upper, r.Desc, func(key, row []byte) (bool, error) {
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
// last key to the first when desc is set.
func (d *DB) visitRowsCtx(ctx context.Context, table string, lower, upper []byte, desc bool, visit RowVisitor) error {
	if d.memoryHasTable(table) {
		return d.runReadCtx(ctx, func() error {
			return d.memoryVisit(table, lower, upper, desc, visit)
		})
	}
	td, err := d.visibilityDescriptor(table)
	if err != nil {
		return err
	}
	return d.iterate(ctx, lower, upper, desc, func(key, row []byte) (bool, error) {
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

// GSIReader reads the GSI entries that one shard has.
type GSIReader interface {
	VisitGSI(td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, r KeyRange, visit RowVisitor) error
}

// GSIShards returns the readers that together have every GSI entry: here, the
// DB itself.
func (d *DB) GSIShards() ([]GSIReader, error) { return []GSIReader{d}, nil }

// OwnedGSI returns a reader that skips the rows whose partition key owns
// rejects.
func (d *DB) OwnedGSI(owns func(pk []byte) bool) GSIReader { return ownedGSI{d, owns} }

type ownedGSI struct {
	db   *DB
	owns func(pk []byte) bool
}

func (o ownedGSI) VisitGSI(td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, r KeyRange, visit RowVisitor) error {
	return o.db.visitGSICtx(context.Background(), td, idxName, gsiPKVal, r, o.owns, visit)
}

// VisitGSI streams the rows of one GSI partition in index sort key order.
// INCLUDE / ALL projections give the projected row; KEYS_ONLY costs one Get
// of the primary row per entry.
func (d *DB) VisitGSI(td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, r KeyRange, visit RowVisitor) error {
	return d.visitGSICtx(context.Background(), td, idxName, gsiPKVal, r, nil, visit)
}

// visitGSICtx reads only the rows whose partition key owns accepts; nil
// accepts all.
func (d *DB) visitGSICtx(ctx context.Context, td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, r KeyRange, owns func(pk []byte) bool, visit RowVisitor) error {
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
	// The GSI bucket is hash8(gsi_pk): keep only items of this gsi_pk.
	// An INCLUDE projection may omit the gsi_pk attribute; then the
	// primary row decides.
	match := func(ptrPK, ptrSK, row []byte) (bool, error) {
		if owns != nil && !owns(ptrPK) {
			return false, nil
		}
		t, pk, ok, err := storage.EncodedKeyAttr(row, descriptor.KeySchema.PK)
		if err != nil {
			return false, err
		}
		if ok {
			return t == gsiPKVal.T && bytes.Equal(pk, gsiPK), nil
		}
		primary, err := d.getNoLane(storage.KeyPrimary(td.Name, ptrPK, ptrSK))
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
	return d.visitIndexCtx(ctx, td, lower, upper, r.Desc, inRange, match, visit)
}

// visitIndexCtx streams the rows that the index entries in [lower, upper)
// point to. INCLUDE / ALL pointers avoid the dereference Get by carrying the
// projected row. inRange, when set, sees each index key before that Get.
// match drops the entries that a hashed index bucket shares with another
// partition; it gets the pointer's primary PK/SK bytes and the row.
func (d *DB) visitIndexCtx(ctx context.Context, td types.TableDescriptor, lower, upper []byte, desc bool, inRange func(key []byte) bool, match func(ptrPK, ptrSK, row []byte) (bool, error), visit RowVisitor) error {
	return d.iterate(ctx, lower, upper, desc, func(key, value []byte) (bool, error) {
		if inRange != nil && !inRange(key) {
			return true, nil
		}
		pk, sk, row, mode, err := storage.DecodeProjectedPointer(value)
		if err != nil {
			return false, fmt.Errorf("decode pointer: %w", err)
		}
		if len(td.TextIndexes) > 0 && td.TTLAttribute != "" {
			raw, err := d.getNoLane(storage.KeyPrimary(td.Name, pk, sk))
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
			row, err = d.Get(storage.KeyPrimary(td.Name, pk, sk))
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
		ok, err := match(pk, sk, row)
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

// iterate calls visit for each key in [lower, upper), from the last to the
// first when desc is set. It takes turns in the read lane, but reads one
// snapshot: the iterator stays open from the first turn to the last.
func (d *DB) iterate(ctx context.Context, lower, upper []byte, desc bool, visit RowVisitor) error {
	d.reads.RLock()
	defer d.reads.RUnlock()
	var (
		it    *pebbledb.Iterator
		next  func() bool
		valid bool
	)
	defer func() {
		if it != nil {
			it.Close()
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
				if it, err = d.iterNoLane(lower, upper); err != nil {
					return err
				}
				if desc {
					next, valid = it.Prev, it.Last()
				} else {
					next, valid = it.Next, it.First()
				}
			}
			start := time.Now()
			for n := 1; valid; n++ {
				if more, err := visit(it.Key(), it.Value()); err != nil || !more {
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
