package pebble

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/writestats"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// PutOptions / DeleteOptions / QueryOptions / BatchOp / BatchOpKind
// and the BatchOp kind constants are aliased here so existing
// `pebble.X` references keep compiling. The canonical declarations
// live in internal/storage so they can be referenced by the
// Reader / Writer / Engine boundary interfaces without forcing
// callers to import the pebble adapter.
type (
	PutOptions    = storage.PutOptions
	DeleteOptions = storage.DeleteOptions
	QueryOptions  = storage.QueryOptions
	BatchOp       = storage.BatchOp
	BatchOpKind   = storage.BatchOpKind
	BatchCheck    = storage.BatchCheck
)

const (
	BatchOpPut    = storage.BatchOpPut
	BatchOpDelete = storage.BatchOpDelete
)

// extractKeyBytes pulls the canonical serialized PK and SK bytes from an
// Item for a given KeySchema. SK is allowed to be empty when the schema
// has no SK; otherwise the attribute must be present.
func extractKeyBytes(item types.Item, ks types.KeySchema) (pk, sk []byte, err error) {
	pkAttr, ok := item[ks.PK]
	if !ok {
		return nil, nil, fmt.Errorf("%w: PK %q", types.ErrMissingKey, ks.PK)
	}
	pk, err = storage.AttrCanonicalBytes(pkAttr)
	if err != nil {
		return nil, nil, fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	if ks.SK == "" {
		return pk, nil, nil
	}
	skAttr, ok := item[ks.SK]
	if !ok {
		return nil, nil, fmt.Errorf("%w: SK %q", types.ErrMissingKey, ks.SK)
	}
	sk, err = storage.AttrCanonicalBytes(skAttr)
	if err != nil {
		return nil, nil, fmt.Errorf("SK %q: %w", ks.SK, err)
	}
	return pk, sk, nil
}

// PutItem is the convenience wrapper used by code paths that do not
// care about GSIs or conditional writes. It composes a one-shot
// TableDescriptor and delegates to PutItemWith.
func (d *DB) PutItem(table string, ks types.KeySchema, item types.Item) error {
	return d.PutItemWith(types.TableDescriptor{Name: table, KeySchema: ks}, item, PutOptions{})
}

// PutItemWith writes (or overwrites) an item, maintaining every GSI
// declared in td and applying an optional ConditionExpression against
// the prior item.
//
// The whole operation lands in a single pebble.Batch so the primary
// write and every index pointer are atomic with respect to readers and
// (in Phase 4) the Raft log.
func (d *DB) PutItemWith(td types.TableDescriptor, item types.Item, opts PutOptions) error {
	return d.PutItemWithCtx(context.Background(), td, item, opts)
}

// PutItemWithCtx is PutItemWith with the caller's context plumbed for
// cancellation and observability. It must NOT take the write lane:
// PutItemWith ends in CommitBatch → Replicate → FSM → ApplyCommittedBatch,
// and ApplyCommittedBatch itself takes the write lane. Throttling the
// entry would re-enter the same lane from the FSM and deadlock under
// sustained load (#428 invariant; see lanes_test.go).
func (d *DB) PutItemWithCtx(ctx context.Context, td types.TableDescriptor, item types.Item, opts PutOptions) error {
	_ = ctx
	return d.putItemWithNoLane(td, item, opts)
}

func (d *DB) putItemWithNoLane(td types.TableDescriptor, item types.Item, opts PutOptions) error {
	if err := d.checkWritePressure(); err != nil {
		return err
	}
	if err := validateDescriptorItem(td, item); err != nil {
		return err
	}
	if err := validatePutItemCounters(td, nil, item, opts.AllowCounterWrite); err != nil {
		return err
	}
	pk, sk, err := extractKeyBytes(item, td.KeySchema)
	if err != nil {
		return err
	}
	primaryKey := storage.KeyPrimary(td.Name, pk, sk)
	if strings.TrimSpace(opts.Condition) != "" && d.repl != nil {
		if err := d.ReadBarrier(5 * time.Second); err != nil {
			return err
		}
	}
	started := d.writeStats.Start()
	guard := d.lockPrimaryKey(primaryKey)
	defer guard.unlock()
	d.writeStats.Since(writestats.Lock, started)
	return d.putItemLocked(td, item, opts, primaryKey, pk)
}

// putItemLocked is the body of a put. The caller holds
// the primary-key lock and has validated item.
func (d *DB) putItemLocked(td types.TableDescriptor, item types.Item, opts PutOptions, primaryKey, pk []byte) error {
	prepared := d.writeStats.Start()
	// The native-stream reservation is taken immediately before the
	// sequence allocation below and released after the commit returned.
	var stream nativeStreamReservation
	defer stream.done()
	encoded, err := storage.EncodeItem(item)
	if err != nil {
		return fmt.Errorf("encode item: %w", err)
	}

	if d.putItemCanSkipPrior(td, opts.Condition) {
		if err := d.checkStoredOwner(primaryKey, td.KeySchema.PK, item[td.KeySchema.PK].T, pk); err != nil {
			return err
		}
		return d.putPrimaryWithoutPrior(td, primaryKey, encoded, prepared)
	}

	cond, err := storage.ParseCondition(opts.Condition)
	if err != nil {
		return fmt.Errorf("condition: %w", err)
	}

	// Read prior under a snapshot so GSI maintenance and the condition
	// see a consistent view of the row at the moment we plan the
	// write. The snapshot is cheap (it's just a sequence number in
	// Pebble) and we drop it immediately after planning.
	prior, err := d.snapshotGet(primaryKey)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("read prior: %w", err)
	}
	var priorItem types.Item
	if prior != nil {
		priorItem, err = storage.DecodeItem(prior)
		if err != nil {
			return fmt.Errorf("decode prior: %w", err)
		}
	}
	if err := checkPriorOwner(priorItem, td.KeySchema.PK, item[td.KeySchema.PK].T, pk); err != nil {
		return err
	}
	if err := validatePutItemCounters(td, priorItem, item, opts.AllowCounterWrite); err != nil {
		return err
	}

	if !cond.IsZero() {
		ok, err := cond.Evaluate(priorItem, opts.Binds)
		if err != nil {
			return fmt.Errorf("evaluate condition: %w", err)
		}
		if !ok {
			return storage.ErrConditionFailed
		}
	}

	gsiOps, err := storage.PlanGSI(td.Name, td.KeySchema, td.GSIs, priorItem, item)
	if err != nil {
		return fmt.Errorf("plan gsi: %w", err)
	}
	lsiOps, err := storage.PlanLSI(td.Name, td.KeySchema, td.LSIs, priorItem, item)
	if err != nil {
		return fmt.Errorf("plan lsi: %w", err)
	}
	spatialOps, err := planSpatial(td.Name, td.KeySchema, td.SpatialIndexes, priorItem, item)
	if err != nil {
		return fmt.Errorf("plan spatial: %w", err)
	}
	ttlOps, err := planTTL(td.Name, td.KeySchema, td.TTLAttribute, priorItem, item)
	if err != nil {
		return fmt.Errorf("plan ttl: %w", err)
	}
	textOps, err := planText(td, priorItem, item)
	if err != nil {
		return fmt.Errorf("plan text: %w", err)
	}
	ttlOps = append(ttlOps, textOps...)

	b := d.Batch()
	defer b.Close()
	if err := b.Set(primaryKey, encoded, nil); err != nil {
		return fmt.Errorf("batch set primary: %w", err)
	}
	if err := applyIndexOps(b, gsiOps); err != nil {
		return err
	}
	if err := applyIndexOps(b, lsiOps); err != nil {
		return err
	}
	if err := applyIndexOps(b, spatialOps); err != nil {
		return err
	}
	if err := applyIndexOps(b, ttlOps); err != nil {
		return err
	}
	if d.shouldAppendChangeRecord(td) {
		rec := newChangeRecord(td, ChangePut, keyItemFromItem(item, td.KeySchema), priorItem, item)
		rec.BatchID = d.nextBatchID()
		stream.reserve(d, td)
		if _, err := d.appendChangeRecord(b, rec); err != nil {
			return fmt.Errorf("change log: %w", err)
		}
	}
	d.writeStats.Since(writestats.Prepare, prepared)
	if err := d.CommitBatch(b); err != nil {
		return err
	}
	if isMemoryTable(td) {
		d.memorySet(td.Name, primaryKey, encoded)
	}
	return nil
}

func (d *DB) putItemCanSkipPrior(td types.TableDescriptor, condition string) bool {
	if strings.TrimSpace(condition) != "" {
		return false
	}
	if len(td.GSIs) > 0 || len(td.LSIs) > 0 || len(td.SpatialIndexes) > 0 || len(td.TextIndexes) > 0 || td.TTLAttribute != "" {
		return false
	}
	if tableHasCounterDefinition(td) {
		return false
	}
	return !d.shouldAppendChangeRecord(td)
}

func (d *DB) putPrimaryWithoutPrior(td types.TableDescriptor, primaryKey, encoded []byte, prepared time.Time) error {
	b := d.Batch()
	defer b.Close()
	if err := b.Set(primaryKey, encoded, nil); err != nil {
		return fmt.Errorf("batch set primary: %w", err)
	}
	d.writeStats.Since(writestats.Prepare, prepared)
	if err := d.CommitBatch(b); err != nil {
		return err
	}
	if isMemoryTable(td) {
		d.memorySet(td.Name, primaryKey, encoded)
	}
	return nil
}

// DeleteItem removes an item identified by its key attributes (no GSI
// maintenance, no condition).
func (d *DB) DeleteItem(table string, ks types.KeySchema, keyAttrs types.Item) error {
	return d.DeleteItemWith(types.TableDescriptor{Name: table, KeySchema: ks}, keyAttrs, DeleteOptions{})
}

// DeleteItemWith removes an item AND every GSI pointer that referenced
// it, atomically. Honors an optional ConditionExpression.
func (d *DB) DeleteItemWith(td types.TableDescriptor, keyAttrs types.Item, opts DeleteOptions) error {
	return d.DeleteItemWithCtx(context.Background(), td, keyAttrs, opts)
}

// DeleteItemWithCtx is DeleteItemWith with the caller's context plumbed
// for cancellation and observability. Same lane-bypass rationale as
// PutItemWithCtx.
func (d *DB) DeleteItemWithCtx(ctx context.Context, td types.TableDescriptor, keyAttrs types.Item, opts DeleteOptions) error {
	_ = ctx
	return d.deleteItemWithNoLane(td, keyAttrs, opts)
}

func (d *DB) deleteItemWithNoLane(td types.TableDescriptor, keyAttrs types.Item, opts DeleteOptions) error {
	if err := d.checkWritePressure(); err != nil {
		return err
	}
	pk, sk, err := extractKeyBytes(keyAttrs, td.KeySchema)
	if err != nil {
		return err
	}
	primaryKey := storage.KeyPrimary(td.Name, pk, sk)
	if strings.TrimSpace(opts.Condition) != "" && d.repl != nil {
		if err := d.ReadBarrier(5 * time.Second); err != nil {
			return err
		}
	}
	guard := d.lockPrimaryKey(primaryKey)
	defer guard.unlock()
	return d.deleteItemLocked(td, keyAttrs, opts, primaryKey, pk)
}

// deleteItemLocked is the body of a delete. The caller holds
// the primary-key lock.
func (d *DB) deleteItemLocked(td types.TableDescriptor, keyAttrs types.Item, opts DeleteOptions, primaryKey, pk []byte) error {
	// The native-stream reservation is taken immediately before the
	// sequence allocation below and released after the commit returned.
	var stream nativeStreamReservation
	defer stream.done()
	cond, err := storage.ParseCondition(opts.Condition)
	if err != nil {
		return fmt.Errorf("condition: %w", err)
	}

	prior, err := d.snapshotGet(primaryKey)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("read prior: %w", err)
	}
	var priorItem types.Item
	if prior != nil {
		priorItem, err = storage.DecodeItem(prior)
		if err != nil {
			return fmt.Errorf("decode prior: %w", err)
		}
	}
	if err := checkPriorOwner(priorItem, td.KeySchema.PK, keyAttrs[td.KeySchema.PK].T, pk); err != nil {
		return err
	}

	if !cond.IsZero() {
		ok, err := cond.Evaluate(priorItem, opts.Binds)
		if err != nil {
			return fmt.Errorf("evaluate condition: %w", err)
		}
		if !ok {
			return storage.ErrConditionFailed
		}
	}

	// Plan every secondary delta from priorItem → nil.
	gsiOps, err := storage.PlanGSI(td.Name, td.KeySchema, td.GSIs, priorItem, nil)
	if err != nil {
		return fmt.Errorf("plan gsi: %w", err)
	}
	lsiOps, err := storage.PlanLSI(td.Name, td.KeySchema, td.LSIs, priorItem, nil)
	if err != nil {
		return fmt.Errorf("plan lsi: %w", err)
	}
	spatialOps, err := planSpatial(td.Name, td.KeySchema, td.SpatialIndexes, priorItem, nil)
	if err != nil {
		return fmt.Errorf("plan spatial: %w", err)
	}
	ttlOps, err := planTTL(td.Name, td.KeySchema, td.TTLAttribute, priorItem, nil)
	if err != nil {
		return fmt.Errorf("plan ttl: %w", err)
	}
	textOps, err := planText(td, priorItem, nil)
	if err != nil {
		return fmt.Errorf("plan text: %w", err)
	}
	ttlOps = append(ttlOps, textOps...)

	b := d.Batch()
	defer b.Close()
	if err := b.Delete(primaryKey, nil); err != nil {
		return fmt.Errorf("batch delete primary: %w", err)
	}
	if err := deleteNativeCustody(b, td, keyAttrs); err != nil {
		return err
	}
	if err := applyIndexOps(b, gsiOps); err != nil {
		return err
	}
	if err := applyIndexOps(b, lsiOps); err != nil {
		return err
	}
	if err := applyIndexOps(b, spatialOps); err != nil {
		return err
	}
	if err := applyIndexOps(b, ttlOps); err != nil {
		return err
	}
	if d.shouldAppendChangeRecord(td) {
		rec := newChangeRecord(td, ChangeDelete, keyItemFromItem(keyAttrs, td.KeySchema), priorItem, nil)
		rec.BatchID = d.nextBatchID()
		stream.reserve(d, td)
		if _, err := d.appendChangeRecord(b, rec); err != nil {
			return fmt.Errorf("change log: %w", err)
		}
	}
	if err := d.CommitBatch(b); err != nil {
		return err
	}
	if isMemoryTable(td) {
		d.memoryDelete(td.Name, primaryKey)
	}
	return nil
}

// snapshotGet performs a single-key read under a Pebble snapshot. The
// snapshot is closed before return so we do not hold a pin on the LSM.
func (d *DB) snapshotGet(key []byte) ([]byte, error) {
	snap := d.db.NewSnapshot()
	defer snap.Close()
	v, closer, err := snap.Get(key)
	if err == pebbledb.ErrNotFound {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	out := make([]byte, len(v))
	copy(out, v)
	closer.Close()
	return out, nil
}

func applyIndexOps(b *pebbledb.Batch, ops []storage.IndexOp) error {
	for _, op := range ops {
		switch op.Op {
		case storage.IndexOpSet:
			if err := b.Set(op.Key, op.Value, nil); err != nil {
				return fmt.Errorf("batch set index: %w", err)
			}
		case storage.IndexOpDelete:
			if err := b.Delete(op.Key, nil); err != nil {
				return fmt.Errorf("batch delete index: %w", err)
			}
		}
	}
	return nil
}

// GetItem loads an item by its key attributes. Returns ErrItemNotFound
// when the key is absent.
func (d *DB) GetItem(table string, ks types.KeySchema, keyAttrs types.Item) (types.Item, error) {
	return d.GetItemCtx(context.Background(), table, ks, keyAttrs)
}

// GetItemCtx loads an item through the request's service level read lane.
func (d *DB) GetItemCtx(ctx context.Context, table string, ks types.KeySchema, keyAttrs types.Item) (types.Item, error) {
	pk, sk, err := extractKeyBytes(keyAttrs, ks)
	if err != nil {
		return nil, err
	}
	pkType := keyAttrs[ks.PK].T
	var item types.Item
	err = d.runReadCtx(ctx, func() error {
		v, err := d.getEncodedItemVerifiedNoLane(table, ks.PK, pkType, pk, sk)
		if err != nil {
			return err
		}
		item, err = storage.DecodeItem(v)
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// GetItemByKeyBytes loads an item when the caller already has canonical
// PK/SK bytes. It is the point-read fast path for protocol handlers
// that can parse key bytes without materializing a full Item map.
func (d *DB) GetItemByKeyBytes(table string, pk, sk []byte) (types.Item, error) {
	return d.GetItemByKeyBytesCtx(context.Background(), table, pk, sk)
}

// GetItemByKeyBytesCtx is GetItemByKeyBytes routed through the
// request's service level read lane.
func (d *DB) GetItemByKeyBytesCtx(ctx context.Context, table string, pk, sk []byte) (types.Item, error) {
	var item types.Item
	err := d.runReadCtx(ctx, func() error {
		v, err := d.getEncodedItemByKeyBytesNoLane(table, pk, sk)
		if err != nil {
			return err
		}
		item, err = storage.DecodeItem(v)
		return err
	})
	if err != nil {
		return nil, err
	}
	return item, nil
}

// GetEncodedItemByKeyBytes loads an encoded item when the caller already
// has canonical PK/SK bytes. The returned buffer is owned by the caller.
func (d *DB) GetEncodedItemByKeyBytes(table string, pk, sk []byte) ([]byte, error) {
	return d.GetEncodedItemByKeyBytesCtx(context.Background(), table, pk, sk)
}

// GetEncodedItemByKeyBytesCtx is GetEncodedItemByKeyBytes routed
// through the request's service level read lane.
func (d *DB) GetEncodedItemByKeyBytesCtx(ctx context.Context, table string, pk, sk []byte) ([]byte, error) {
	var out []byte
	err := d.runReadCtx(ctx, func() error {
		var err error
		out, err = d.getEncodedItemByKeyBytesNoLane(table, pk, sk)
		return err
	})
	return out, err
}

// GetEncodedItemForKeyCtx is GetEncodedItemByKeyBytesCtx for a caller
// that knows the table's partition key attribute, so the collision
// check does not depend on a descriptor lookup.
func (d *DB) GetEncodedItemForKeyCtx(ctx context.Context, table string, ks types.KeySchema, pkType types.AttrType, pk, sk []byte) ([]byte, error) {
	var out []byte
	err := d.runReadCtx(ctx, func() error {
		var err error
		out, err = d.getEncodedItemVerifiedNoLane(table, ks.PK, pkType, pk, sk)
		return err
	})
	return out, err
}

func (d *DB) getEncodedItemByKeyBytesNoLane(table string, pk, sk []byte) ([]byte, error) {
	return d.getEncodedItemVerifiedNoLane(table, "", storage.AnyPKType, pk, sk)
}

// getEncodedItemVerifiedNoLane is the point read. The v1 key holds only
// pk_hash8, so the item found must carry the requested partition key:
// an item of a colliding partition key reads as absent. pkName is the
// partition key attribute; empty resolves it from the table descriptor.
func (d *DB) getEncodedItemVerifiedNoLane(table, pkName string, pkType types.AttrType, pk, sk []byte) ([]byte, error) {
	primaryKey := storage.KeyPrimary(table, pk, sk)
	if v, ok := d.memoryGet(table, primaryKey); ok {
		if pkName == "" {
			td, err := d.visibilityDescriptor(table)
			if err != nil {
				return nil, err
			}
			pkName = td.KeySchema.PK
		}
		if err := verifyEncodedPK(v, pkName, pkType, pk); err != nil {
			return nil, err
		}
		return v, nil
	}
	v, err := d.getNoLane(primaryKey)
	if errors.Is(err, ErrNotFound) {
		return nil, types.ErrItemNotFound
	}
	if err != nil {
		return nil, err
	}
	td, err := d.visibilityDescriptor(table)
	if err != nil {
		return nil, err
	}
	if pkName == "" {
		pkName = td.KeySchema.PK
	}
	if err := verifyEncodedPK(v, pkName, pkType, pk); err != nil {
		return nil, err
	}
	if td.TTLAttribute != "" {
		item, err := storage.DecodeItem(v)
		if err != nil {
			return nil, err
		}
		if itemExpired(td, item, time.Now()) {
			return nil, types.ErrItemNotFound
		}
	}
	return v, nil
}

// QueryByPK returns every item under a single PK. SK ordering is
// determined by the underlying byte ordering of the canonical SK bytes
// (lexicographic). Limit ≤ 0 means "no limit".
func (d *DB) QueryByPK(table string, ks types.KeySchema, pkAttr types.AttributeValue, limit int) ([]types.Item, error) {
	return d.QueryByPKCtx(context.Background(), table, ks, pkAttr, limit)
}

// QueryByPKCtx returns every item under a single PK through the
// request's service level read lane.
func (d *DB) QueryByPKCtx(ctx context.Context, table string, ks types.KeySchema, pkAttr types.AttributeValue, limit int) ([]types.Item, error) {
	pk, err := storage.AttrCanonicalBytes(pkAttr)
	if err != nil {
		return nil, fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	lower, upper := storage.PrefixPrimaryByPK(table, pk)
	return d.queryPartitionCtx(ctx, table, ks.PK, pkAttr.T, pk, lower, upper, limit)
}

// QueryByPKRange constrains SK to [skLow, skHigh).
func (d *DB) QueryByPKRange(table string, ks types.KeySchema, pkAttr, skLow, skHigh types.AttributeValue, limit int) ([]types.Item, error) {
	return d.QueryByPKRangeCtx(context.Background(), table, ks, pkAttr, skLow, skHigh, limit)
}

// QueryByPKRangeCtx constrains SK to [skLow, skHigh) through the
// request's service level read lane.
func (d *DB) QueryByPKRangeCtx(ctx context.Context, table string, ks types.KeySchema, pkAttr, skLow, skHigh types.AttributeValue, limit int) ([]types.Item, error) {
	if ks.SK == "" {
		return nil, fmt.Errorf("table %q has no sort key", table)
	}
	pk, err := storage.AttrCanonicalBytes(pkAttr)
	if err != nil {
		return nil, fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	var lowBytes, highBytes []byte
	if skLow.T != types.AttrNull {
		lowBytes, err = storage.AttrCanonicalBytes(skLow)
		if err != nil {
			return nil, fmt.Errorf("SK low: %w", err)
		}
	}
	if skHigh.T != types.AttrNull {
		highBytes, err = storage.AttrCanonicalBytes(skHigh)
		if err != nil {
			return nil, fmt.Errorf("SK high: %w", err)
		}
	}
	lower, upper := storage.RangePrimaryBySK(table, pk, lowBytes, highBytes)
	return d.queryPartitionCtx(ctx, table, ks.PK, pkAttr.T, pk, lower, upper, limit)
}

// queryPartitionCtx scans [lower, upper) under one pk_hash8 bucket and
// keeps only items of partition key pk: a colliding partition key shares
// the bucket. The limit counts kept items.
func (d *DB) queryPartitionCtx(ctx context.Context, table, pkName string, pkType types.AttrType, pk, lower, upper []byte, limit int) ([]types.Item, error) {
	var out []types.Item
	visit := func(item types.Item) bool {
		if pkName != "" && !storage.ItemPKMatches(item, pkName, pkType, pk) {
			return true
		}
		out = append(out, item)
		return limit <= 0 || len(out) < limit
	}
	var err error
	if d.memoryHasTable(table) {
		err = d.runReadCtx(ctx, func() error {
			return d.memoryScanWith(table, lower, upper, visit)
		})
	} else {
		err = d.scanItemsWithCtx(ctx, lower, upper, visit)
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// QueryByLSI iterates a local-secondary-index partition, resolves
// pointers, and returns the underlying items. The supplied primaryPKVal
// pins the partition; the LSI's own SK supplies ordering.
func (d *DB) QueryByLSI(td types.TableDescriptor, idxName string, primaryPKVal types.AttributeValue, opts QueryOptions) ([]types.Item, error) {
	return d.QueryByLSICtx(context.Background(), td, idxName, primaryPKVal, opts)
}

// QueryByLSICtx iterates a local-secondary-index partition through
// the request's service level read lane.
func (d *DB) QueryByLSICtx(ctx context.Context, td types.TableDescriptor, idxName string, primaryPKVal types.AttributeValue, opts QueryOptions) ([]types.Item, error) {
	var descriptor types.LSIDescriptor
	found := false
	for _, l := range td.LSIs {
		if l.Name == idxName {
			descriptor = l
			found = true
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("table %q has no LSI named %q", td.Name, idxName)
	}
	pkBytes, err := storage.AttrCanonicalBytes(primaryPKVal)
	if err != nil {
		return nil, fmt.Errorf("primary PK: %w", err)
	}
	var lower, upper []byte
	if opts.SKLow.T == types.AttrNull && opts.SKHigh.T == types.AttrNull {
		lower, upper = storage.PrefixLSIByPK(td.Name, idxName, pkBytes)
	} else {
		var lo, hi []byte
		if opts.SKLow.T != types.AttrNull {
			lo, err = storage.AttrCanonicalBytes(opts.SKLow)
			if err != nil {
				return nil, fmt.Errorf("lsi SK low: %w", err)
			}
		}
		if opts.SKHigh.T != types.AttrNull {
			hi, err = storage.AttrCanonicalBytes(opts.SKHigh)
			if err != nil {
				return nil, fmt.Errorf("lsi SK high: %w", err)
			}
		}
		lower, upper = storage.RangeLSIBySK(td.Name, idxName, pkBytes, lo, hi)
	}
	// The LSI bucket is pk_hash8: keep only pointers to this partition.
	match := func(ptrPK, _ []byte, item types.Item) bool {
		if !bytes.Equal(ptrPK, pkBytes) {
			return false
		}
		av, ok := item[td.KeySchema.PK]
		return !ok || av.T == primaryPKVal.T
	}
	return d.iterateIndexCtx(ctx, td, lower, upper, descriptor.Projection, opts.Limit, match)
}

// iterateIndex walks an index keyspace and resolves each pointer
// according to the supplied projection mode. INCLUDE / ALL pointers
// avoid the dereference Get by carrying the projected payload in the
// value blob.
func (d *DB) iterateIndex(td types.TableDescriptor, lower, upper []byte, projection types.IndexProjection, limit int) ([]types.Item, error) {
	return d.iterateIndexCtx(context.Background(), td, lower, upper, projection, limit, nil)
}

// iterateIndexCtx resolves index pointers. match, when set, drops
// entries that a hashed index bucket shares with another partition; it
// gets the pointer's primary PK/SK bytes and the resolved item.
func (d *DB) iterateIndexCtx(ctx context.Context, td types.TableDescriptor, lower, upper []byte, projection types.IndexProjection, limit int, match func(ptrPK, ptrSK []byte, item types.Item) bool) ([]types.Item, error) {
	var out []types.Item
	err := d.runReadCtx(ctx, func() error {
		it, err := d.iterNoLane(lower, upper)
		if err != nil {
			return err
		}
		defer it.Close()

		for valid := it.First(); valid; valid = it.Next() {
			v := it.Value()
			ptrCopy := make([]byte, len(v))
			copy(ptrCopy, v)
			pk, sk, projectedBytes, mode, err := storage.DecodeProjectedPointer(ptrCopy)
			if err != nil {
				return fmt.Errorf("decode pointer: %w", err)
			}
			if len(td.TextIndexes) > 0 && td.TTLAttribute != "" {
				raw, err := d.getNoLane(storage.KeyPrimary(td.Name, pk, sk))
				if errors.Is(err, ErrNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				primary, err := storage.DecodeItem(raw)
				if err != nil {
					return err
				}
				if itemExpired(td, primary, time.Now()) {
					continue
				}
			}
			var item types.Item
			switch mode {
			case "ALL":
				item, err = storage.DecodeItem(projectedBytes)
				if err != nil {
					return fmt.Errorf("decode ALL item: %w", err)
				}
			case "INCLUDE":
				item, err = storage.DecodeItem(projectedBytes)
				if err != nil {
					return fmt.Errorf("decode INCLUDE item: %w", err)
				}
			default:
				raw, err := d.Get(storage.KeyPrimary(td.Name, pk, sk))
				if errors.Is(err, ErrNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				item, err = storage.DecodeItem(raw)
				if err != nil {
					return fmt.Errorf("decode item: %w", err)
				}
				// The primary row may belong to a colliding partition key.
				if td.KeySchema.PK != "" && !storage.ItemPKMatches(item, td.KeySchema.PK, storage.AnyPKType, pk) {
					continue
				}
			}
			if match != nil && !match(pk, sk, item) {
				continue
			}
			out = append(out, item)
			_ = projection
			if limit > 0 && len(out) >= limit {
				break
			}
		}
		return it.Error()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// QueryByGSI iterates a GSI partition, resolves pointers, and returns
// the underlying items in the order the index produces them.
func (d *DB) QueryByGSI(td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, opts QueryOptions) ([]types.Item, error) {
	return d.QueryByGSICtx(context.Background(), td, idxName, gsiPKVal, opts)
}

// QueryByGSICtx iterates a GSI partition through the request's service
// level read lane.
func (d *DB) QueryByGSICtx(ctx context.Context, td types.TableDescriptor, idxName string, gsiPKVal types.AttributeValue, opts QueryOptions) ([]types.Item, error) {
	descriptor, ok := findGSI(td, idxName)
	if !ok {
		return nil, fmt.Errorf("table %q has no GSI named %q", td.Name, idxName)
	}
	gsiPK, err := storage.AttrCanonicalBytes(gsiPKVal)
	if err != nil {
		return nil, fmt.Errorf("gsi PK: %w", err)
	}
	var lower, upper []byte
	if opts.SKLow.T == types.AttrNull && opts.SKHigh.T == types.AttrNull {
		lower, upper = storage.PrefixGSIByPK(td.Name, idxName, gsiPK)
	} else {
		if descriptor.KeySchema.SK == "" {
			return nil, fmt.Errorf("gsi %q has no sort key", idxName)
		}
		var lo, hi []byte
		if opts.SKLow.T != types.AttrNull {
			lo, err = storage.AttrCanonicalBytes(opts.SKLow)
			if err != nil {
				return nil, fmt.Errorf("gsi SK low: %w", err)
			}
		}
		if opts.SKHigh.T != types.AttrNull {
			hi, err = storage.AttrCanonicalBytes(opts.SKHigh)
			if err != nil {
				return nil, fmt.Errorf("gsi SK high: %w", err)
			}
		}
		lower, upper = storage.RangeGSIBySK(td.Name, idxName, gsiPK, lo, hi)
	}
	// The GSI bucket is hash8(gsi_pk): keep only items of this gsi_pk.
	// An INCLUDE projection may omit the gsi_pk attribute; then the
	// primary row decides.
	match := func(ptrPK, ptrSK []byte, item types.Item) bool {
		if _, ok := item[descriptor.KeySchema.PK]; ok {
			return storage.ItemPKMatches(item, descriptor.KeySchema.PK, gsiPKVal.T, gsiPK)
		}
		raw, err := d.getNoLane(storage.KeyPrimary(td.Name, ptrPK, ptrSK))
		if err != nil {
			return false
		}
		primary, err := storage.DecodeItem(raw)
		if err != nil || (td.KeySchema.PK != "" && !storage.ItemPKMatches(primary, td.KeySchema.PK, storage.AnyPKType, ptrPK)) {
			return false
		}
		return storage.ItemPKMatches(primary, descriptor.KeySchema.PK, gsiPKVal.T, gsiPK)
	}
	return d.iterateIndexCtx(ctx, td, lower, upper, descriptor.Projection, opts.Limit, match)
}

func findGSI(td types.TableDescriptor, name string) (types.GSIDescriptor, bool) {
	for _, g := range td.GSIs {
		if g.Name == name {
			return g, true
		}
	}
	return types.GSIDescriptor{}, false
}

// ScanTable streams every primary item in `table`, capped by limit
// (limit ≤ 0 means "no limit"). Decoding happens here so the caller
// never sees raw pebble bytes. Multi-shard mode requires the caller
// to scatter the call across each shard's DB.
//
// Callers that can apply a predicate row-by-row should prefer
// ScanTableWith — it stops materializing once the caller's visit
// callback returns false, so a filtered scan never pays for items
// the caller will reject.
func (d *DB) ScanTable(table string, limit int) ([]types.Item, error) {
	return d.ScanTableCtx(context.Background(), table, limit)
}

// ScanTableCtx streams every primary item through the request's
// service level read lane.
func (d *DB) ScanTableCtx(ctx context.Context, table string, limit int) ([]types.Item, error) {
	lower, upper := storage.PrefixPrimaryAll(table)
	if d.memoryHasTable(table) {
		var out []types.Item
		err := d.runReadCtx(ctx, func() error {
			var err error
			out, err = d.memoryScan(table, lower, upper, limit)
			return err
		})
		return out, err
	}
	return d.scanItemsCtx(ctx, lower, upper, limit)
}

// ScanTableWith iterates every primary item in `table` in
// primary-key order and invokes visit on each one. The caller's
// filter, limit, and any other early-stop logic lives inside visit
// — return false to stop iteration. Items rejected by visit are
// never accumulated, so a permissive scan with a selective
// predicate stays bounded in memory.
//
// Decoding still happens here; visit always sees a fully decoded
// types.Item, never raw bytes.
func (d *DB) ScanTableWith(table string, visit func(types.Item) bool) error {
	return d.ScanTableWithCtx(context.Background(), table, visit)
}

// ScanTableWithCtx iterates every primary item through the request's
// service level read lane.
func (d *DB) ScanTableWithCtx(ctx context.Context, table string, visit func(types.Item) bool) error {
	lower, upper := storage.PrefixPrimaryAll(table)
	if d.memoryHasTable(table) {
		return d.runReadCtx(ctx, func() error {
			return d.memoryScanWith(table, lower, upper, visit)
		})
	}
	return d.scanItemsWithCtx(ctx, lower, upper, visit)
}

func (d *DB) scanItems(lower, upper []byte, limit int) ([]types.Item, error) {
	return d.scanItemsCtx(context.Background(), lower, upper, limit)
}

func (d *DB) scanItemsCtx(ctx context.Context, lower, upper []byte, limit int) ([]types.Item, error) {
	var out []types.Item
	err := d.runReadCtx(ctx, func() error {
		var err error
		out, err = d.scanItemsNoLane(lower, upper, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (d *DB) scanItemsNoLane(lower, upper []byte, limit int) ([]types.Item, error) {
	td, err := d.visibilityDescriptor(tableFromPrimaryPrefix(lower))
	if err != nil {
		return nil, err
	}
	it, err := d.iterNoLane(lower, upper)
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var out []types.Item
	for valid := it.First(); valid; valid = it.Next() {
		v := it.Value()
		cp := make([]byte, len(v))
		copy(cp, v)
		item, err := storage.DecodeItem(cp)
		if err != nil {
			return nil, fmt.Errorf("decode at key %q: %w", it.Key(), err)
		}
		if itemExpired(td, item, time.Now()) {
			continue
		}
		out = append(out, item)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, it.Error()
}

func (d *DB) scanItemsWith(lower, upper []byte, visit func(types.Item) bool) error {
	return d.scanItemsWithCtx(context.Background(), lower, upper, visit)
}

func (d *DB) scanItemsWithCtx(ctx context.Context, lower, upper []byte, visit func(types.Item) bool) error {
	return d.runReadCtx(ctx, func() error {
		return d.scanItemsWithNoLane(lower, upper, visit)
	})
}

func (d *DB) scanItemsWithNoLane(lower, upper []byte, visit func(types.Item) bool) error {
	td, err := d.visibilityDescriptor(tableFromPrimaryPrefix(lower))
	if err != nil {
		return err
	}
	it, err := d.iterNoLane(lower, upper)
	if err != nil {
		return err
	}
	defer it.Close()

	for valid := it.First(); valid; valid = it.Next() {
		v := it.Value()
		cp := make([]byte, len(v))
		copy(cp, v)
		item, err := storage.DecodeItem(cp)
		if err != nil {
			return fmt.Errorf("decode at key %q: %w", it.Key(), err)
		}
		if itemExpired(td, item, time.Now()) {
			continue
		}
		if !visit(item) {
			return nil
		}
	}
	return it.Error()
}

// BatchWriteItem applies N Put / Delete operations atomically: every op
// commits or none does. GSIs declared on td are maintained inside the
// same batch — this is exactly the read-your-writes consistency
// callers expect from a "batch" operation.
//
// Note: When BatchWriteItem needs prior reads (for indexes, TTL,
// spatial indexes, or change-log records), it reads the prior version
// of each touched item under a single snapshot, so within-batch
// reordering of writes on the same primary key is undefined. Callers
// should not include two ops targeting the same key in a single batch.
func (d *DB) BatchWriteItem(td types.TableDescriptor, ops []BatchOp) error {
	return d.BatchWriteItemCtx(context.Background(), td, ops)
}

// BatchWriteItemCtx is BatchWriteItem with the caller's context plumbed
// for cancellation and observability. Same lane-bypass rationale as
// PutItemWithCtx — the batch ends in CommitBatch → Replicate → FSM →
// ApplyCommittedBatch, and the FSM takes the write lane.
func (d *DB) BatchWriteItemCtx(ctx context.Context, td types.TableDescriptor, ops []BatchOp) error {
	_ = ctx
	return d.batchWriteItemImpl(td, ops, nil, false)
}

// BatchWriteItemCheckedCtx is BatchWriteItemCtx that first evaluates
// checks against the current items, under the same key locks and
// snapshot as the write, so no concurrent writer can change an item
// between its check and the commit. A failed check aborts the whole
// batch with *storage.ConditionFailedAt.
func (d *DB) BatchWriteItemCheckedCtx(ctx context.Context, td types.TableDescriptor, ops []BatchOp, checks []BatchCheck) error {
	_ = ctx
	return d.batchWriteItemImpl(td, ops, checks, false)
}

// BatchWriteItemLocal applies the batch directly to this node's
// pebble store, bypassing any attached replicator. Used by the
// materialized-view RF=1 cascade: MV writes are explicitly
// single-replica (the owning leader) — losing the leader means the
// view must be rebuilt via RefreshMaterializedView, not recovered
// from followers, so consensus per cascade bucket is pure overhead.
func (d *DB) BatchWriteItemLocal(td types.TableDescriptor, ops []BatchOp) error {
	return d.batchWriteItemImpl(td, ops, nil, true)
}

func (d *DB) batchWriteItemImpl(td types.TableDescriptor, ops []BatchOp, checks []BatchCheck, bypassRepl bool) error {
	if len(ops) == 0 && len(checks) == 0 {
		return nil
	}
	if err := d.checkWritePressure(); err != nil {
		return err
	}
	keys := make([][]byte, 0, len(ops)+len(checks))
	for _, op := range ops {
		item := op.Item
		if op.Op == BatchOpDelete {
			item = op.Key
		}
		pk, sk, err := extractKeyBytes(item, td.KeySchema)
		if err != nil {
			return err
		}
		keys = append(keys, storage.KeyPrimary(td.Name, pk, sk))
	}
	checkKeys := make([][]byte, 0, len(checks))
	for _, c := range checks {
		pk, sk, err := extractKeyBytes(c.Key, td.KeySchema)
		if err != nil {
			return fmt.Errorf("ops[%d]: %w", c.Index, err)
		}
		checkKeys = append(checkKeys, storage.KeyPrimary(td.Name, pk, sk))
	}
	if len(checks) > 0 {
		if err := d.rmwReadBarrier(); err != nil {
			return err
		}
	}
	started := d.writeStats.Start()
	unlock := d.lockPrimaryKeys(append(keys, checkKeys...))
	defer unlock()
	d.writeStats.Since(writestats.Lock, started)
	prepared := d.writeStats.Start()
	// Reserved at the first sequence allocation below, released after the
	// commit returned. Native tables never take the skip-prior path (text
	// indexes disable it), so it needs no reservation.
	var stream nativeStreamReservation
	defer stream.done()
	if len(checks) == 0 && d.batchPutItemsCanSkipPrior(td, ops) {
		return d.batchPutItemsWithoutPriorImpl(td, ops, bypassRepl, prepared)
	}
	snap := d.db.NewSnapshot()
	defer snap.Close()
	if err := evaluateBatchChecks(snap, td, checks, checkKeys); err != nil {
		return err
	}
	if len(ops) == 0 {
		return nil
	}

	b := d.Batch()
	defer b.Close()
	type memDelta struct {
		key    []byte
		value  []byte
		delete bool
	}
	var memDeltas []memDelta

	// One BatchID shared across every op in this BatchWriteItem
	// (#524). Consumers receiving a retried record dedup on
	// (BatchID, SeqInBatch).
	var batchID string
	if d.shouldAppendChangeRecord(td) {
		batchID = d.nextBatchID()
	}
	owners := batchKeyOwners{}

	for i, op := range ops {
		switch op.Op {
		case BatchOpPut:
			if err := validateDescriptorItem(td, op.Item); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := validatePutItemCounters(td, nil, op.Item, false); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			pk, sk, err := extractKeyBytes(op.Item, td.KeySchema)
			if err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			enc, err := storage.EncodeItem(op.Item)
			if err != nil {
				return fmt.Errorf("op %d encode: %w", i, err)
			}
			primaryKey := storage.KeyPrimary(td.Name, pk, sk)
			if err := owners.claim(primaryKey, op.Item[td.KeySchema.PK].T, pk); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			priorItem, err := readSnapshotItem(snap, primaryKey)
			if err != nil {
				return fmt.Errorf("op %d prior: %w", i, err)
			}
			if err := checkPriorOwner(priorItem, td.KeySchema.PK, op.Item[td.KeySchema.PK].T, pk); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := validatePutItemCounters(td, priorItem, op.Item, false); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			gsiOps, err := storage.PlanGSI(td.Name, td.KeySchema, td.GSIs, priorItem, op.Item)
			if err != nil {
				return fmt.Errorf("op %d gsi: %w", i, err)
			}
			lsiOps, err := storage.PlanLSI(td.Name, td.KeySchema, td.LSIs, priorItem, op.Item)
			if err != nil {
				return fmt.Errorf("op %d lsi: %w", i, err)
			}
			spatialOps, err := planSpatial(td.Name, td.KeySchema, td.SpatialIndexes, priorItem, op.Item)
			if err != nil {
				return fmt.Errorf("op %d spatial: %w", i, err)
			}
			ttlOps, err := planTTL(td.Name, td.KeySchema, td.TTLAttribute, priorItem, op.Item)
			if err != nil {
				return fmt.Errorf("op %d ttl: %w", i, err)
			}
			textOps, err := planText(td, priorItem, op.Item)
			if err != nil {
				return fmt.Errorf("op %d text: %w", i, err)
			}
			ttlOps = append(ttlOps, textOps...)
			if err := b.Set(primaryKey, enc, nil); err != nil {
				return err
			}
			if isMemoryTable(td) {
				memDeltas = append(memDeltas, memDelta{key: append([]byte(nil), primaryKey...), value: append([]byte(nil), enc...)})
			}
			if d.shouldAppendChangeRecord(td) {
				rec := newChangeRecord(td, ChangePut, keyItemFromItem(op.Item, td.KeySchema), priorItem, op.Item)
				rec.BatchID = batchID
				rec.SeqInBatch = int32(i)
				stream.reserve(d, td)
				if _, err := d.appendChangeRecord(b, rec); err != nil {
					return fmt.Errorf("op %d change log: %w", i, err)
				}
			}
			if err := applyIndexOps(b, gsiOps); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := applyIndexOps(b, lsiOps); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := applyIndexOps(b, spatialOps); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := applyIndexOps(b, ttlOps); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
		case BatchOpDelete:
			pk, sk, err := extractKeyBytes(op.Key, td.KeySchema)
			if err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			primaryKey := storage.KeyPrimary(td.Name, pk, sk)
			if err := owners.claim(primaryKey, op.Key[td.KeySchema.PK].T, pk); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			priorItem, err := readSnapshotItem(snap, primaryKey)
			if err != nil {
				return fmt.Errorf("op %d prior: %w", i, err)
			}
			if err := checkPriorOwner(priorItem, td.KeySchema.PK, op.Key[td.KeySchema.PK].T, pk); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			gsiOps, err := storage.PlanGSI(td.Name, td.KeySchema, td.GSIs, priorItem, nil)
			if err != nil {
				return fmt.Errorf("op %d gsi: %w", i, err)
			}
			lsiOps, err := storage.PlanLSI(td.Name, td.KeySchema, td.LSIs, priorItem, nil)
			if err != nil {
				return fmt.Errorf("op %d lsi: %w", i, err)
			}
			spatialOps, err := planSpatial(td.Name, td.KeySchema, td.SpatialIndexes, priorItem, nil)
			if err != nil {
				return fmt.Errorf("op %d spatial: %w", i, err)
			}
			ttlOps, err := planTTL(td.Name, td.KeySchema, td.TTLAttribute, priorItem, nil)
			if err != nil {
				return fmt.Errorf("op %d ttl: %w", i, err)
			}
			textOps, err := planText(td, priorItem, nil)
			if err != nil {
				return fmt.Errorf("op %d text: %w", i, err)
			}
			ttlOps = append(ttlOps, textOps...)
			if err := b.Delete(primaryKey, nil); err != nil {
				return err
			}
			if err := deleteNativeCustody(b, td, op.Key); err != nil {
				return err
			}
			if isMemoryTable(td) {
				memDeltas = append(memDeltas, memDelta{key: append([]byte(nil), primaryKey...), delete: true})
			}
			if d.shouldAppendChangeRecord(td) {
				rec := newChangeRecord(td, ChangeDelete, keyItemFromItem(op.Key, td.KeySchema), priorItem, nil)
				rec.BatchID = batchID
				rec.SeqInBatch = int32(i)
				stream.reserve(d, td)
				if _, err := d.appendChangeRecord(b, rec); err != nil {
					return fmt.Errorf("op %d change log: %w", i, err)
				}
			}
			if err := applyIndexOps(b, gsiOps); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := applyIndexOps(b, lsiOps); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := applyIndexOps(b, spatialOps); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
			if err := applyIndexOps(b, ttlOps); err != nil {
				return fmt.Errorf("op %d: %w", i, err)
			}
		default:
			return fmt.Errorf("op %d: unknown kind %d", i, op.Op)
		}
	}
	d.writeStats.Since(writestats.Prepare, prepared)
	if err := d.commitBatchMaybeLocal(b, bypassRepl); err != nil {
		return err
	}
	if isMemoryTable(td) {
		for _, delta := range memDeltas {
			if delta.delete {
				d.memoryDelete(td.Name, delta.key)
			} else {
				d.memorySet(td.Name, delta.key, delta.value)
			}
		}
	}
	return nil
}

func (d *DB) commitBatchMaybeLocal(b *pebbledb.Batch, bypassRepl bool) error {
	if bypassRepl {
		return d.CommitBatchLocal(b)
	}
	return d.CommitBatch(b)
}

func (d *DB) batchPutItemsCanSkipPrior(td types.TableDescriptor, ops []BatchOp) bool {
	if !d.putItemCanSkipPrior(td, "") {
		return false
	}
	for _, op := range ops {
		if op.Op != BatchOpPut {
			return false
		}
	}
	return true
}

func (d *DB) batchPutItemsWithoutPrior(td types.TableDescriptor, ops []BatchOp) error {
	return d.batchPutItemsWithoutPriorImpl(td, ops, false, d.writeStats.Start())
}

func (d *DB) batchPutItemsWithoutPriorImpl(
	td types.TableDescriptor, ops []BatchOp, bypassRepl bool, prepared time.Time,
) error {
	b := d.Batch()
	defer b.Close()
	type memDelta struct {
		key   []byte
		value []byte
	}
	var memDeltas []memDelta
	owners := batchKeyOwners{}
	for i, op := range ops {
		if err := validateDescriptorItem(td, op.Item); err != nil {
			return fmt.Errorf("op %d: %w", i, err)
		}
		if err := validatePutItemCounters(td, nil, op.Item, false); err != nil {
			return fmt.Errorf("op %d: %w", i, err)
		}
		pk, sk, err := extractKeyBytes(op.Item, td.KeySchema)
		if err != nil {
			return fmt.Errorf("op %d: %w", i, err)
		}
		enc, err := storage.EncodeItem(op.Item)
		if err != nil {
			return fmt.Errorf("op %d encode: %w", i, err)
		}
		primaryKey := storage.KeyPrimary(td.Name, pk, sk)
		if err := owners.claim(primaryKey, op.Item[td.KeySchema.PK].T, pk); err != nil {
			return fmt.Errorf("op %d: %w", i, err)
		}
		if err := d.checkStoredOwner(primaryKey, td.KeySchema.PK, op.Item[td.KeySchema.PK].T, pk); err != nil {
			return fmt.Errorf("op %d: %w", i, err)
		}
		if err := b.Set(primaryKey, enc, nil); err != nil {
			return err
		}
		if isMemoryTable(td) {
			memDeltas = append(memDeltas, memDelta{key: append([]byte(nil), primaryKey...), value: append([]byte(nil), enc...)})
		}
	}
	d.writeStats.Since(writestats.Prepare, prepared)
	if err := d.commitBatchMaybeLocal(b, bypassRepl); err != nil {
		return err
	}
	// Only memory tables add deltas, and only a successful commit publishes them.
	for _, delta := range memDeltas {
		d.memorySet(td.Name, delta.key, delta.value)
	}
	return nil
}

// BatchGetItem fetches multiple items by primary key in one pass. The
// result slice has the same length and order as `keys`; missing items
// are represented as nil entries.
func (d *DB) BatchGetItem(table string, ks types.KeySchema, keys []types.Item) ([]types.Item, error) {
	return d.BatchGetItemCtx(context.Background(), table, ks, keys)
}

// BatchGetItemCtx fetches multiple items by primary key through the
// request's service level read lane.
func (d *DB) BatchGetItemCtx(ctx context.Context, table string, ks types.KeySchema, keys []types.Item) ([]types.Item, error) {
	out := make([]types.Item, len(keys))
	err := d.runReadCtx(ctx, func() error {
		for i, ka := range keys {
			pk, sk, err := extractKeyBytes(ka, ks)
			if err != nil {
				return fmt.Errorf("key %d: %w", i, err)
			}
			v, err := d.getEncodedItemVerifiedNoLane(table, ks.PK, ka[ks.PK].T, pk, sk)
			if errors.Is(err, types.ErrItemNotFound) {
				out[i] = nil
				continue
			}
			if err != nil {
				return fmt.Errorf("key %d: %w", i, err)
			}
			item, err := storage.DecodeItem(v)
			if err != nil {
				return fmt.Errorf("key %d decode: %w", i, err)
			}
			out[i] = item
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func readSnapshotItem(snap *pebbledb.Snapshot, key []byte) (types.Item, error) {
	v, closer, err := snap.Get(key)
	if err == pebbledb.ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	cp := make([]byte, len(v))
	copy(cp, v)
	return storage.DecodeItem(cp)
}

func keyItemFromItem(item types.Item, ks types.KeySchema) types.Item {
	out := types.Item{}
	if v, ok := item[ks.PK]; ok {
		out[ks.PK] = v
	}
	if ks.SK != "" {
		if v, ok := item[ks.SK]; ok {
			out[ks.SK] = v
		}
	}
	return out
}

// verifyEncodedPK makes an item of another partition key read as absent.
// With no known partition key attribute (synthetic tables without a
// descriptor) there is nothing to compare and the item is returned.
func verifyEncodedPK(v []byte, pkName string, pkType types.AttrType, pk []byte) error {
	if pkName == "" {
		return nil
	}
	ok, err := storage.EncodedItemPKMatches(v, pkName, pkType, pk)
	if err != nil {
		return err
	}
	if !ok {
		return types.ErrItemNotFound
	}
	return nil
}

// checkPriorOwner refuses a write whose storage key holds an item of a
// different partition key (a pk_hash8 collision).
func checkPriorOwner(prior types.Item, pkName string, pkType types.AttrType, pk []byte) error {
	if prior == nil || pkName == "" {
		return nil
	}
	if !storage.ItemPKMatches(prior, pkName, pkType, pk) {
		return storage.ErrKeyCollision
	}
	return nil
}

// checkStoredOwner is checkPriorOwner for the blind-write fast path,
// which does not otherwise read the prior row.
func (d *DB) checkStoredOwner(primaryKey []byte, pkName string, pkType types.AttrType, pk []byte) error {
	if pkName == "" {
		return nil
	}
	v, closer, err := d.db.Get(primaryKey)
	if errors.Is(err, pebbledb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read prior: %w", err)
	}
	defer closer.Close()
	ok, err := storage.EncodedItemPKMatches(v, pkName, pkType, pk)
	if err != nil {
		return fmt.Errorf("decode prior: %w", err)
	}
	if !ok {
		return storage.ErrKeyCollision
	}
	return nil
}

// batchKeyOwners catches two operations of one batch whose distinct
// partition keys map to the same storage key.
type batchKeyOwners map[string][]byte

func (o batchKeyOwners) claim(primaryKey []byte, pkType types.AttrType, pk []byte) error {
	owner := append([]byte{byte(pkType)}, pk...)
	if prev, ok := o[string(primaryKey)]; ok {
		if !bytes.Equal(prev, owner) {
			return storage.ErrKeyCollision
		}
		return nil
	}
	o[string(primaryKey)] = owner
	return nil
}

// evaluateBatchChecks runs every check against snap. The caller holds
// the key locks of every check, so snap is the state the batch commits on.
func evaluateBatchChecks(snap *pebbledb.Snapshot, td types.TableDescriptor, checks []BatchCheck, keys [][]byte) error {
	for i, c := range checks {
		cond, err := storage.ParseCondition(c.Condition)
		if err != nil {
			return fmt.Errorf("ops[%d] condition: %w", c.Index, err)
		}
		prior, err := readSnapshotItem(snap, keys[i])
		if err != nil {
			return fmt.Errorf("ops[%d] prior: %w", c.Index, err)
		}
		pk, _, err := extractKeyBytes(c.Key, td.KeySchema)
		if err != nil {
			return fmt.Errorf("ops[%d]: %w", c.Index, err)
		}
		if err := checkPriorOwner(prior, td.KeySchema.PK, c.Key[td.KeySchema.PK].T, pk); err != nil {
			return fmt.Errorf("ops[%d]: %w", c.Index, err)
		}
		if cond.IsZero() {
			continue
		}
		ok, err := cond.Evaluate(prior, c.Binds)
		if err != nil {
			return fmt.Errorf("ops[%d] evaluate condition: %w", c.Index, err)
		}
		if !ok {
			return &storage.ConditionFailedAt{Index: c.Index}
		}
	}
	return nil
}
