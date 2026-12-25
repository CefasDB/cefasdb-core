package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/metrics"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// core is what HTTP, gRPC and SQL share: it runs each operation on the shard that
// has the item, also while a split or a range move takes items from one shard to
// another. A handler never keeps the store of a shard for later, because the item
// may no longer be there.
type core struct {
	db      *pebble.DB       // the only store or, with a manager, that of shard 0
	cat     *catalog.Catalog // on shard 0
	manager *cluster.Manager // nil with one store
	cluster Cluster          // shard 0's Raft; nil when not running in raft mode
	metrics *metrics.Metrics // nil when metrics disabled
}

func (c *core) attachManager(m *cluster.Manager) {
	c.manager = m
	if m != nil && c.cat != nil {
		m.OnOpen(func(sh *cluster.Shard) {
			sh.Storage.AttachTTLResolver(c.cat.Describe)
			sh.Storage.SetDerivedTables(c.cat)
		})
	}
}

// on runs do on the store that has a partition. With a manager, do runs again when
// it fails because the partition moves, maybe on another store. So do must have no
// effect if it fails that way: in particular it must not read after its write.
func (c *core) on(ctx context.Context, pk []byte, do func(*pebble.DB) error) error {
	if c.manager == nil {
		return do(c.db)
	}
	return c.manager.Route(ctx, pk, func(sh *cluster.Shard) error { return do(sh.Storage) })
}

// onItem is on for the partition of an item or a key.
func (c *core) onItem(ctx context.Context, ks types.KeySchema, item types.Item, do func(*pebble.DB) error) error {
	pk, err := pkBytesFromItem(item, ks)
	if err != nil {
		return err
	}
	return c.on(ctx, pk, do)
}

// read is on for a read of the partition. A strong one runs only on the leader of
// the shard, once that has applied every earlier write.
func (c *core) read(ctx context.Context, pk []byte, strong bool, do func(*pebble.DB) error) error {
	// With one Raft group the handler has made sure of that: see strongRead.
	strong = strong && (c.manager != nil || c.cluster == nil)
	return c.on(ctx, pk, func(db *pebble.DB) error {
		if strong {
			if err := db.ReadBarrierCtx(ctx, barrierTimeout); err != nil {
				return err
			}
		}
		return do(db)
	})
}

// strongRead returns nil once the node has applied every earlier write, which only
// the leader can tell. With several shards that is the leader of shard 0: no node
// leads them all, so a strong read of several partitions can miss the latest writes
// on the other shards.
func (c *core) strongRead() error {
	if c.cluster == nil {
		return nil
	}
	if !c.cluster.IsLeader() {
		return &pebble.NotLeaderError{LeaderURL: c.cluster.LeaderHTTPAddr()}
	}
	if err := c.cluster.Barrier(barrierTimeout); err != nil {
		return fmt.Errorf("barrier: %w", err)
	}
	return nil
}

func (c *core) getItem(ctx context.Context, td types.TableDescriptor, key types.Item, strong bool) (item types.Item, err error) {
	if t, ok := c.view(td.Name); ok {
		return c.viewItem(ctx, t, key, strong)
	}
	pk, err := pkBytesFromItem(key, td.KeySchema)
	if err != nil {
		return nil, err
	}
	err = c.read(ctx, pk, strong, func(db *pebble.DB) (err error) {
		item, err = db.GetItemCtx(ctx, td.Name, td.KeySchema, key)
		return err
	})
	return item, err
}

func (c *core) putItem(ctx context.Context, td types.TableDescriptor, item types.Item, opts pebble.PutOptions) error {
	return c.onItem(ctx, td.KeySchema, item, func(db *pebble.DB) error { return db.PutItemWithCtx(ctx, td, item, opts) })
}

func (c *core) deleteItem(ctx context.Context, td types.TableDescriptor, key types.Item, opts pebble.DeleteOptions) error {
	return c.onItem(ctx, td.KeySchema, key, func(db *pebble.DB) error { return db.DeleteItemWithCtx(ctx, td, key, opts) })
}

// onEach runs do for each store that has some of the partitions, at the same time,
// with the positions of those in pks. do is like that of on.
func (c *core) onEach(ctx context.Context, pks [][]byte, do func(db *pebble.DB, of []int) error) error {
	if len(pks) == 0 {
		return nil
	}
	if c.manager == nil {
		all := make([]int, len(pks))
		for i := range all {
			all[i] = i
		}
		return do(c.db, all)
	}
	return c.manager.RouteEach(ctx, pks, func(sh *cluster.Shard, of []int) error {
		if err := c.manager.Local(sh); err != nil {
			return err
		}
		return do(sh.Storage, of)
	})
}

// visitTable visits every row of a table once, as storage holds it. A shard
// without a replica on this node is read from a peer.
func (c *core) visitTable(ctx context.Context, table string, visit pebble.RowVisitor) error {
	return c.eachRow(ctx, table, visit, func(item types.Item) (bool, error) {
		row, err := storage.EncodeItem(item)
		if err != nil {
			return false, err
		}
		return visit(nil, row)
	}, func() error { return nil })
}

// scanTable is visitTable for decoded rows.
func (c *core) scanTable(ctx context.Context, table string, visit func(types.Item) (more bool, err error)) error {
	return c.sendTable(ctx, table, visit, func() error { return nil })
}

// sendTable is scanTable for a visitor that keeps the rows until send takes them to somebody
// who can be slow: see pebble.PartReader.Between.
func (c *core) sendTable(ctx context.Context, table string, visit func(types.Item) (more bool, err error), send func() error) error {
	err := c.eachRow(ctx, table, func(key, row []byte) (bool, error) {
		item, err := storage.DecodeItem(row)
		if err != nil {
			return false, fmt.Errorf("decode at key %q: %w", key, err)
		}
		return visit(item)
	}, visit, send)
	if err != nil {
		return err
	}
	return send()
}

// allItems returns every item of a table.
func (c *core) allItems(ctx context.Context, table string) (out []types.Item, err error) {
	err = c.scanTable(ctx, table, func(item types.Item) (bool, error) {
		out = append(out, item)
		return true, nil
	})
	return out, err
}

// errStopped ends a read of parts because a visitor failed. The error of the
// visitor itself could look like one of the read, which would then run again.
var errStopped = errors.New("the visitor failed")

func (c *core) eachRow(ctx context.Context, table string, stored pebble.RowVisitor, decoded func(types.Item) (bool, error), between func() error) error {
	if t, ok := c.view(table); ok {
		return c.visitDerived(ctx, t, nil, ordered{between: between}, 0, false, func(key []byte, row storage.Derived) (bool, error) { return stored(key, row.Row) })
	}
	var failed error
	done := false
	take := func(more bool, err error) (bool, error) {
		done = !more || err != nil
		if err != nil {
			failed, err = err, errStopped
		}
		return more, err
	}
	local := func(ctx context.Context, r pebble.PartReader) error {
		r = r.Between(func() error {
			_, err := take(!done, between())
			return err
		})
		return r.VisitTableCtx(ctx, table, func(key, row []byte) (bool, error) { return take(stored(key, row)) })
	}
	var err error
	if c.manager == nil {
		err = local(ctx, c.db.Owned())
	} else {
		var ks types.KeySchema
		if ks, err = c.cat.KeySchema(table); err != nil {
			return err
		}
		err = c.manager.EachPart(ctx, false, func(ctx context.Context, sh *cluster.Shard, part pebble.Part) error {
			switch {
			case done:
				return nil
			case sh.HasReplica():
				return local(ctx, sh.Storage.Part(part))
			}
			err := c.manager.ScanPeer(ctx, sh, part, table, func(row *cefaspb.Item) (bool, error) {
				item, err := pbToItem(row.GetAttributes())
				if err != nil {
					return false, fmt.Errorf("decode row of peer shard %d: %w", sh.ID, err)
				}
				// An older peer sends all that it has, also what the shard gave away.
				pk, err := pkBytesFromItem(item, ks)
				if err != nil {
					return false, fmt.Errorf("row of peer shard %d: %w", sh.ID, err)
				}
				if !part.Has(storage.TokenForPK(pk)) {
					return true, nil
				}
				more, err := take(decoded(item))
				if err != nil {
					return false, err
				}
				return take(more, between())
			})
			if err != nil && failed == nil && !cluster.Moving(err) && ctx.Err() == nil {
				err = status.Errorf(codes.Unavailable, "peer scan shard %d: %v", sh.ID, err)
			}
			return err
		})
	}
	if failed != nil {
		return failed
	}
	return err
}

// spatialQuery runs a spatial query on every shard. Spatial indexes are
// partitioned like the items, so any shard can have some of the rows.
func (c *core) spatialQuery(ctx context.Context, td types.TableDescriptor, idxName string, q pebble.SpatialQuery) ([]types.Item, error) {
	var out []types.Item
	limit := q.Limit
	read := func(r pebble.PartReader) error {
		if limit > 0 {
			if q.Limit = limit - len(out); q.Limit == 0 {
				return nil
			}
		}
		got, err := r.SpatialQueryItems(td, idxName, q)
		out = append(out, got...)
		return err
	}
	if c.manager == nil {
		err := read(c.db.Owned())
		return out, err
	}
	err := c.manager.EachPart(ctx, false, func(_ context.Context, sh *cluster.Shard, part pebble.Part) error {
		if err := c.manager.Local(sh); err != nil {
			return err
		}
		return read(sh.Storage.Part(part))
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// batchWrite calls write for each store that gets some of the ops.
func (c *core) batchWrite(ctx context.Context, td types.TableDescriptor, ops []pebble.BatchOp, write func(*pebble.DB, []pebble.BatchOp) error) error {
	started := time.Now()
	pks := make([][]byte, len(ops))
	for i, op := range ops {
		pk, err := pkBytesFromItem(batchOpItem(op), td.KeySchema)
		if err != nil {
			return err
		}
		pks[i] = pk
	}
	err := c.onEach(ctx, pks, func(db *pebble.DB, of []int) error { return write(db, pick(ops, of)) })
	if err != nil {
		return err
	}
	for i, op := range ops {
		c.observeRangeMetric(rangeMetricWrite, pks[i], estimatedItemBytes(batchOpItem(op)), started)
	}
	return nil
}

// batchWriteItem applies ops, each shard's in one atomic batch.
func (c *core) batchWriteItem(ctx context.Context, td types.TableDescriptor, ops []pebble.BatchOp) error {
	return c.batchWrite(ctx, td, ops, func(db *pebble.DB, group []pebble.BatchOp) error {
		return db.BatchWriteItemCtx(ctx, td, group)
	})
}

// batchOpItem returns the item that an op puts, or the key that it deletes.
func batchOpItem(op pebble.BatchOp) types.Item {
	if op.Op == pebble.BatchOpDelete {
		return op.Key
	}
	return op.Item
}

// batchGet returns the items of keys, in order, with nil for the missing ones.
func (c *core) batchGet(ctx context.Context, table string, ks types.KeySchema, keys []types.Item) ([]types.Item, error) {
	if t, ok := c.view(table); ok {
		return c.viewItems(ctx, t, keys)
	}
	started := time.Now()
	pks := make([][]byte, len(keys))
	for i, key := range keys {
		pk, err := pkBytesFromItem(key, ks)
		if err != nil {
			return nil, err
		}
		pks[i] = pk
	}
	out := make([]types.Item, len(keys))
	err := c.onEach(ctx, pks, func(db *pebble.DB, of []int) error {
		got, err := db.BatchGetItemCtx(ctx, table, ks, pick(keys, of))
		if err != nil {
			return err
		}
		for i, item := range got {
			out[of[i]] = item
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	for i, item := range out {
		c.observeRangeMetric(rangeMetricRead, pks[i], itemOrPKBytes(item, pks[i]), started)
	}
	return out, nil
}

// viewItems is batchGet for a view.
func (c *core) viewItems(ctx context.Context, t *derived.Table, keys []types.Item) ([]types.Item, error) {
	out, errs := make([]types.Item, len(keys)), make([]error, len(keys))
	turns := make(chan struct{}, 16)
	var wg sync.WaitGroup
	for i, key := range keys {
		turns <- struct{}{}
		wg.Go(func() {
			defer func() { <-turns }()
			if out[i], errs[i] = c.viewItem(ctx, t, key, false); errors.Is(errs[i], types.ErrItemNotFound) {
				errs[i] = nil
			}
		})
	}
	wg.Wait()
	return out, errors.Join(errs...)
}

// pick returns the elements of all at some positions.
func pick[T any](all []T, of []int) []T {
	if len(of) == len(all) {
		return all // each position is there once, in order
	}
	out := make([]T, len(of))
	for i, at := range of {
		out[i] = all[at]
	}
	return out
}

// allStores returns the store of every shard that has a replica on this node.
func (c *core) allStores() []*pebble.DB {
	if c.manager == nil {
		return []*pebble.DB{c.db}
	}
	var out []*pebble.DB
	for _, sh := range c.manager.Shards() {
		if sh.HasReplica() {
			out = append(out, sh.Storage)
		}
	}
	return out
}

// lockTables keeps the tables as they are for a split or a range move, which waits
// for unlock before it lists the tables whose rows it must take along.
func (c *core) lockTables() (unlock func()) {
	if c.manager == nil {
		return func() {}
	}
	return c.manager.LockTables()
}

// compact compacts a table, or the keys in [lower, upper), on every shard.
func (c *core) compact(table string, lower, upper []byte, parallelize bool) ([]pebble.CompactionResult, error) {
	run := func(db *pebble.DB) (pebble.CompactionResult, error) { return db.CompactTable(table, parallelize) }
	if table == "" {
		if len(lower) == 0 || len(upper) == 0 {
			return nil, fmt.Errorf("table or lower/upper range is required")
		}
		run = func(db *pebble.DB) (pebble.CompactionResult, error) {
			return db.CompactRange(lower, upper, parallelize)
		}
	} else if _, err := c.cat.Describe(table); err != nil {
		return nil, err
	}
	var out []pebble.CompactionResult
	for _, db := range c.allStores() {
		res, err := run(db)
		if err != nil {
			return nil, err
		}
		out = append(out, res)
	}
	return out, nil
}
