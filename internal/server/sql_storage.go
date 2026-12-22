package server

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/routing"
	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// executeSQL runs a statement on the shards that own its rows. Without a
// manager, db has them all.
func executeSQL(ctx context.Context, ex *cefassql.Executor, db *pebble.DB, mgr *cluster.Manager, cat *catalog.Catalog, plan cefassql.Plan) (*cefassql.Result, error) {
	ex.Catalog = cat
	ex.TableCreateHook = func(table string) error {
		td, err := cat.Describe(table)
		if err == nil {
			addTableToShards(mgr, td)
		}
		return err
	}
	ex.TableDropHook = func(table string) error { return removeDroppedTable(db, mgr, cat, table) }
	if mgr == nil {
		ex.Storage = db
		return ex.ExecuteContext(ctx, plan)
	}
	run := func(router *routing.Router) (*cefassql.Result, error) {
		ex.Storage = &sqlStorage{ctx: ctx, mgr: mgr, router: router, cat: cat}
		return ex.ExecuteContext(ctx, plan)
	}
	if !isSelect(plan) {
		if err := mgr.RefreshPlacement(); err != nil {
			return nil, err
		}
		return run(mgr.Router())
	}
	for {
		router := mgr.Router()
		res, err := run(router)
		if err := mgr.RefreshPlacement(); err != nil {
			return nil, err
		}
		if mgr.Router() == router {
			return res, err
		}
		// Rows moved to another shard before or during the read, which may
		// have missed them: read again.
	}
}

// addTableToShards gives the other shards the descriptor of a table that the
// catalog, on shard 0, just created. It is best effort: only the placement audit
// needs those copies.
func addTableToShards(mgr *cluster.Manager, td types.TableDescriptor) {
	if mgr == nil {
		return
	}
	for i, sh := range mgr.Shards() {
		if i == 0 || sh == nil || sh.Storage == nil {
			continue
		}
		if cat, err := catalog.New(sh.Storage); err == nil {
			_ = cat.Create(td)
		}
	}
}

// removeDroppedTable removes what the catalog's Drop leaves: the table's plugin
// index descriptors and its rows on the other shards. Like the descriptor
// updates on those shards, the row deletes are best effort.
func removeDroppedTable(db *pebble.DB, mgr *cluster.Manager, cat *catalog.Catalog, table string) error {
	if err := db.DeletePluginIndexDescriptorsForTable(table); err != nil {
		return err
	}
	removeCachedPluginIndexDescriptorsForTable(table)
	if mgr == nil || cat.TableRangeShared(table) {
		return nil
	}
	for i, sh := range mgr.Shards() {
		if i == 0 || sh == nil || sh.Storage == nil {
			continue
		}
		_ = sh.Storage.DeleteTableData(table)
	}
	return nil
}

func isSelect(plan cefassql.Plan) bool {
	switch plan.(type) {
	case *cefassql.PlanGetItem, *cefassql.PlanQuery, *cefassql.PlanScan, *cefassql.PlanSpatial, *cefassql.PlanANN:
		return true
	}
	return false
}

// sqlStorage is the storage of a SQL statement in a cluster. It reads and
// writes a key on the shard that owns it, and reads indexes and whole tables on
// every shard.
//
// A shard can also have rows it does not own: after a split, the parent keeps
// the rows that moved until it deletes them, and they no longer get writes.
// Reads skip those.
type sqlStorage struct {
	ctx    context.Context
	mgr    *cluster.Manager
	router *routing.Router
	cat    *catalog.Catalog
}

func (s *sqlStorage) owns(shard uint32, token uint64) bool {
	owner, err := s.router.ShardForUint64(token)
	return err == nil && owner == shard
}

func (s *sqlStorage) ownsItem(shard uint32, ks types.KeySchema, item types.Item) (bool, error) {
	pk, err := pkBytesFromItem(item, ks)
	return err == nil && s.owns(shard, s.router.TokenForPK(pk)), err
}

func (s *sqlStorage) open(sh *cluster.Shard) (*pebble.DB, error) {
	if sh.Storage == nil {
		return nil, fmt.Errorf("cluster: read shard %d has no storage", sh.ID)
	}
	sh.Storage.AttachTTLResolver(s.cat.Describe)
	return sh.Storage, nil
}

func (s *sqlStorage) owner(pk []byte) (*pebble.DB, error) {
	sh, err := s.mgr.ReadShardForPK(pk, 0)
	if err != nil {
		return nil, err
	}
	return s.open(sh)
}

func (s *sqlStorage) GetItem(table string, ks types.KeySchema, key types.Item) (types.Item, error) {
	pk, err := pkBytesFromItem(key, ks)
	if err != nil {
		return nil, err
	}
	db, err := s.owner(pk)
	if err != nil {
		return nil, err
	}
	return db.GetItem(table, ks, key)
}

func (s *sqlStorage) VisitPartition(table string, ks types.KeySchema, pkVal types.AttributeValue, r pebble.KeyRange, visit pebble.RowVisitor) error {
	pk, err := storage.AttrCanonicalBytes(pkVal)
	if err != nil {
		return fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	db, err := s.owner(pk)
	if err != nil {
		return err
	}
	return db.VisitPartition(table, ks, pkVal, r, visit)
}

func (s *sqlStorage) GSIShards() ([]pebble.GSIReader, error) {
	shards, err := s.mgr.ReadShards(0)
	if err != nil {
		return nil, err
	}
	out := make([]pebble.GSIReader, len(shards))
	for i, sh := range shards {
		db, err := s.open(sh)
		if err != nil {
			return nil, err
		}
		out[i] = db.OwnedGSI(func(pk []byte) bool { return s.owns(sh.ID, s.router.TokenForPK(pk)) })
	}
	return out, nil
}

// VisitTable reads one shard after the other, from a peer when this node has no
// replica of it.
func (s *sqlStorage) VisitTable(table string, visit pebble.RowVisitor) error {
	shards, err := s.mgr.OwnerShards()
	if err != nil {
		return err
	}
	for _, sh := range shards {
		read := s.visitPeer
		if s.mgr.HasLocalReplica(sh) {
			read = s.visitLocal
		}
		if more, err := read(sh, table, visit); err != nil || !more {
			return err
		}
	}
	return nil
}

func (s *sqlStorage) visitLocal(sh *cluster.Shard, table string, visit pebble.RowVisitor) (more bool, err error) {
	db, err := s.open(sh)
	if err != nil {
		return false, err
	}
	more = true
	err = db.VisitTableCtx(s.ctx, table, func(key, row []byte) (bool, error) {
		if token, ok := storage.PrimaryTokenFromKey(key); !ok || !s.owns(sh.ID, token) {
			return true, nil
		}
		var err error
		more, err = visit(key, row)
		return more, err
	})
	return more, err
}

func (s *sqlStorage) visitPeer(sh *cluster.Shard, table string, visit pebble.RowVisitor) (more bool, err error) {
	td, err := s.cat.Describe(table)
	if err != nil {
		return false, err
	}
	ctx, stop := context.WithCancel(s.ctx)
	defer stop()
	items, errs := s.mgr.PeerScanShard(ctx, sh.ID, table)
	for pb := range items {
		item, err := pbToItem(pb.GetAttributes())
		if err != nil {
			return false, fmt.Errorf("decode row of peer shard %d: %w", sh.ID, err)
		}
		if ok, err := s.ownsItem(sh.ID, td.KeySchema, item); err != nil {
			return false, err
		} else if !ok {
			continue
		}
		row, err := storage.EncodeItem(item)
		if err != nil {
			return false, err
		}
		if more, err := visit(nil, row); err != nil || !more {
			return false, err
		}
	}
	if err := <-errs; err != nil {
		return false, status.Errorf(codes.Unavailable, "peer scan shard %d: %v", sh.ID, err)
	}
	return true, nil
}

func (s *sqlStorage) ScanTable(table string, limit int) ([]types.Item, error) {
	var out []types.Item
	err := s.VisitTable(table, func(key, row []byte) (bool, error) {
		item, err := storage.DecodeItem(row)
		if err != nil {
			return false, fmt.Errorf("decode at key %q: %w", key, err)
		}
		out = append(out, item)
		return limit <= 0 || len(out) < limit, nil
	})
	return out, err
}

func (s *sqlStorage) SpatialQueryItems(td types.TableDescriptor, idxName string, q pebble.SpatialQuery) ([]types.Item, error) {
	shards, err := s.mgr.ReadShards(0)
	if err != nil {
		return nil, err
	}
	var out []types.Item
	for _, sh := range shards {
		db, err := s.open(sh)
		if err != nil {
			return nil, err
		}
		got, err := s.ownedSpatial(sh.ID, db, td, idxName, q)
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
		if q.Limit > 0 && len(out) >= q.Limit {
			return out[:q.Limit], nil
		}
	}
	return out, nil
}

// ownedSpatial returns up to q.Limit rows that the shard owns. The rows it does
// not own use up the limit of a read, so it may take a larger one.
func (s *sqlStorage) ownedSpatial(shard uint32, db *pebble.DB, td types.TableDescriptor, idxName string, q pebble.SpatialQuery) ([]types.Item, error) {
	for limit := q.Limit; ; q.Limit *= 2 {
		got, err := db.SpatialQueryItems(td, idxName, q)
		if err != nil {
			return nil, err
		}
		owned := make([]types.Item, 0, len(got))
		for _, item := range got {
			ok, err := s.ownsItem(shard, td.KeySchema, item)
			if err != nil {
				return nil, err
			}
			if ok {
				owned = append(owned, item)
			}
		}
		if limit <= 0 || len(owned) >= limit || len(got) < q.Limit {
			return owned, nil
		}
	}
}

// write runs do on the shards that must get a write of this key.
func (s *sqlStorage) write(ks types.KeySchema, key types.Item, do func(routedWriteTargets) error) error {
	pk, err := pkBytesFromItem(key, ks)
	if err != nil {
		return err
	}
	targets, err := routeWriteTargets(nil, s.mgr, pk)
	if err != nil {
		return err
	}
	defer targets.Release()
	return do(targets)
}

func (s *sqlStorage) PutItemWith(td types.TableDescriptor, item types.Item, opts pebble.PutOptions) error {
	return s.write(td.KeySchema, item, func(t routedWriteTargets) error {
		return t.PutItemWith(td, item, opts)
	})
}

func (s *sqlStorage) PutItemFunc(td types.TableDescriptor, item types.Item, opts pebble.PutOptions, check func(prior types.Item) error) (prior types.Item, err error) {
	err = s.write(td.KeySchema, item, func(t routedWriteTargets) (err error) {
		if prior, err = t.primary.PutItemFunc(td, item, opts, check); err != nil {
			return err
		}
		return t.MirrorPutItem(td, item)
	})
	return prior, err
}

func (s *sqlStorage) DeleteItemWith(td types.TableDescriptor, key types.Item, opts pebble.DeleteOptions) error {
	return s.write(td.KeySchema, key, func(t routedWriteTargets) error {
		return t.DeleteItemWith(td, key, opts)
	})
}

func (s *sqlStorage) UpdateItemFunc(td types.TableDescriptor, key types.Item, fn func(prior types.Item) (types.Item, error)) (prior, next types.Item, err error) {
	err = s.write(td.KeySchema, key, func(t routedWriteTargets) (err error) {
		if prior, next, err = t.primary.UpdateItemFunc(td, key, fn); err != nil || next == nil {
			return err
		}
		return t.MirrorPutItem(td, next)
	})
	return prior, next, err
}

func (s *sqlStorage) DeleteItemFunc(td types.TableDescriptor, key types.Item, check func(prior types.Item) error) (prior types.Item, err error) {
	err = s.write(td.KeySchema, key, func(t routedWriteTargets) (err error) {
		if prior, err = t.primary.DeleteItemFunc(td, key, check); err != nil {
			return err
		}
		for _, mirror := range t.mirrors {
			if err := mirror.DeleteItemWith(td, key, pebble.DeleteOptions{}); err != nil {
				return err
			}
		}
		return nil
	})
	return prior, err
}
