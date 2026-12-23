package server

import (
	"context"
	"fmt"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// executeSQL runs a statement on the shards that own its rows.
func (c *core) executeSQL(ctx context.Context, ex *cefassql.Executor, plan cefassql.Plan) (*cefassql.Result, error) {
	ex.Catalog = c.cat
	ex.TableCreateHook = func(table string) error {
		td, err := c.cat.Describe(table)
		if err == nil {
			c.addTableToShards(td)
		}
		return err
	}
	ex.TableDropHook = c.removeDroppedTable
	ex.Storage = c.db
	if c.manager != nil {
		ex.Storage = &sqlStorage{ctx: ctx, core: c}
	}
	if changesTables(plan) {
		defer c.lockTables()()
	}
	return ex.ExecuteContext(ctx, plan)
}

func changesTables(plan cefassql.Plan) bool {
	switch plan.(type) {
	case *cefassql.PlanCreateTable, *cefassql.PlanDropTable,
		*cefassql.PlanCreateMaterializedView, *cefassql.PlanDropMaterializedView,
		*cefassql.PlanCreateGlobalIndex, *cefassql.PlanDropGlobalIndex:
		return true
	}
	return false
}

// addTableToShards gives the other shards the descriptor of a table that the
// catalog, on shard 0, just created. It is best effort: only the placement audit
// needs those copies.
func (c *core) addTableToShards(td types.TableDescriptor) {
	c.eachOtherCatalog(func(cat *catalog.Catalog) { _ = cat.Create(td) })
}

// updateTableOnShards is addTableToShards after a change of the descriptor.
func (c *core) updateTableOnShards(td types.TableDescriptor) {
	c.eachOtherCatalog(func(cat *catalog.Catalog) { _ = cat.UpdateTable(td) })
}

func (c *core) eachOtherCatalog(do func(*catalog.Catalog)) {
	c.eachOtherShard(func(sh *cluster.Shard) {
		if cat, err := catalog.New(sh.Storage); err == nil {
			do(cat)
		}
	})
}

// eachOtherShard runs do for the shards but the first one that have a replica on
// this node.
func (c *core) eachOtherShard(do func(*cluster.Shard)) {
	if c.manager == nil {
		return
	}
	for _, sh := range c.manager.Shards() {
		if sh.ID != 0 && sh.HasReplica() {
			do(sh)
		}
	}
}

// removeDroppedTable removes what the catalog's Drop leaves: the table's plugin
// index descriptors and its rows on the other shards. Like the descriptor
// updates on those shards, the row deletes are best effort.
func (c *core) removeDroppedTable(table string) error {
	if err := c.db.DeletePluginIndexDescriptorsForTable(table); err != nil {
		return err
	}
	removeCachedPluginIndexDescriptorsForTable(table)
	if !c.cat.TableRangeShared(table) {
		c.eachOtherShard(func(sh *cluster.Shard) { _ = sh.Storage.DeleteTableData(table) })
	}
	return nil
}

// sqlStorage is the storage of a SQL statement in a cluster. It reads and
// writes a key on the shard that owns it, and reads indexes and whole tables on
// every shard.
type sqlStorage struct {
	*core
	ctx context.Context
}

func (s *sqlStorage) GetItem(table string, ks types.KeySchema, key types.Item) (item types.Item, err error) {
	err = s.onItem(s.ctx, ks, key, func(db *pebble.DB) (err error) {
		item, err = db.GetItem(table, ks, key)
		return err
	})
	return item, err
}

func (s *sqlStorage) VisitPartition(table string, ks types.KeySchema, pkVal types.AttributeValue, r pebble.KeyRange, visit pebble.RowVisitor) error {
	pk, err := storage.AttrCanonicalBytes(pkVal)
	if err != nil {
		return fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	return s.on(s.ctx, pk, func(db *pebble.DB) error { return db.VisitPartition(table, ks, pkVal, r, visit) })
}

func (s *sqlStorage) EachGSIPart(ctx context.Context, read func(context.Context, pebble.GSIReader) error) error {
	return s.onParts(ctx, true, func(ctx context.Context, r pebble.PartReader) error { return read(ctx, r) })
}

func (s *sqlStorage) VisitTable(table string, visit pebble.RowVisitor) error {
	return s.visitTable(s.ctx, table, visit)
}

func (s *sqlStorage) ScanTable(table string, limit int) ([]types.Item, error) {
	var out []types.Item
	err := s.scanTable(s.ctx, table, func(item types.Item) (bool, error) {
		out = append(out, item)
		return limit <= 0 || len(out) < limit, nil
	})
	return out, err
}

func (s *sqlStorage) SpatialQueryItems(td types.TableDescriptor, idxName string, q pebble.SpatialQuery) ([]types.Item, error) {
	return s.spatialQuery(s.ctx, td, idxName, q)
}

func (s *sqlStorage) PutItemWith(td types.TableDescriptor, item types.Item, opts pebble.PutOptions) error {
	return s.onItem(s.ctx, td.KeySchema, item, func(db *pebble.DB) error { return db.PutItemWith(td, item, opts) })
}

func (s *sqlStorage) PutItemFunc(td types.TableDescriptor, item types.Item, opts pebble.PutOptions, check func(prior types.Item) error) (prior types.Item, err error) {
	err = s.onItem(s.ctx, td.KeySchema, item, func(db *pebble.DB) (err error) {
		prior, err = db.PutItemFunc(td, item, opts, check)
		return err
	})
	return prior, err
}

func (s *sqlStorage) DeleteItemWith(td types.TableDescriptor, key types.Item, opts pebble.DeleteOptions) error {
	return s.onItem(s.ctx, td.KeySchema, key, func(db *pebble.DB) error { return db.DeleteItemWith(td, key, opts) })
}

func (s *sqlStorage) UpdateItemFunc(td types.TableDescriptor, key types.Item, fn func(prior types.Item) (types.Item, error)) (prior, next types.Item, err error) {
	err = s.onItem(s.ctx, td.KeySchema, key, func(db *pebble.DB) (err error) {
		prior, next, err = db.UpdateItemFunc(td, key, fn)
		return err
	})
	return prior, next, err
}

func (s *sqlStorage) DeleteItemFunc(td types.TableDescriptor, key types.Item, check func(prior types.Item) error) (prior types.Item, err error) {
	err = s.onItem(s.ctx, td.KeySchema, key, func(db *pebble.DB) (err error) {
		prior, err = db.DeleteItemFunc(td, key, check)
		return err
	})
	return prior, err
}
