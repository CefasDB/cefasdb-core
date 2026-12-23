package server

import (
	"context"
	"fmt"

	"github.com/CefasDb/cefasdb/internal/cluster"
	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// executeSQL runs a statement on the shards that own its rows.
func (c *core) executeSQL(ctx context.Context, ex *cefassql.Executor, plan cefassql.Plan) (*cefassql.Result, error) {
	ex.Catalog = sqlCatalog{Catalog: c.cat, core: c, ctx: ctx}
	ex.Storage = &sqlStorage{ctx: ctx, core: c}
	return ex.ExecuteContext(ctx, plan)
}

// sqlStorage is the storage of a SQL statement. In a cluster, it reads and writes a
// key on the shard that owns it, and reads indexes and whole tables on every shard.
type sqlStorage struct {
	*core
	ctx context.Context
}

func (s *sqlStorage) GetItem(table string, ks types.KeySchema, key types.Item) (item types.Item, err error) {
	if t, ok := s.view(table); ok {
		return s.viewItem(s.ctx, t, key, false)
	}
	err = s.onItem(s.ctx, ks, key, func(db *pebble.DB) (err error) {
		item, err = db.GetItem(table, ks, key)
		return err
	})
	return item, err
}

func (s *sqlStorage) VisitPartition(table string, ks types.KeySchema, pkVal types.AttributeValue, r pebble.KeyRange, visit pebble.RowVisitor) error {
	if t, ok := s.view(table); ok {
		return s.visitView(s.ctx, t, pkVal, r, r.Limit, false, func(_ types.Item, row []byte) (bool, error) { return visit(nil, row) })
	}
	pk, err := storage.AttrCanonicalBytes(pkVal)
	if err != nil {
		return fmt.Errorf("PK %q: %w", ks.PK, err)
	}
	return s.on(s.ctx, pk, func(db *pebble.DB) error { return db.VisitPartition(table, ks, pkVal, r, visit) })
}

func (s *sqlStorage) VisitGSI(td types.TableDescriptor, idxName string, pkVal types.AttributeValue, r pebble.KeyRange, visit pebble.RowVisitor) error {
	q := ordered{desc: r.Desc, of: td, gsi: idxName, pk: pkVal, keys: r}
	return s.visitInOrder(s.ctx, q, r.Limit, false, func(key []byte, row storage.Derived) (bool, error) { return visit(key, row.Row) })
}

func (s *sqlStorage) EachGSIPart(ctx context.Context, read func(context.Context, pebble.GSIReader) error) error {
	if s.manager == nil {
		return read(ctx, s.db.Owned())
	}
	return s.manager.EachPart(ctx, true, func(ctx context.Context, sh *cluster.Shard, part pebble.Part) error {
		if sh.HasReplica() {
			return read(ctx, sh.Storage.Part(part))
		}
		return read(ctx, peerPart{core: s.core, ctx: ctx, shard: sh, part: part})
	})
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
