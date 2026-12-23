package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"

	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/core/index"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Tables, views and indexes are created and dropped in the catalog, which is on shard 0.
// These functions do it whatever API asks for it, with what the other shards need.

func (c *core) createTable(ctx context.Context, td types.TableDescriptor) (types.TableDescriptor, error) {
	defer c.lockTables()()
	return c.addTable(ctx, td)
}

// addTable is createTable for who has locked the tables.
func (c *core) addTable(ctx context.Context, td types.TableDescriptor) (created types.TableDescriptor, err error) {
	if c.manager != nil {
		// Only the leader of the catalog knows that there is no table with this name.
		if err := c.db.ReadBarrierCtx(ctx, barrierTimeout); err != nil {
			return td, err
		}
		if !c.cat.HasTable(td.Name) {
			if err := c.clearDropped(ctx, td.Name); err != nil {
				return td, fmt.Errorf("table %q: %w", td.Name, err)
			}
		}
	}
	if err := c.cat.Create(td); err != nil {
		return td, err
	}
	if created, err = c.cat.Describe(td.Name); err == nil {
		c.addTableToShards(created)
	}
	return created, err
}

// dropTable drops a table, with what derives from it.
func (c *core) dropTable(ctx context.Context, name string) error {
	defer c.lockTables()()
	var derived []string
	for _, t := range c.cat.DerivedTables() {
		if t.Base == name {
			derived = append(derived, t.Name)
		}
	}
	drop := c.cat.Drop
	if c.manager != nil {
		drop = c.cat.DropSharded
	}
	if err := drop(name); err != nil {
		return err
	}
	c.forget(derived...)
	if err := c.db.DeletePluginIndexDescriptorsForTable(name); err != nil {
		return err
	}
	c.dropPluginIndexes(func(desc index.Descriptor) bool { return desc.Table == name })
	if c.manager != nil {
		ctx, cancel := context.WithTimeout(ctx, clearTimeout)
		defer cancel()
		_ = c.clearDropped(ctx, name) // what is left goes before a table gets this name again
	}
	return nil
}

// clearTimeout bounds how long a drop waits for the shards to delete the rows, and the
// creation of a table for those that have none, as far as the catalog knows.
const clearTimeout = 2 * time.Second

// clearDropped deletes the rows of a dropped table on the other shards: they would be those
// of a new table with its name. It returns an error if some may be left.
func (c *core) clearDropped(ctx context.Context, table string) error {
	left, err := c.cat.RowsLeft(table)
	if err != nil {
		return err
	}
	if c.cat.TableRangeShared(table) {
		if left {
			return errors.New("the rows of a dropped table with this name are still stored, among those of another table")
		}
		return nil
	}
	if !left { // unless an older version dropped a table
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, clearTimeout)
		defer cancel()
	}
	err = c.tellParts(ctx, cefaspb.ChangePartRequest_CHANGE_CLEAR, table, c.cat.Clock())
	if !left {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w (%v)", types.ErrRowsLeft, err)
	}
	return c.cat.RowsCleared(table)
}

func (c *core) createView(ctx context.Context, mv types.MaterializedViewDescriptor) (created types.MaterializedViewDescriptor, err error) {
	unlock := c.lockTables()
	created, err = c.cat.CreateView(mv)
	unlock()
	if err == nil {
		c.waitForPeers(ctx)
	}
	return created, err
}

func (c *core) dropView(name string) error {
	defer c.lockTables()()
	if err := c.cat.DropView(name); err != nil {
		return err
	}
	c.forget(name)
	return nil
}

func (c *core) createGlobalIndex(ctx context.Context, gi types.GlobalIndexDescriptor) (created types.GlobalIndexDescriptor, err error) {
	unlock := c.lockTables()
	created, err = c.cat.CreateGlobalIndex(gi)
	unlock()
	if err == nil {
		c.waitForPeers(ctx)
	}
	return created, err
}

func (c *core) dropGlobalIndex(name string) error {
	defer c.lockTables()()
	if err := c.cat.DropGlobalIndex(name); err != nil {
		return err
	}
	c.forget(name)
	return nil
}

// waitForPeers waits until the catalogs of the other nodes have the last change that this
// one has. They follow the log of shard 0, which takes a moment. A node that does not
// answer in time, as in catalogTimeout, may still not have it.
func (c *core) waitForPeers(ctx context.Context) {
	if c.manager == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, catalogTimeout)
	defer cancel()
	req := &cefaspb.ChangePartRequest{Clock: c.cat.Clock()}
	_ = c.manager.EachPeer(ctx, func(ctx context.Context, _ string, peer *grpc.ClientConn) error {
		_, err := cefaspb.NewReplicaClient(peer).ChangePart(ctx, req)
		return err
	})
}

// forget deletes the rows of dropped views and global indexes on the other shards, in the
// background. Until then nobody sees them, also in a new view with the same name.
func (c *core) forget(names ...string) {
	if c.manager == nil || len(names) == 0 {
		return
	}
	clock := c.cat.Clock()
	c.db.Go(func(ctx context.Context) {
		for _, name := range names {
			_ = c.tellParts(ctx, cefaspb.ChangePartRequest_CHANGE_FORGET, name, clock)
		}
	})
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

// sqlCatalog is the catalog of a SQL statement.
type sqlCatalog struct {
	*catalog.Catalog
	core *core
	ctx  context.Context
}

func (s sqlCatalog) Create(td types.TableDescriptor) error {
	_, err := s.core.createTable(s.ctx, td)
	return err
}

func (s sqlCatalog) Drop(name string) error { return s.core.dropTable(s.ctx, name) }

func (s sqlCatalog) CreateView(mv types.MaterializedViewDescriptor) (types.MaterializedViewDescriptor, error) {
	return s.core.createView(s.ctx, mv)
}

func (s sqlCatalog) DropView(name string) error { return s.core.dropView(name) }

func (s sqlCatalog) CreateGlobalIndex(gi types.GlobalIndexDescriptor) (types.GlobalIndexDescriptor, error) {
	return s.core.createGlobalIndex(s.ctx, gi)
}

func (s sqlCatalog) DropGlobalIndex(name string) error { return s.core.dropGlobalIndex(name) }
