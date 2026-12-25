package catalog

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// derivedTables are the materialized views and the global indexes as those who write and
// read their rows need them.
type derivedTables struct {
	byName map[string]*derived.Table
	from   map[string][]*derived.Table // by base table
	live   map[string][]*derived.Table // those that follow its writes
	tables map[string]*types.TableDescriptor
	clock  uint64 // these are all, up to here
	whole  bool   // or there can be older ones, too: see Catalog.Whole
}

// derivedTables is cheap unless a descriptor changed: every write of a row asks for it.
func (c *Catalog) derivedTables() *derivedTables {
	if known := c.derived.Load(); known != nil && !c.stale.some.Load() {
		return known
	}
	c.rlock()
	defer c.mu.RUnlock()
	if known := c.derived.Load(); known != nil {
		return known
	}
	all := &derivedTables{byName: map[string]*derived.Table{}, from: map[string][]*derived.Table{}, live: map[string][]*derived.Table{}, tables: map[string]*types.TableDescriptor{}}
	if all.whole = c.whole.Load(); all.whole {
		all.clock = c.clock
	}
	for name, td := range c.tables {
		all.tables[name] = &td
	}
	add := func(t *derived.Table) {
		if _, hides := c.tables[t.Name]; hides {
			return // nobody can read it
		}
		all.byName[t.Name] = t
		all.from[t.Base] = append(all.from[t.Base], t)
	}
	for _, mv := range c.views {
		if base, ok := c.tables[mv.BaseTable]; ok {
			add(derived.View(mv, base.KeySchema))
		}
	}
	for _, gi := range c.globalIndexes {
		if base, ok := c.tables[gi.BaseTable]; ok {
			add(derived.Index(gi, base.KeySchema))
		}
	}
	for base, of := range all.from {
		slices.SortFunc(of, func(a, b *derived.Table) int { return strings.Compare(a.Name, b.Name) })
		for _, t := range of {
			if t.Live {
				all.live[base] = append(all.live[base], t)
			}
		}
	}
	c.derived.Store(all)
	c.asked.Store(all)
	return all
}

// InUse reports whether the rows under a name can be those of a table, a view or a global
// index, or of a table with a longer name, as far as anyone knows who has asked this catalog
// for one. So if it returns false, nobody here has written such rows yet. It does not wait
// for a change of the catalog that is in progress.
func (c *Catalog) InUse(name string) bool {
	all := c.asked.Load()
	return all != nil && (!all.whole || all.tables[name] != nil || all.byName[name] != nil || rangeShared(all.tables, name))
}

// DerivedTable returns a materialized view or a global index.
func (c *Catalog) DerivedTable(name string) (*derived.Table, bool) {
	t, ok := c.derivedTables().byName[name]
	return t, ok
}

// DerivedTables returns the materialized views and the global indexes.
func (c *Catalog) DerivedTables() (all []*derived.Table) {
	for _, t := range c.derivedTables().byName {
		all = append(all, t)
	}
	slices.SortFunc(all, func(a, b *derived.Table) int { return strings.Compare(a.Name, b.Name) })
	return all
}

// DerivedFrom makes the catalog the pebble.DerivedTables of the stores.
func (c *Catalog) DerivedFrom(table string, keys types.KeySchema) (*types.TableDescriptor, []*derived.Table, uint64, error) {
	all := c.derivedTables()
	if !all.whole {
		return nil, nil, all.clock, fmt.Errorf("%w: %w", pebble.ErrCatalogBehind, pebble.ErrLoading)
	}
	if t, ok := all.byName[table]; ok {
		return nil, nil, all.clock, fmt.Errorf("%s: %w", t, types.ErrDerivedTable)
	}
	td := all.tables[table]
	if td == nil {
		return nil, nil, all.clock, fmt.Errorf("%w: %s", types.ErrTableNotFound, table)
	}
	if !sameKeys(td.KeySchema, keys) { // it was dropped, and there is another one now
		return nil, nil, all.clock, fmt.Errorf("%w: table %q has other keys now", pebble.ErrCatalogBehind, table)
	}
	return td, all.live[table], all.clock, nil
}

// sameKeys reports whether a row has the same key in two tables.
func sameKeys(a, b types.KeySchema) bool {
	return a.PK == b.PK && a.SK == b.SK && (a.SK == "" || a.Ordered == b.Ordered)
}

// Moved returns a table as those who move its rows need it: with the derived tables that
// have what its rows give them.
func (c *Catalog) Moved(td types.TableDescriptor) pebble.MovedTable {
	moved := pebble.MovedTable{TableDescriptor: td}
	for _, t := range c.derivedTables().from[td.Name] {
		if t.Filled() {
			moved.Derived = append(moved.Derived, t)
		}
	}
	return moved
}

// OnDerivedCreated calls created with each view and global index that this catalog
// creates.
func (c *Catalog) OnDerivedCreated(created func(name string)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.derivedCreated = append(c.derivedCreated, created)
}

func (c *Catalog) tellDerivedCreated(name string) {
	c.mu.RLock()
	tell := c.derivedCreated
	c.mu.RUnlock()
	for _, created := range tell {
		created(name)
	}
}

// Clock returns a number that grows with every change of a table, a view or a global
// index. The catalog knows all changes up to it, and maybe later ones. If the store goes
// back, so does the clock. It is 0 before the catalog has all: see Whole.
func (c *Catalog) Clock() uint64 { return c.derivedTables().clock }

// derivation returns that of a new view or index. One that is not readable is like those
// of an earlier version.
func derivation(now uint64, readable bool) types.Derivation {
	if !readable {
		return types.Derivation{}
	}
	return types.Derivation{Created: now, Generation: now}
}

// newDerivedLocked makes a batch ready for a new view or index with a name.
func (c *Catalog) newDerivedLocked(name string, b *pebbledb.Batch) error {
	if !pebble.TableNameSafe(name) {
		return fmt.Errorf("name %q must not contain '/'", name)
	}
	return c.forget(name, b) // there can be rows of a dropped one
}

// forget makes a batch delete the rows of a view or an index that this store has. The
// caller holds the lock.
func (c *Catalog) forget(name string, b *pebbledb.Batch) error {
	if _, ok := c.tables[name]; ok || c.tableRangeSharedLocked(name) {
		return nil // the rows of others have such keys too
	}
	lower, upper := storage.PrefixTable(name)
	return b.DeleteRange(lower, upper, nil)
}

// ResumeView ends the pause of a view. An EAGER one follows the writes again, but needs a
// rebuild.
func (c *Catalog) ResumeView(name string) error {
	_, err := c.ChangeView(name, func(mv *types.MaterializedViewDescriptor) error {
		if mv.Status != types.MVStatusPaused {
			return NoChange
		}
		mv.Status = types.MVStatusActive
		if mv.RefreshPolicy.Mode == types.RefreshModeEager {
			c.missedWrites(&mv.Derivation)
		}
		return nil
	})
	return err
}

// missedWrites records that a view or an index did not follow some writes. No rebuild that
// began before makes up for them. The caller holds c.mu.
func (c *Catalog) missedWrites(d *types.Derivation) { d.Generation, d.Built = c.next(), 0 }

// StartRebuild begins a new generation of a view or an index.
func (c *Catalog) StartRebuild(name string) (*derived.Table, error) {
	if !pebble.TableNameSafe(name) { // of an older version
		return nil, fmt.Errorf("name %q must not contain '/': create it again with another name", name)
	}
	if err := c.lockToChange(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	generation := c.next()
	commit := func(key []byte, descriptor any) error {
		raw, err := json.Marshal(descriptor)
		if err != nil {
			return err
		}
		b := c.db.Batch()
		defer b.Close()
		if err := b.Set(key, raw, nil); err != nil {
			return err
		}
		return c.commit(b, generation)
	}
	if mv, ok := c.views[name]; ok {
		mv.Derivation.Generation = generation
		if mv.Status != types.MVStatusPaused {
			mv.Status = types.MVStatusBuilding
		}
		if err := commit(storage.KeyMaterializedView(name), mv); err != nil {
			return nil, fmt.Errorf("persist view: %w", err)
		}
		c.views[name] = mv
		return derived.View(mv, c.tables[mv.BaseTable].KeySchema), nil
	}
	gi, ok := c.globalIndexes[name]
	if !ok {
		return nil, types.ErrTableNotFound
	}
	gi.Derivation.Generation = generation
	if !gi.Paused {
		gi.Status = types.GlobalIndexStatusBuilding
	}
	if err := commit(storage.KeyGlobalIndex(name), gi); err != nil {
		return nil, fmt.Errorf("persist global index: %w", err)
	}
	c.globalIndexes[name] = gi
	return derived.Index(gi, c.tables[gi.BaseTable].KeySchema), nil
}

// Tick makes the clock go on, and returns it. Nothing else changes.
func (c *Catalog) Tick() (clock uint64, err error) {
	if err := c.lockToChange(); err != nil {
		return 0, err
	}
	defer c.mu.Unlock()
	b := c.db.Batch()
	defer b.Close()
	clock = c.next()
	return clock, c.commit(b, clock)
}

// EndRebuild records how the rebuild of a generation ended. complete is that of the
// types.Derivation. A view or an index that somebody pauses, even during the rebuild, stays
// paused.
func (c *Catalog) EndRebuild(t *derived.Table, complete uint64, failed error) error {
	end := func(d *types.Derivation, status *string) error {
		if d.Generation != t.Generation {
			return NoChange // a later rebuild began, or it is another view with this name
		}
		if *status != types.MVStatusPaused {
			*status = types.MVStatusActive
			if failed != nil {
				*status = types.MVStatusFailed
			}
		}
		if failed == nil {
			if d.Built = t.Generation; d.Created == 0 {
				d.Created = t.Generation
			}
			if d.Complete == 0 {
				d.Complete = complete
			}
		}
		return nil
	}
	var err error
	if t.Index {
		_, err = c.ChangeGlobalIndex(t.Name, func(gi *types.GlobalIndexDescriptor) error {
			return end(&gi.Derivation, &gi.Status)
		})
	} else {
		_, err = c.ChangeView(t.Name, func(mv *types.MaterializedViewDescriptor) error {
			if failed == nil {
				mv.LastRefreshAtUnix = time.Now().Unix()
			}
			return end(&mv.Derivation, &mv.Status)
		})
	}
	return err
}
