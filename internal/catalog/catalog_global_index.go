package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// CreateGlobalIndex persists a new global secondary index descriptor.
// The base table must exist; an index name may not collide with an
// existing table, view, or other index.
func (c *Catalog) CreateGlobalIndex(gi types.GlobalIndexDescriptor) (types.GlobalIndexDescriptor, error) {
	return c.createGlobalIndex(gi, true)
}

// CreateGlobalIndexUnbuilt is to CreateGlobalIndex what CreateViewUnbuilt is to CreateView.
func (c *Catalog) CreateGlobalIndexUnbuilt(gi types.GlobalIndexDescriptor) (types.GlobalIndexDescriptor, error) {
	return c.createGlobalIndex(gi, false)
}

func (c *Catalog) createGlobalIndex(gi types.GlobalIndexDescriptor, readable bool) (types.GlobalIndexDescriptor, error) {
	created, err := c.addGlobalIndex(gi, readable)
	if err == nil {
		c.tellDerivedCreated(created.Name)
	}
	return created, err
}

func (c *Catalog) addGlobalIndex(gi types.GlobalIndexDescriptor, readable bool) (types.GlobalIndexDescriptor, error) {
	gi.Name = strings.TrimSpace(gi.Name)
	gi.BaseTable = strings.TrimSpace(gi.BaseTable)
	gi.IndexedColumn = strings.TrimSpace(gi.IndexedColumn)
	if gi.Name == "" {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("global index name required")
	}
	if gi.BaseTable == "" {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("global index %q: base_table required", gi.Name)
	}
	if gi.IndexedColumn == "" {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("global index %q: indexed_column required", gi.Name)
	}
	if gi.Status == "" {
		gi.Status = types.GlobalIndexStatusBuilding
	}
	if err := c.lockToChange(); err != nil {
		return types.GlobalIndexDescriptor{}, err
	}
	defer c.mu.Unlock()
	if _, exists := c.globalIndexes[gi.Name]; exists {
		return types.GlobalIndexDescriptor{}, types.ErrGlobalIndexExists
	}
	if _, exists := c.tables[gi.Name]; exists {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("name %q clashes with an existing table", gi.Name)
	}
	if _, exists := c.views[gi.Name]; exists {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("name %q clashes with an existing materialized view", gi.Name)
	}
	base, ok := c.tables[gi.BaseTable]
	if !ok {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("base table %q: %w", gi.BaseTable, types.ErrTableNotFound)
	}
	batch := c.db.Batch()
	defer batch.Close()
	now := c.next()
	gi.Derivation = derivation(now, readable)
	if err := c.newDerivedLocked(gi.Name, batch); err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("global index %q: %w", gi.Name, err)
	}
	raw, err := json.Marshal(gi)
	if err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("marshal global-index: %w", err)
	}
	if err := batch.Set(storage.KeyGlobalIndex(gi.Name), raw, nil); err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("batch global-index: %w", err)
	}
	// Attach to the base descriptor so the write hook reads the
	// updated list without a separate ListGlobalIndexes call.
	updatedBase := base
	updatedBase.GlobalIndexes = appendUnique(updatedBase.GlobalIndexes, gi.Name)
	baseRaw, err := json.Marshal(updatedBase)
	if err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("marshal base for GI attach: %w", err)
	}
	if err := batch.Set(storage.KeyCatalog(updatedBase.Name), baseRaw, nil); err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("batch base attach: %w", err)
	}
	if err := c.commit(batch, now); err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("persist global-index: %w", err)
	}
	c.globalIndexes[gi.Name] = gi
	c.tables[updatedBase.Name] = updatedBase
	return gi, nil
}

// appendUnique does not write to in, which readers of the old descriptor may have.
func appendUnique(in []string, v string) []string {
	if slices.Contains(in, v) {
		return in
	}
	return append(slices.Clip(in), v)
}

// DescribeGlobalIndex returns the cached descriptor; falls back to a
// pebble Get on cache miss (peer nodes whose catalog cache was never
// warmed for this index will hit this path the first time, similar
// to MV's #536 fallback).
func (c *Catalog) DescribeGlobalIndex(name string) (types.GlobalIndexDescriptor, error) {
	c.rlock()
	gi, ok := c.globalIndexes[name]
	c.mu.RUnlock()
	if ok {
		return gi, nil
	}
	raw, err := c.db.Get(storage.KeyGlobalIndex(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return types.GlobalIndexDescriptor{}, types.ErrGlobalIndexNotFound
	}
	if err != nil {
		return types.GlobalIndexDescriptor{}, err
	}
	var out types.GlobalIndexDescriptor
	if err := json.Unmarshal(raw, &out); err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("decode global-index %s: %w", name, err)
	}
	c.remember(storage.KeyGlobalIndex(name))
	return out, nil
}

// DropGlobalIndex removes an index, with the rows that this store has of it.
func (c *Catalog) DropGlobalIndex(name string) error {
	if name == "" {
		return fmt.Errorf("global index name required")
	}
	if err := c.lockToChange(); err != nil {
		return err
	}
	defer c.mu.Unlock()
	gi, exists := c.globalIndexes[name]
	if !exists {
		return types.ErrGlobalIndexNotFound
	}
	batch := c.db.Batch()
	defer batch.Close()
	if err := c.dropDerivedLocked(name, storage.KeyGlobalIndex(name), batch); err != nil {
		return fmt.Errorf("batch delete global-index: %w", err)
	}
	updatedBase, hasBase := c.tables[gi.BaseTable]
	if hasBase {
		updatedBase.GlobalIndexes = removeString(updatedBase.GlobalIndexes, name)
		baseRaw, err := json.Marshal(updatedBase)
		if err != nil {
			return fmt.Errorf("marshal base for GI detach: %w", err)
		}
		if err := batch.Set(storage.KeyCatalog(updatedBase.Name), baseRaw, nil); err != nil {
			return fmt.Errorf("batch base detach: %w", err)
		}
	}
	if err := c.commit(batch, c.next()); err != nil {
		return fmt.Errorf("persist drop: %w", err)
	}
	if hasBase {
		c.tables[updatedBase.Name] = updatedBase
	}
	delete(c.globalIndexes, name)
	return nil
}

func removeString(in []string, v string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s != v {
			out = append(out, s)
		}
	}
	return out
}

// ListGlobalIndexes returns every descriptor optionally filtered to
// a base table. Order is unspecified.
func (c *Catalog) ListGlobalIndexes(baseTable string) []types.GlobalIndexDescriptor {
	c.rlock()
	defer c.mu.RUnlock()
	out := make([]types.GlobalIndexDescriptor, 0, len(c.globalIndexes))
	for _, gi := range c.globalIndexes {
		if baseTable != "" && gi.BaseTable != baseTable {
			continue
		}
		out = append(out, gi)
	}
	return out
}

// PauseGlobalIndex flips the Paused flag and persists. The Phase 2
// write hook reads this on every cascade — paused indexes skip
// pointer updates until Resume restores the flag. Existing pointer
// data is left alone; Resume + Rebuild closes the gap.
func (c *Catalog) PauseGlobalIndex(name string) (types.GlobalIndexDescriptor, error) {
	return c.setGlobalIndexPaused(name, true)
}

// ResumeGlobalIndex clears the Paused flag. The index follows the writes again,
// but needs a rebuild because of those that it missed.
func (c *Catalog) ResumeGlobalIndex(name string) (types.GlobalIndexDescriptor, error) {
	return c.setGlobalIndexPaused(name, false)
}

func (c *Catalog) setGlobalIndexPaused(name string, paused bool) (types.GlobalIndexDescriptor, error) {
	return c.ChangeGlobalIndex(name, func(gi *types.GlobalIndexDescriptor) error {
		if gi.Paused && !paused {
			c.missedWrites(&gi.Derivation)
		}
		gi.Paused = paused
		if paused {
			gi.Status = types.GlobalIndexStatusPaused
		} else if gi.Status == types.GlobalIndexStatusPaused {
			gi.Status = types.GlobalIndexStatusActive
		}
		return nil
	})
}

// ChangeGlobalIndex changes an index's descriptor and returns what it is now. Nobody
// else changes the descriptor meanwhile.
func (c *Catalog) ChangeGlobalIndex(name string, change func(gi *types.GlobalIndexDescriptor) error) (types.GlobalIndexDescriptor, error) {
	if name == "" {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("global index name required")
	}
	if err := c.lockToChange(); err != nil {
		return types.GlobalIndexDescriptor{}, err
	}
	defer c.mu.Unlock()
	gi, exists := c.globalIndexes[name]
	if !exists {
		return types.GlobalIndexDescriptor{}, types.ErrGlobalIndexNotFound
	}
	if err := change(&gi); errors.Is(err, NoChange) {
		return c.globalIndexes[name], nil
	} else if err != nil {
		return types.GlobalIndexDescriptor{}, err
	}
	raw, err := json.Marshal(gi)
	if err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("marshal global-index: %w", err)
	}
	if err := c.commitOne(storage.KeyGlobalIndex(name), raw); err != nil {
		return types.GlobalIndexDescriptor{}, fmt.Errorf("persist global-index: %w", err)
	}
	c.globalIndexes[name] = gi
	return gi, nil
}
