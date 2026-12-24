// Package catalog persists table schemas as JSON descriptors under
// cefas/catalog/<name>. It caches descriptors in memory after the first
// load so the request path doesn't hit Pebble for every operation.
//
// Pure invariant logic (descriptor validation, stream ARN/label
// generation, deep cloning) lives in
// internal/catalog/domain — this file is the Pebble-backed adapter.
package catalog

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/catalog/domain"
	"github.com/CefasDb/cefasdb/internal/core/model"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

type Catalog struct {
	db *pebble.DB

	mu            sync.RWMutex
	tables        map[string]types.TableDescriptor
	views         map[string]types.MaterializedViewDescriptor
	serviceLevels map[string]types.ServiceLevelDescriptor
	globalIndexes map[string]types.GlobalIndexDescriptor
	clock         uint64      // the catalog has every change up to here
	term          uint64      // in which this node leads, for the change in progress
	whole         atomic.Bool // it has read a store with all its rows: see Whole

	stale          stale
	derived        atomic.Pointer[derivedTables] // nil after a change of a descriptor
	asked          atomic.Pointer[derivedTables] // the last ones that anybody got
	derivedCreated []func(name string)

	slUpdateMu        sync.RWMutex
	slUpdateListeners []func(name string)
}

// OnServiceLevelChanged registers fn to be invoked whenever a
// service-level descriptor is created, altered, or dropped. The
// callback receives the SL name. Used by the quota controller
// (#499) for hot reload: it invalidates its cached bucket so the
// next Begin call rebuilds from the fresh descriptor.
func (c *Catalog) OnServiceLevelChanged(fn func(name string)) {
	c.slUpdateMu.Lock()
	c.slUpdateListeners = append(c.slUpdateListeners, fn)
	c.slUpdateMu.Unlock()
}

func (c *Catalog) notifyServiceLevelChanged(name string) {
	c.slUpdateMu.RLock()
	listeners := make([]func(string), len(c.slUpdateListeners))
	copy(listeners, c.slUpdateListeners)
	c.slUpdateMu.RUnlock()
	for _, fn := range listeners {
		fn(name)
	}
}

// New returns the catalog that a store has now. It fails with pebble.ErrLoading if the
// store does not have all its rows.
func New(db *pebble.DB) (*Catalog, error) {
	c := &Catalog{db: db}
	if err := c.loadEverything(); err != nil {
		return nil, err
	}
	return c, nil
}

// Open returns the catalog of a server, which follows its store: see Follow and Whole. Raft
// must be open, since it knows whether the store has all its rows.
func Open(db *pebble.DB) (*Catalog, error) {
	c, err := New(db)
	if errors.Is(err, pebble.ErrLoading) {
		c, err = &Catalog{db: db}, nil
	}
	if err != nil {
		return nil, err
	}
	c.Follow()
	return c, nil
}

// loadEverything reads all the descriptors. If it fails, those that the catalog has
// stay.
func (c *Catalog) loadEverything() error {
	now, err := c.storeNow()
	if err != nil {
		return err
	}
	defer now.Close()
	clock, err := readClock(now)
	if err != nil {
		return err
	}
	tables, err := loadAll(now, storage.PrefixCatalog, decodeTable)
	if err != nil {
		return fmt.Errorf("catalog load: %w", err)
	}
	views, err := loadAll(now, storage.PrefixMaterializedViews, decodeView)
	if err != nil {
		return fmt.Errorf("catalog view load: %w", err)
	}
	levels, err := loadAll(now, storage.PrefixServiceLevels, decodeServiceLevel)
	if err != nil {
		return fmt.Errorf("catalog service-level load: %w", err)
	}
	indexes, err := loadAll(now, storage.PrefixGlobalIndexes, decodeGlobalIndex)
	if err != nil {
		return fmt.Errorf("catalog global-index load: %w", err)
	}
	c.tables, c.views, c.serviceLevels, c.globalIndexes, c.clock = tables, views, levels, indexes, clock
	c.derived.Store(nil)
	c.whole.Store(true)
	return nil
}

func loadAll[D any](from *pebbledb.Snapshot, within func() (lower, upper []byte), decode func(raw []byte) (string, D, error)) (map[string]D, error) {
	lower, upper := within()
	it, err := from.NewIter(&pebbledb.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	all := map[string]D{}
	for valid := it.First(); valid; valid = it.Next() {
		name, d, err := decode(it.Value())
		if err != nil {
			return nil, fmt.Errorf("decode descriptor at %s: %w", it.Key(), err)
		}
		all[name] = d
	}
	return all, it.Error()
}

// Reload drops the in-memory cache and re-reads every descriptor from
// Pebble. Useful in tests and after admin tools rewrite the catalog
// out-of-band.
func (c *Catalog) Reload() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.loadEverything()
}

// Create persists a new table. Returns ErrTableAlreadyExists if the name
// is taken.
func (c *Catalog) Create(td types.TableDescriptor) error {
	if td.Name == "" {
		return fmt.Errorf("table name required")
	}
	if !pebble.TableNameSafe(td.Name) {
		return fmt.Errorf("table name %q must not contain '/'", td.Name)
	}
	if td.KeySchema.PK == "" {
		return fmt.Errorf("KeySchema.PK required")
	}
	if err := domain.NormalizeDescriptor(&td); err != nil {
		return err
	}
	td.MaterializedViews, td.GlobalIndexes = nil, nil // those of the table that a backup had are not its own
	if len(td.TextIndexes) > 0 {
		if err := c.db.ReadBarrier(5 * time.Second); err != nil {
			return err
		}
	}
	if err := c.lockToChange(); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if _, ok := c.tables[td.Name]; ok {
		return types.ErrTableAlreadyExists
	}
	if err := c.derivedNameLocked(td.Name); err != nil {
		return err
	}
	// Rows left by a dropped table would be served as the new table's.
	if left, err := c.db.TableHasData(td.Name); err != nil {
		return err
	} else if left {
		return fmt.Errorf("table %q: rows of a dropped table are still stored under this name", td.Name)
	}
	if len(td.TextIndexes) > 0 {
		if _, err := c.db.Get(storage.KeyCatalog(td.Name)); err == nil {
			return types.ErrTableAlreadyExists
		} else if !errors.Is(err, pebble.ErrNotFound) {
			return err
		}
	}
	streamDesc, err := c.newStreamDescriptor(td)
	if err != nil {
		return err
	}
	b, err := json.Marshal(td)
	if err != nil {
		return fmt.Errorf("marshal descriptor: %w", err)
	}
	batch := c.db.Batch()
	defer batch.Close()
	if err := batch.Set(storage.KeyCatalog(td.Name), b, nil); err != nil {
		return fmt.Errorf("batch descriptor: %w", err)
	}
	if streamDesc != nil {
		streamBytes, err := marshalStreamDescriptor(*streamDesc)
		if err != nil {
			return err
		}
		if err := batch.Set(storage.KeyStreamDescriptor(streamDesc.StreamArn), streamBytes, nil); err != nil {
			return fmt.Errorf("batch stream descriptor: %w", err)
		}
	}
	if err := c.commit(batch, c.next()); err != nil {
		return fmt.Errorf("persist descriptors: %w", err)
	}
	c.tables[td.Name] = domain.CloneTableDescriptor(td)
	return nil
}

// Describe returns the descriptor for the given table. Falls back to a
// Pebble Get on cache miss so followers see tables replicated through
// the Raft log without needing to be told to reload — the FSM applies
// the descriptor key, and the next Describe pulls it through.
func (c *Catalog) Describe(name string) (types.TableDescriptor, error) {
	c.rlock()
	td, ok := c.tables[name]
	if !ok {
		if mv, mvOk := c.views[name]; mvOk {
			c.mu.RUnlock()
			return mvToTableDescriptor(mv), nil
		}
	}
	c.mu.RUnlock()
	if ok {
		return domain.CloneTableDescriptor(td), nil
	}
	// CDC alias (#523): "<base>_cdc" is a synthetic queryable shape
	// over the existing changelog. Falls through here so Scan / Query
	// can dispatch to scanCDC without a separate Describe surface.
	if base, ok := cdcAliasBase(name); ok {
		baseTD, err := c.describeUncached(base)
		if err == nil {
			return cdcSyntheticDescriptor(baseTD), nil
		}
	}
	raw, err := c.db.Get(storage.KeyCatalog(name))
	if err == pebble.ErrNotFound {
		// Cross-shard MV cascade: peer nodes receive BatchWriteItem
		// with the MV's name as the table. The MV descriptor lives at
		// KeyMaterializedView, not KeyCatalog, so the table-key lookup
		// misses on cold caches. Fall through to the MV key before
		// declaring the table absent.
		mvRaw, mvErr := c.db.Get(storage.KeyMaterializedView(name))
		if mvErr == nil {
			_, mv, jerr := decodeView(mvRaw)
			if jerr != nil {
				return types.TableDescriptor{}, fmt.Errorf("decode view: %w", jerr)
			}
			c.remember(storage.KeyMaterializedView(name))
			return mvToTableDescriptor(mv), nil
		}
		if !errors.Is(mvErr, pebble.ErrNotFound) {
			return types.TableDescriptor{}, mvErr
		}
		return types.TableDescriptor{}, types.ErrTableNotFound
	}
	if err != nil {
		return types.TableDescriptor{}, err
	}
	var fresh types.TableDescriptor
	if err := json.Unmarshal(raw, &fresh); err != nil {
		return types.TableDescriptor{}, fmt.Errorf("decode descriptor: %w", err)
	}
	if err := domain.NormalizeDescriptor(&fresh); err != nil {
		return types.TableDescriptor{}, err
	}
	c.remember(storage.KeyCatalog(name))
	return fresh, nil
}

// HasTable reports whether there is a table with a name, which a view is not.
func (c *Catalog) HasTable(name string) bool {
	c.rlock()
	defer c.mu.RUnlock()
	_, ok := c.tables[name]
	return ok
}

// KeySchema returns the immutable primary key schema for a table
// without cloning the full descriptor on cache hits. Hot read paths
// only need PK/SK names, not the whole index/stream descriptor surface.
func (c *Catalog) KeySchema(name string) (types.KeySchema, error) {
	c.rlock()
	td, ok := c.tables[name]
	c.mu.RUnlock()
	if ok {
		return td.KeySchema, nil
	}
	td, err := c.Describe(name)
	if err != nil {
		return types.KeySchema{}, err
	}
	return td.KeySchema, nil
}

// List returns descriptors of every known table.
func (c *Catalog) List() []types.TableDescriptor {
	var tables map[string]types.TableDescriptor
	now, err := c.storeNow()
	if err == nil {
		defer now.Close()
		tables, err = loadAll(now, storage.PrefixCatalog, decodeTable)
	}
	if err != nil {
		c.rlock()
		defer c.mu.RUnlock()
		tables = c.tables
	}
	out := make([]types.TableDescriptor, 0, len(tables))
	for _, td := range tables {
		out = append(out, domain.CloneTableDescriptor(td))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// DescribeStream returns persisted metadata for one table stream ARN.
func (c *Catalog) DescribeStream(streamArn string) (types.StreamDescriptor, error) {
	raw, err := c.db.Get(storage.KeyStreamDescriptor(streamArn))
	if err == pebble.ErrNotFound {
		return types.StreamDescriptor{}, types.ErrStreamNotFound
	}
	if err != nil {
		return types.StreamDescriptor{}, err
	}
	var desc types.StreamDescriptor
	if err := json.Unmarshal(raw, &desc); err != nil {
		return types.StreamDescriptor{}, fmt.Errorf("decode stream descriptor: %w", err)
	}
	domain.NormalizeStreamMetadata(&desc)
	return desc, nil
}

// ListStreams returns stream metadata, optionally filtered by table name.
func (c *Catalog) ListStreams(table string) ([]types.StreamDescriptor, error) {
	lower, upper := storage.PrefixStreamDescriptors()
	it, err := c.db.Iter(lower, upper)
	if err != nil {
		return nil, err
	}
	defer it.Close()

	var out []types.StreamDescriptor
	for valid := it.First(); valid; valid = it.Next() {
		var desc types.StreamDescriptor
		raw := append([]byte(nil), it.Value()...)
		if err := json.Unmarshal(raw, &desc); err != nil {
			return nil, fmt.Errorf("decode stream descriptor at %s: %w", it.Key(), err)
		}
		domain.NormalizeStreamMetadata(&desc)
		if table != "" && desc.TableName != table {
			continue
		}
		out = append(out, desc)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreationRequestDateTime == out[j].CreationRequestDateTime {
			return out[i].StreamArn < out[j].StreamArn
		}
		return out[i].CreationRequestDateTime < out[j].CreationRequestDateTime
	})
	return out, nil
}

// NoChange is what a change function returns to leave the descriptor as it is.
var NoChange = errors.New("catalog: no change")

// UpdateTable persists an in-place mutation of an existing
// descriptor (TTL, future tags, etc.). Returns ErrTableNotFound when
// the name is unknown. The replacement keeps td.Name, KeySchema, and
// indexes — callers are responsible for not mutating fields the
// storage layer treats as immutable, except KeySchema.Ordered, which
// stays as it is. It overwrites what others changed since the
// caller read td: use ChangeTable to change some of the fields.
func (c *Catalog) UpdateTable(td types.TableDescriptor) error {
	_, err := c.ChangeTable(td.Name, func(current *types.TableDescriptor) error {
		*current = td
		return nil
	})
	return err
}

// ChangeTable changes a table's descriptor and returns what it is now. change gets a
// copy; nobody else changes the descriptor meanwhile.
func (c *Catalog) ChangeTable(name string, change func(td *types.TableDescriptor) error) (types.TableDescriptor, error) {
	if name == "" {
		return types.TableDescriptor{}, fmt.Errorf("table name required")
	}
	if err := c.lockToChange(); err != nil {
		return types.TableDescriptor{}, err
	}
	defer c.mu.Unlock()
	existing, ok := c.tables[name]
	if !ok {
		return types.TableDescriptor{}, types.ErrTableNotFound
	}
	td := domain.CloneTableDescriptor(existing)
	if err := change(&td); errors.Is(err, NoChange) {
		return domain.CloneTableDescriptor(existing), nil
	} else if err != nil {
		return types.TableDescriptor{}, err
	}
	if err := c.updateTableLocked(existing, &td); err != nil {
		return types.TableDescriptor{}, err
	}
	return domain.CloneTableDescriptor(td), nil
}

func (c *Catalog) updateTableLocked(existing types.TableDescriptor, td *types.TableDescriptor) error {
	td.KeySchema.Ordered = existing.KeySchema.Ordered
	if err := domain.NormalizeDescriptor(td); err != nil {
		return err
	}
	if err := domain.ApplyStreamUpdateSemantics(existing, td); err != nil {
		return err
	}
	if !reflect.DeepEqual(existing.TextIndexes, td.TextIndexes) {
		return fmt.Errorf("native text indexes are immutable; an explicit backfill migration is required")
	}
	if len(existing.TextIndexes) > 0 && existing.TTLAttribute != td.TTLAttribute {
		return fmt.Errorf("native text-table expiration is immutable; create it with its TTL attribute")
	}
	oldStreamEnabled := domain.StreamEnabled(existing)
	newStreamEnabled := domain.StreamEnabled(*td)
	var closedStream *types.StreamDescriptor
	if oldStreamEnabled && !newStreamEnabled {
		desc, err := c.closeStreamDescriptor(existing)
		if err != nil {
			return err
		}
		closedStream = desc
	}
	var newStream *types.StreamDescriptor
	if !oldStreamEnabled && newStreamEnabled {
		desc, err := c.newStreamDescriptor(*td)
		if err != nil {
			return err
		}
		newStream = desc
	}
	b, err := json.Marshal(td)
	if err != nil {
		return fmt.Errorf("marshal descriptor: %w", err)
	}
	batch := c.db.Batch()
	defer batch.Close()
	if err := batch.Set(storage.KeyCatalog(td.Name), b, nil); err != nil {
		return fmt.Errorf("batch descriptor: %w", err)
	}
	for _, desc := range []*types.StreamDescriptor{closedStream, newStream} {
		if desc == nil {
			continue
		}
		streamBytes, err := marshalStreamDescriptor(*desc)
		if err != nil {
			return err
		}
		if err := batch.Set(storage.KeyStreamDescriptor(desc.StreamArn), streamBytes, nil); err != nil {
			return fmt.Errorf("batch stream descriptor: %w", err)
		}
	}
	if err := c.commit(batch, c.next()); err != nil {
		return fmt.Errorf("persist descriptor: %w", err)
	}
	c.tables[td.Name] = domain.CloneTableDescriptor(*td)
	return nil
}

func (c *Catalog) newStreamDescriptor(td types.TableDescriptor) (*types.StreamDescriptor, error) {
	if !domain.StreamEnabled(td) {
		return nil, nil
	}
	if td.LatestStreamArn == "" || td.LatestStreamLabel == "" {
		return nil, fmt.Errorf("stream metadata requires latest stream ARN and label")
	}
	changeIndex, err := c.db.CurrentChangeIndex()
	if err != nil {
		return nil, fmt.Errorf("load stream starting sequence: %w", err)
	}
	starting := strconv.FormatUint(changeIndex+1, 10)
	return &types.StreamDescriptor{
		StreamArn:               td.LatestStreamArn,
		StreamLabel:             td.LatestStreamLabel,
		TableName:               td.Name,
		StreamStatus:            types.StreamStatusEnabled,
		StreamViewType:          domain.StreamViewType(td),
		CreationRequestDateTime: time.Now().UnixNano(),
		KeySchema:               td.KeySchema,
		Shards: []types.StreamShardDescriptor{
			{
				ShardID: model.StreamShardIDSingle.String(),
				SequenceNumberRange: types.StreamSequenceNumberRange{
					StartingSequenceNumber: starting,
				},
			},
		},
	}, nil
}

func (c *Catalog) closeStreamDescriptor(td types.TableDescriptor) (*types.StreamDescriptor, error) {
	if td.LatestStreamArn == "" {
		return nil, nil
	}
	desc, err := c.DescribeStream(td.LatestStreamArn)
	if err == types.ErrStreamNotFound {
		desc = types.StreamDescriptor{
			StreamArn:               td.LatestStreamArn,
			StreamLabel:             td.LatestStreamLabel,
			TableName:               td.Name,
			StreamStatus:            types.StreamStatusEnabled,
			StreamViewType:          domain.StreamViewType(td),
			CreationRequestDateTime: time.Now().UnixNano(),
			KeySchema:               td.KeySchema,
			Shards: []types.StreamShardDescriptor{
				{
					ShardID: model.StreamShardIDSingle.String(),
					SequenceNumberRange: types.StreamSequenceNumberRange{
						StartingSequenceNumber: "1",
					},
				},
			},
		}
	} else if err != nil {
		return nil, err
	}
	changeIndex, err := c.db.CurrentChangeIndex()
	if err != nil {
		return nil, fmt.Errorf("load stream ending sequence: %w", err)
	}
	ending := strconv.FormatUint(changeIndex, 10)
	domain.NormalizeStreamMetadata(&desc)
	desc.StreamStatus = types.StreamStatusDisabled
	for i := range desc.Shards {
		if desc.Shards[i].SequenceNumberRange.EndingSequenceNumber == "" {
			desc.Shards[i].SequenceNumberRange.EndingSequenceNumber = ending
		}
	}
	return &desc, nil
}

func marshalStreamDescriptor(desc types.StreamDescriptor) ([]byte, error) {
	domain.NormalizeStreamMetadata(&desc)
	raw, err := json.Marshal(desc)
	if err != nil {
		return nil, fmt.Errorf("marshal stream descriptor: %w", err)
	}
	return raw, nil
}

// Drop removes a table, with its views and global indexes, and the rows that this store
// has of them.
func (c *Catalog) Drop(name string) error { return c.drop(name, false) }

// DropSharded is Drop for a table with rows on other shards too: RowsLeft returns true
// until RowsCleared.
func (c *Catalog) DropSharded(name string) error { return c.drop(name, true) }

// RowsLeft says whether other shards may have rows of a dropped table with this name: then
// drop is what the clock of the catalog was at the last drop, and otherwise it is 0.
func (c *Catalog) RowsLeft(name string) (drop uint64, err error) {
	raw, err := c.db.Get(storage.KeyDroppedTable(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	return decodeClock(raw), err
}

// RowsCleared says that no shard has rows from before a drop any more.
func (c *Catalog) RowsCleared(name string, drop uint64) error {
	if err := c.lockToChange(); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if last, err := c.RowsLeft(name); err != nil || last != drop {
		return err
	}
	b := c.db.Batch()
	defer b.Close()
	if err := b.Delete(storage.KeyDroppedTable(name), nil); err != nil {
		return err
	}
	return c.db.CommitInTerm(b, c.term)
}

func (c *Catalog) drop(name string, sharded bool) error {
	if err := c.lockToChange(); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if _, ok := c.tables[name]; !ok {
		return types.ErrTableNotFound
	}
	b := c.db.Batch()
	defer b.Close()
	// The rows go with the descriptor, so the name can be reused empty. A
	// table whose key range other tables' keys share keeps its rows (a
	// table created later under its name is refused while they remain).
	if !c.tableRangeSharedLocked(name) {
		lower, upper := storage.PrefixTable(name)
		if err := b.DeleteRange(lower, upper, nil); err != nil {
			return fmt.Errorf("delete table data: %w", err)
		}
	}
	// What derives from the table goes too: nothing would change it any more.
	var views, indexes []string
	for _, mv := range c.views {
		if mv.BaseTable == name {
			views = append(views, mv.Name)
			if err := c.dropDerivedLocked(mv.Name, storage.KeyMaterializedView(mv.Name), b); err != nil {
				return fmt.Errorf("delete view %q: %w", mv.Name, err)
			}
		}
	}
	for _, gi := range c.globalIndexes {
		if gi.BaseTable == name {
			indexes = append(indexes, gi.Name)
			if err := c.dropDerivedLocked(gi.Name, storage.KeyGlobalIndex(gi.Name), b); err != nil {
				return fmt.Errorf("delete global index %q: %w", gi.Name, err)
			}
		}
	}
	if err := b.Delete(storage.KeyCatalog(name), nil); err != nil {
		return fmt.Errorf("delete descriptor: %w", err)
	}
	now := c.next()
	if sharded {
		if err := b.Set(storage.KeyDroppedTable(name), binary.BigEndian.AppendUint64(nil, now), nil); err != nil {
			return fmt.Errorf("batch dropped table: %w", err)
		}
	}
	if err := c.commit(b, now); err != nil {
		return fmt.Errorf("drop table: %w", err)
	}
	delete(c.tables, name)
	for _, name := range views {
		delete(c.views, name)
	}
	for _, name := range indexes {
		delete(c.globalIndexes, name)
	}
	return nil
}

// TableRangeShared reports whether keys of another table can fall in the
// key range of table name, so that deleting the range would delete them:
// a name with '/' (rows of "a/p" lie inside table "a"), a table whose name
// extends name with '/', or the table whose CDC custody keys
// (cefas/t/<table>cdc-custody/) form name's range.
func (c *Catalog) TableRangeShared(name string) bool {
	c.rlock()
	defer c.mu.RUnlock()
	return c.tableRangeSharedLocked(name)
}

func (c *Catalog) tableRangeSharedLocked(name string) bool { return rangeShared(c.tables, name) }

func rangeShared[D any](tables map[string]D, name string) bool {
	if !pebble.TableNameSafe(name) {
		return true
	}
	for other := range tables {
		if other == name {
			continue
		}
		if strings.HasPrefix(other, name+"/") || other+"cdc-custody" == name {
			return true
		}
	}
	return false
}

func (c *Catalog) CreateView(mv types.MaterializedViewDescriptor) (types.MaterializedViewDescriptor, error) {
	return c.createView(mv, true)
}

// CreateViewUnbuilt is CreateView for a view that cannot be built yet, because a node does not
// change it in its writes. Nobody can read it before the end of its first build.
func (c *Catalog) CreateViewUnbuilt(mv types.MaterializedViewDescriptor) (types.MaterializedViewDescriptor, error) {
	return c.createView(mv, false)
}

func (c *Catalog) createView(mv types.MaterializedViewDescriptor, readable bool) (types.MaterializedViewDescriptor, error) {
	created, err := c.addView(mv, readable)
	if err == nil {
		c.tellDerivedCreated(created.Name)
	}
	return created, err
}

func (c *Catalog) addView(mv types.MaterializedViewDescriptor, readable bool) (types.MaterializedViewDescriptor, error) {
	if mv.Name == "" {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("view name required")
	}
	if err := domain.NormalizeMVDescriptor(&mv); err != nil {
		return types.MaterializedViewDescriptor{}, err
	}
	if err := c.lockToChange(); err != nil {
		return types.MaterializedViewDescriptor{}, err
	}
	defer c.mu.Unlock()
	if _, exists := c.views[mv.Name]; exists {
		return types.MaterializedViewDescriptor{}, types.ErrMVAlreadyExists
	}
	if _, exists := c.tables[mv.Name]; exists {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("name %q clashes with an existing table", mv.Name)
	}
	if err := c.derivedNameLocked(mv.Name); err != nil {
		return types.MaterializedViewDescriptor{}, err
	}
	base, ok := c.tables[mv.BaseTable]
	if !ok {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("base table %q: %w", mv.BaseTable, types.ErrTableNotFound)
	}
	if mv.Status == "" {
		mv.Status = types.MVStatusBuilding
	}
	batch := c.db.Batch()
	defer batch.Close()
	now := c.next()
	mv.Derivation = derivation(now, readable)
	if err := c.newDerivedLocked(mv.Name, batch); err != nil {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("materialized view %q: %w", mv.Name, err)
	}
	if err := batch.Delete(storage.KeyMVRefreshCursor(mv.Name), nil); err != nil {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("batch view: %w", err)
	}
	raw, err := json.Marshal(mv)
	if err != nil {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("marshal view: %w", err)
	}
	if err := batch.Set(storage.KeyMaterializedView(mv.Name), raw, nil); err != nil {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("batch view: %w", err)
	}
	updatedBase := domain.CloneTableDescriptor(base)
	if !slices.Contains(updatedBase.MaterializedViews, mv.Name) {
		updatedBase.MaterializedViews = appendUnique(updatedBase.MaterializedViews, mv.Name)
		baseRaw, err := json.Marshal(updatedBase)
		if err != nil {
			return types.MaterializedViewDescriptor{}, fmt.Errorf("marshal base: %w", err)
		}
		if err := batch.Set(storage.KeyCatalog(updatedBase.Name), baseRaw, nil); err != nil {
			return types.MaterializedViewDescriptor{}, fmt.Errorf("batch base: %w", err)
		}
	}
	if err := c.commit(batch, now); err != nil {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("persist view: %w", err)
	}
	c.views[mv.Name] = mv
	c.tables[updatedBase.Name] = updatedBase
	return mv, nil
}

func (c *Catalog) DescribeView(name string) (types.MaterializedViewDescriptor, error) {
	c.rlock()
	mv, ok := c.views[name]
	c.mu.RUnlock()
	if ok {
		return mv, nil
	}
	raw, err := c.db.Get(storage.KeyMaterializedView(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return types.MaterializedViewDescriptor{}, types.ErrMVNotFound
	}
	if err != nil {
		return types.MaterializedViewDescriptor{}, err
	}
	_, out, err := decodeView(raw)
	if err != nil {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("decode view %s: %w", name, err)
	}
	c.remember(storage.KeyMaterializedView(name))
	return out, nil
}

func (c *Catalog) ListViews(baseTable string) []types.MaterializedViewDescriptor {
	c.rlock()
	defer c.mu.RUnlock()
	out := make([]types.MaterializedViewDescriptor, 0, len(c.views))
	for _, mv := range c.views {
		if baseTable != "" && mv.BaseTable != baseTable {
			continue
		}
		out = append(out, mv)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ChangeView changes a view's descriptor and returns what it is now. Nobody else
// changes the descriptor meanwhile.
func (c *Catalog) ChangeView(name string, change func(mv *types.MaterializedViewDescriptor) error) (types.MaterializedViewDescriptor, error) {
	if name == "" {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("view name required")
	}
	if err := c.lockToChange(); err != nil {
		return types.MaterializedViewDescriptor{}, err
	}
	defer c.mu.Unlock()
	mv, ok := c.views[name]
	if !ok {
		return types.MaterializedViewDescriptor{}, types.ErrMVNotFound
	}
	if err := change(&mv); errors.Is(err, NoChange) {
		return c.views[name], nil
	} else if err != nil {
		return types.MaterializedViewDescriptor{}, err
	}
	if err := domain.NormalizeMVDescriptor(&mv); err != nil {
		return types.MaterializedViewDescriptor{}, err
	}
	raw, err := json.Marshal(mv)
	if err != nil {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("marshal view: %w", err)
	}
	if err := c.commitOne(storage.KeyMaterializedView(name), raw); err != nil {
		return types.MaterializedViewDescriptor{}, fmt.Errorf("persist view: %w", err)
	}
	c.views[name] = mv
	return mv, nil
}

// derivedNameLocked returns an error if a view or a global index has the name.
func (c *Catalog) derivedNameLocked(name string) error {
	if _, ok := c.views[name]; ok {
		return fmt.Errorf("name %q clashes with an existing materialized view", name)
	}
	if _, ok := c.globalIndexes[name]; ok {
		return fmt.Errorf("name %q clashes with an existing global index", name)
	}
	return nil
}

// DropView removes a view, with the rows that this store has of it.
func (c *Catalog) DropView(name string) error {
	if err := c.lockToChange(); err != nil {
		return err
	}
	defer c.mu.Unlock()
	mv, ok := c.views[name]
	if !ok {
		return types.ErrMVNotFound
	}
	batch := c.db.Batch()
	defer batch.Close()
	if err := c.dropDerivedLocked(name, storage.KeyMaterializedView(name), batch); err != nil {
		return fmt.Errorf("delete view: %w", err)
	}
	if base, baseOK := c.tables[mv.BaseTable]; baseOK {
		updated := domain.CloneTableDescriptor(base)
		updated.MaterializedViews = removeString(updated.MaterializedViews, name)
		baseRaw, err := json.Marshal(updated)
		if err != nil {
			return fmt.Errorf("marshal base after detach: %w", err)
		}
		if err := batch.Set(storage.KeyCatalog(updated.Name), baseRaw, nil); err != nil {
			return fmt.Errorf("batch detach: %w", err)
		}
		if err := c.commit(batch, c.next()); err != nil {
			return fmt.Errorf("persist drop: %w", err)
		}
		c.tables[updated.Name] = updated
	} else {
		if err := c.commit(batch, c.next()); err != nil {
			return fmt.Errorf("persist drop: %w", err)
		}
	}
	delete(c.views, name)
	return nil
}

// dropDerivedLocked makes a batch drop a view or an index.
func (c *Catalog) dropDerivedLocked(name string, key []byte, b *pebbledb.Batch) error {
	if err := b.Delete(key, nil); err != nil {
		return err
	}
	return c.forget(name, b)
}

func mvToTableDescriptor(mv types.MaterializedViewDescriptor) types.TableDescriptor {
	td := types.TableDescriptor{
		Name:      mv.Name,
		KeySchema: types.KeySchema{PK: mv.KeySchema.PK, SK: mv.KeySchema.SK, Ordered: true},
	}
	if len(mv.Aggregations) > 0 {
		td.AttributeDefinitions = make([]types.AttributeDefinition, 0, len(mv.Aggregations))
		for _, agg := range mv.Aggregations {
			td.AttributeDefinitions = append(td.AttributeDefinitions, types.AttributeDefinition{
				Name: agg.TargetAttribute,
				Type: types.AttributeTypeCounter,
			})
		}
	}
	return td
}

// CreateServiceLevel persists a new service level. The name
// "default" is reserved and cannot be created or dropped — it is
// served synthetically from GetServiceLevel.
func (c *Catalog) CreateServiceLevel(sl types.ServiceLevelDescriptor) (types.ServiceLevelDescriptor, error) {
	if sl.Name == "" {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("service level name required")
	}
	if sl.Name == types.DefaultServiceLevelName {
		return types.ServiceLevelDescriptor{}, types.ErrServiceLevelReserved
	}
	if sl.Shares < 0 || sl.MaxInFlight < 0 || sl.MaxRowsPerSec < 0 || sl.MaxBytesPerSec < 0 {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("service level %q: shares + caps must be >= 0", sl.Name)
	}
	if sl.Shares == 0 {
		sl.Shares = 1
	}
	if err := c.lockToChange(); err != nil {
		return types.ServiceLevelDescriptor{}, err
	}
	defer c.mu.Unlock()
	if _, exists := c.serviceLevels[sl.Name]; exists {
		return types.ServiceLevelDescriptor{}, types.ErrServiceLevelExists
	}
	raw, err := json.Marshal(sl)
	if err != nil {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("marshal service-level: %w", err)
	}
	if err := c.db.Set(storage.KeyServiceLevel(sl.Name), raw); err != nil {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("persist service-level: %w", err)
	}
	c.serviceLevels[sl.Name] = sl
	c.notifyServiceLevelChanged(sl.Name)
	return sl, nil
}

// UpdateServiceLevel replaces the persisted descriptor. Name must
// match an existing record; default cannot be altered.
func (c *Catalog) UpdateServiceLevel(sl types.ServiceLevelDescriptor) (types.ServiceLevelDescriptor, error) {
	if sl.Name == "" {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("service level name required")
	}
	if sl.Name == types.DefaultServiceLevelName {
		return types.ServiceLevelDescriptor{}, types.ErrServiceLevelReserved
	}
	if sl.Shares < 0 || sl.MaxInFlight < 0 || sl.MaxRowsPerSec < 0 || sl.MaxBytesPerSec < 0 {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("service level %q: shares + caps must be >= 0", sl.Name)
	}
	if sl.Shares == 0 {
		sl.Shares = 1
	}
	if err := c.lockToChange(); err != nil {
		return types.ServiceLevelDescriptor{}, err
	}
	defer c.mu.Unlock()
	if _, exists := c.serviceLevels[sl.Name]; !exists {
		return types.ServiceLevelDescriptor{}, types.ErrServiceLevelNotFound
	}
	raw, err := json.Marshal(sl)
	if err != nil {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("marshal service-level: %w", err)
	}
	if err := c.db.Set(storage.KeyServiceLevel(sl.Name), raw); err != nil {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("persist service-level: %w", err)
	}
	c.serviceLevels[sl.Name] = sl
	c.notifyServiceLevelChanged(sl.Name)
	return sl, nil
}

// DropServiceLevel removes the persisted descriptor. The "default"
// name is reserved and rejected.
func (c *Catalog) DropServiceLevel(name string) error {
	if name == "" {
		return fmt.Errorf("service level name required")
	}
	if name == types.DefaultServiceLevelName {
		return types.ErrServiceLevelReserved
	}
	if err := c.lockToChange(); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if _, exists := c.serviceLevels[name]; !exists {
		return types.ErrServiceLevelNotFound
	}
	if err := c.db.Delete(storage.KeyServiceLevel(name)); err != nil {
		return fmt.Errorf("delete service-level: %w", err)
	}
	delete(c.serviceLevels, name)
	c.notifyServiceLevelChanged(name)
	return nil
}

// PauseServiceLevel sets the SL's Paused flag and persists the
// descriptor. The default SL cannot be paused.
func (c *Catalog) PauseServiceLevel(name string) (types.ServiceLevelDescriptor, error) {
	return c.setServiceLevelPaused(name, true)
}

// ResumeServiceLevel clears the Paused flag.
func (c *Catalog) ResumeServiceLevel(name string) (types.ServiceLevelDescriptor, error) {
	return c.setServiceLevelPaused(name, false)
}

func (c *Catalog) setServiceLevelPaused(name string, paused bool) (types.ServiceLevelDescriptor, error) {
	if name == "" {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("service level name required")
	}
	if name == types.DefaultServiceLevelName {
		return types.ServiceLevelDescriptor{}, types.ErrServiceLevelReserved
	}
	if err := c.lockToChange(); err != nil {
		return types.ServiceLevelDescriptor{}, err
	}
	sl, ok := c.serviceLevels[name]
	if !ok {
		c.mu.Unlock()
		return types.ServiceLevelDescriptor{}, types.ErrServiceLevelNotFound
	}
	sl.Paused = paused
	raw, err := json.Marshal(sl)
	if err != nil {
		c.mu.Unlock()
		return types.ServiceLevelDescriptor{}, fmt.Errorf("marshal service-level: %w", err)
	}
	if err := c.db.Set(storage.KeyServiceLevel(name), raw); err != nil {
		c.mu.Unlock()
		return types.ServiceLevelDescriptor{}, fmt.Errorf("persist service-level: %w", err)
	}
	c.serviceLevels[name] = sl
	c.mu.Unlock()
	c.notifyServiceLevelChanged(name)
	return sl, nil
}

// GetServiceLevel returns the descriptor for name. The implicit
// "default" service level is served from a synthetic descriptor with
// shares=1 and no caps when no explicit record exists.
func (c *Catalog) GetServiceLevel(name string) (types.ServiceLevelDescriptor, error) {
	if name == "" {
		return types.ServiceLevelDescriptor{}, fmt.Errorf("service level name required")
	}
	c.rlock()
	sl, ok := c.serviceLevels[name]
	c.mu.RUnlock()
	if ok {
		return sl, nil
	}
	if name == types.DefaultServiceLevelName {
		return types.ServiceLevelDescriptor{Name: types.DefaultServiceLevelName, Shares: 1}, nil
	}
	return types.ServiceLevelDescriptor{}, types.ErrServiceLevelNotFound
}

// ListServiceLevels returns every persisted service level plus the
// synthetic "default" entry. Order is unspecified.
func (c *Catalog) ListServiceLevels() []types.ServiceLevelDescriptor {
	c.rlock()
	defer c.mu.RUnlock()
	out := make([]types.ServiceLevelDescriptor, 0, len(c.serviceLevels)+1)
	for _, sl := range c.serviceLevels {
		out = append(out, sl)
	}
	if _, ok := c.serviceLevels[types.DefaultServiceLevelName]; !ok {
		out = append(out, types.ServiceLevelDescriptor{Name: types.DefaultServiceLevelName, Shares: 1})
	}
	return out
}
