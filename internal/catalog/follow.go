package catalog

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/catalog/domain"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// The descriptors that a catalog keeps in memory must be those of its store, which
// other nodes change too, through the Raft log. So the store tells which descriptors
// change, and the catalog reads them again before it uses any.

// stale has the keys of the descriptors that the catalog must read again.
type stale struct {
	follow sync.Once
	some   atomic.Bool // fast path: is there anything below?

	mu    sync.Mutex
	keys  [][]byte
	clock uint64 // of the last change, which may be 0
	all   bool   // a snapshot replaced the store
}

func prefix(lower, _ []byte) []byte { return lower }

// Follow makes the catalog see the changes that other nodes make. The catalog of a
// server must do so.
func (c *Catalog) Follow() {
	c.stale.follow.Do(func() {
		c.db.OnApply(c.stale.add, prefix(storage.PrefixCatalog()), prefix(storage.PrefixMaterializedViews()),
			prefix(storage.PrefixGlobalIndexes()), prefix(storage.PrefixServiceLevels()), storage.KeyCatalogClock())
		c.mu.Lock()
		defer c.mu.Unlock()
		c.whole.Store(false)
		c.stale.add(nil) // there may be changes since New, or it did not know that the store lacks rows
	})
}

// Whole waits, but not longer than wait, until the catalog has all that is in its store. A
// node can start with a store that lacks rows, because it crashed while a snapshot replaced
// them. Without some descriptors, it must not answer that there is no such table, nor write
// rows without those of a view. Later, the catalog keeps what it has while a snapshot
// replaces the store.
func (c *Catalog) Whole(ctx context.Context, wait time.Duration) error {
	if c.whole.Load() {
		return nil
	}
	if err := c.db.Whole(ctx, wait); err != nil {
		return err
	}
	defer c.mu.Unlock()
	return c.lock()
}

// add does not wait for the lock of the catalog, which waits for the log entry of the
// change that it makes itself.
func (s *stale) add(changes []pebble.KeyChange) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.all = s.all || len(changes) == 0
	for _, change := range changes {
		if bytes.Equal(change.Key, storage.KeyCatalogClock()) {
			s.clock = decodeClock(change.Value)
		} else {
			s.keys = append(s.keys, bytes.Clone(change.Key))
		}
	}
	s.some.Store(true)
}

// again returns to the stale descriptors what take returned.
func (s *stale) again(keys [][]byte, clock uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = append(s.keys, keys...)
	if s.clock == 0 { // otherwise there was a change since then
		s.clock = clock
	}
	s.some.Store(true)
}

func (s *stale) take() (keys [][]byte, clock uint64, all bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys, clock, all = s.keys, s.clock, s.all
	s.keys, s.clock, s.all = nil, 0, false
	s.some.Store(false)
	return keys, clock, all
}

// remember makes the catalog know a descriptor that it met in the store. It does not
// take the caller's copy, which may be old by now.
func (c *Catalog) remember(key []byte) { c.stale.again([][]byte{key}, 0) }

// lockToChange locks the catalog for a change of a descriptor. A new leader may still
// have to apply changes that the leader before it made: they come first. If another node
// leads in between, commit fails.
func (c *Catalog) lockToChange() error {
	term, err := c.db.LeadTerm()
	if err != nil {
		return err
	}
	if err := c.lock(); err != nil {
		c.mu.Unlock()
		return err
	}
	c.term = term
	return nil
}

// lock locks the catalog, also if it fails: then the catalog does not have all changes.
func (c *Catalog) lock() error {
	c.mu.Lock()
	c.derived.Store(nil)
	return c.catchUp()
}

func (c *Catalog) rlock() {
	if c.stale.some.Load() {
		_ = c.lock()
		c.mu.Unlock()
	}
	c.mu.RLock()
}

// catchUp reads what changed. The caller holds the lock.
func (c *Catalog) catchUp() error {
	if !c.stale.some.Load() {
		return nil
	}
	keys, clock, all := c.stale.take()
	if all {
		old := c.serviceLevels
		if err := c.loadEverything(); err != nil {
			c.stale.add(nil)
			return err
		}
		for _, levels := range []map[string]types.ServiceLevelDescriptor{old, c.serviceLevels} {
			for name := range levels {
				c.notifyServiceLevelChanged(name)
			}
		}
		return nil
	}
	now, err := c.storeNow()
	if err != nil {
		c.stale.again(keys, clock)
		return err
	}
	defer now.Close()
	var failed [][]byte
	var failure error
	for _, key := range keys {
		var err error
		switch {
		case bytes.HasPrefix(key, prefix(storage.PrefixCatalog())):
			err = reread(now, c.tables, key, storage.KeyCatalog, decodeTable)
		case bytes.HasPrefix(key, prefix(storage.PrefixMaterializedViews())):
			err = reread(now, c.views, key, storage.KeyMaterializedView, decodeView)
		case bytes.HasPrefix(key, prefix(storage.PrefixGlobalIndexes())):
			err = reread(now, c.globalIndexes, key, storage.KeyGlobalIndex, decodeGlobalIndex)
		default:
			var name string
			if name, err = rereadNamed(now, c.serviceLevels, key, storage.KeyServiceLevel, decodeServiceLevel); name != "" {
				c.notifyServiceLevelChanged(name)
			}
		}
		if err != nil {
			failed, failure = append(failed, key), err
		}
	}
	at, err := readClock(now)
	if err := errors.Join(failure, err); err != nil {
		c.stale.again(failed, clock)
		return err
	}
	if clock > 0 {
		// The store can already have a later change, whose keys come next time. Or it went
		// back, because a start applies the log again, or a snapshot does not have changes
		// that the cluster has lost.
		c.clock = min(clock, at)
	}
	return nil
}

// storeNow returns the store as it is now, which the caller must close. Whoever reads
// several descriptors, or the clock with them, needs them as of one moment, and not one at
// which a snapshot of Raft has replaced a part of them. It does not use the lane for reads,
// where a read can wait for the lock of the catalog.
func (c *Catalog) storeNow() (*pebbledb.Snapshot, error) { return c.db.Snapshot() }

func readClock(from *pebbledb.Snapshot) (clock uint64, err error) {
	raw, closer, err := from.Get(storage.KeyCatalogClock())
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("catalog clock: %w", err)
	}
	defer closer.Close()
	return decodeClock(raw), nil
}

func decodeClock(raw []byte) uint64 {
	if len(raw) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(raw)
}

// next returns the clock of the next change. The caller holds the lock.
func (c *Catalog) next() uint64 { return max(uint64(time.Now().UnixNano()), c.clock+1) }

// commit commits a change of tables, views or global indexes. The caller has called
// lockToChange, and has what the catalog knows follow.
func (c *Catalog) commit(b *pebbledb.Batch, clock uint64) error {
	if err := b.Set(storage.KeyCatalogClock(), binary.BigEndian.AppendUint64(nil, clock), nil); err != nil {
		return err
	}
	if err := c.db.CommitForOthers(b, c.term); err != nil {
		return err
	}
	c.clock = max(c.clock, clock)
	return nil
}

// commitOne is commit for one descriptor.
func (c *Catalog) commitOne(key, descriptor []byte) error {
	b := c.db.Batch()
	defer b.Close()
	if err := b.Set(key, descriptor, nil); err != nil {
		return err
	}
	return c.commit(b, c.next())
}

func reread[D any](from *pebbledb.Snapshot, known map[string]D, key []byte, keyOf func(name string) []byte, decode func(raw []byte) (string, D, error)) error {
	_, err := rereadNamed(from, known, key, keyOf, decode)
	return err
}

// rereadNamed makes the known descriptor with a key the same as the stored one, and
// returns its name. A descriptor that cannot be decoded is not known: who asks for it
// gets the error.
func rereadNamed[D any](from *pebbledb.Snapshot, known map[string]D, key []byte, keyOf func(name string) []byte, decode func(raw []byte) (string, D, error)) (name string, err error) {
	raw, closer, err := from.Get(key)
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return "", err
	}
	if err == nil {
		defer closer.Close()
		if name, d, err := decode(raw); err == nil {
			known[name] = d
			return name, nil
		}
	}
	for name := range known {
		if bytes.Equal(keyOf(name), key) {
			delete(known, name)
			return name, nil
		}
	}
	return "", nil
}

func decodeTable(raw []byte) (string, types.TableDescriptor, error) {
	var td types.TableDescriptor
	if err := json.Unmarshal(raw, &td); err != nil {
		return "", td, err
	}
	_ = domain.NormalizeDescriptor(&td)
	return td.Name, td, nil
}

func decodeView(raw []byte) (string, types.MaterializedViewDescriptor, error) {
	var mv types.MaterializedViewDescriptor
	if err := json.Unmarshal(raw, &mv); err != nil {
		return "", mv, err
	}
	_ = domain.NormalizeMVDescriptor(&mv)
	return mv.Name, mv, nil
}

func decodeGlobalIndex(raw []byte) (string, types.GlobalIndexDescriptor, error) {
	var gi types.GlobalIndexDescriptor
	err := json.Unmarshal(raw, &gi)
	return gi.Name, gi, err
}

func decodeServiceLevel(raw []byte) (string, types.ServiceLevelDescriptor, error) {
	var sl types.ServiceLevelDescriptor
	err := json.Unmarshal(raw, &sl)
	return sl.Name, sl, err
}
