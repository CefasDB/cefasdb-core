package catalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"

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

	mu   sync.Mutex
	keys [][]byte
	all  bool // a snapshot replaced the store
}

func prefix(lower, _ []byte) []byte { return lower }

// Follow makes the catalog see the changes that other nodes make. The catalog of a
// server must do so.
func (c *Catalog) Follow() {
	c.stale.follow.Do(func() {
		c.db.OnApply(c.stale.add, prefix(storage.PrefixCatalog()), prefix(storage.PrefixMaterializedViews()),
			prefix(storage.PrefixGlobalIndexes()), prefix(storage.PrefixServiceLevels()))
		c.stale.add(nil) // there may be changes since New
	})
}

// add does not wait for the lock of the catalog, which waits for the log entry of the
// change that it makes itself.
func (s *stale) add(keys [][]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.all = s.all || len(keys) == 0
	for _, key := range keys {
		s.keys = append(s.keys, bytes.Clone(key))
	}
	s.some.Store(true)
}

func (s *stale) take() (keys [][]byte, all bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys, all = s.keys, s.all
	s.keys, s.all = nil, false
	s.some.Store(false)
	return keys, all
}

// remember makes the catalog know a descriptor that it met in the store. It does not
// take the caller's copy, which may be old by now.
func (c *Catalog) remember(key []byte) { c.stale.add([][]byte{key}) }

// lockToChange locks the catalog for a change of a descriptor. A new leader may still
// have to apply changes that the leader before it made: they come first.
func (c *Catalog) lockToChange() error {
	if err := c.db.LeaderRead(); err != nil {
		return err
	}
	c.lock()
	return nil
}

func (c *Catalog) lock() {
	c.mu.Lock()
	c.catchUp()
}

func (c *Catalog) rlock() {
	if c.stale.some.Load() {
		c.lock()
		c.mu.Unlock()
	}
	c.mu.RLock()
}

// catchUp reads what changed. The caller holds the lock.
func (c *Catalog) catchUp() {
	if !c.stale.some.Load() {
		return
	}
	keys, all := c.stale.take()
	if all {
		old := c.serviceLevels
		if err := c.loadEverything(); err != nil {
			c.stale.add(nil)
			return
		}
		for _, levels := range []map[string]types.ServiceLevelDescriptor{old, c.serviceLevels} {
			for name := range levels {
				c.notifyServiceLevelChanged(name)
			}
		}
		return
	}
	for _, key := range keys {
		var err error
		switch {
		case bytes.HasPrefix(key, prefix(storage.PrefixCatalog())):
			err = reread(c.db, c.tables, key, storage.KeyCatalog, decodeTable)
		case bytes.HasPrefix(key, prefix(storage.PrefixMaterializedViews())):
			err = reread(c.db, c.views, key, storage.KeyMaterializedView, decodeView)
		case bytes.HasPrefix(key, prefix(storage.PrefixGlobalIndexes())):
			err = reread(c.db, c.globalIndexes, key, storage.KeyGlobalIndex, decodeGlobalIndex)
		default:
			var name string
			if name, err = rereadNamed(c.db, c.serviceLevels, key, storage.KeyServiceLevel, decodeServiceLevel); name != "" {
				c.notifyServiceLevelChanged(name)
			}
		}
		if err != nil {
			c.stale.add([][]byte{key})
		}
	}
}

func reread[D any](db *pebble.DB, known map[string]D, key []byte, keyOf func(name string) []byte, decode func(raw []byte) (string, D, error)) error {
	_, err := rereadNamed(db, known, key, keyOf, decode)
	return err
}

// rereadNamed makes the known descriptor with a key the same as the stored one, and
// returns its name. A descriptor that cannot be decoded is not known: who asks for it
// gets the error.
func rereadNamed[D any](db *pebble.DB, known map[string]D, key []byte, keyOf func(name string) []byte, decode func(raw []byte) (string, D, error)) (name string, err error) {
	raw, err := db.Get(key)
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return "", err
	}
	if err == nil {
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
