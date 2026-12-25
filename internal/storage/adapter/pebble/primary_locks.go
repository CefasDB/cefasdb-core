package pebble

import (
	"hash/maphash"
	"maps"
	"slices"
	"sync"
)

// Registry locks protect membership and reference counts only. Never wait
// for a row while holding a registry lock. Multiple rows are locked in
// ascending hash order, regardless of the order of operations in the batch.
type primaryLocks [256]struct {
	mu   sync.Mutex
	rows map[uint64]*activeRow
}

type activeRow struct {
	mu   sync.Mutex
	refs int // holders and waiters, protected by the registry partition
}

func (locks *primaryLocks) acquire(id uint64) *activeRow {
	part := &locks[id%uint64(len(locks))]
	part.mu.Lock()
	row := part.rows[id]
	if row == nil {
		if part.rows == nil {
			part.rows = make(map[uint64]*activeRow)
		}
		row = new(activeRow)
		part.rows[id] = row
	}
	row.refs++
	part.mu.Unlock()
	row.mu.Lock()
	return row
}

func (locks *primaryLocks) release(id uint64, row *activeRow) {
	row.mu.Unlock()
	part := &locks[id%uint64(len(locks))]
	part.mu.Lock()
	row.refs--
	if row.refs == 0 {
		delete(part.rows, id)
	}
	part.mu.Unlock()
}

// Return a value so the default single-row path needs no heap closure.
type primaryGuard struct {
	locks *primaryLocks
	id    uint64
	row   *activeRow
}

func (d *DB) lockPrimaryKey(key []byte) primaryGuard {
	if d.keyLocks == nil {
		id := atomicLockIndex(key)
		atomicMu[id].Lock()
		return primaryGuard{id: id}
	}
	id := maphash.Bytes(atomicSeed, key)
	return primaryGuard{locks: d.keyLocks, id: id, row: d.keyLocks.acquire(id)}
}

func (g primaryGuard) unlock() {
	if g.locks == nil {
		atomicMu[g.id].Unlock()
		return
	}
	g.locks.release(g.id, g.row)
}

func (d *DB) lockPrimaryKeys(keys [][]byte) func() {
	if d.keyLocks == nil {
		return lockPrimaryKeys(keys)
	}
	return d.keyLocks.lockAll(keys)
}

// lockAll locks rows by their keys. It returns the function that unlocks them.
func (locks *primaryLocks) lockAll(keys [][]byte) func() {
	ids := make([]uint64, len(keys))
	for i, key := range keys {
		ids[i] = maphash.Bytes(atomicSeed, key)
	}
	slices.Sort(ids)
	// A repeated key or hash collision must take the same mutex only once.
	ids = slices.Compact(ids)
	rows := make([]*activeRow, len(ids))
	for i, id := range ids {
		rows[i] = locks.acquire(id)
	}
	return func() {
		for i := len(ids) - 1; i >= 0; i-- {
			locks.release(ids[i], rows[i])
		}
	}
}

// waitForWrites returns when every write that had a row locked at the call is over.
func (d *DB) waitForWrites() {
	if d.keyLocks == nil {
		for i := range atomicMu {
			atomicMu[i].Lock()
			atomicMu[i].Unlock() //nolint:staticcheck // it is the wait that counts
		}
		return
	}
	for i := range d.keyLocks {
		part := &d.keyLocks[i]
		part.mu.Lock()
		ids := slices.Collect(maps.Keys(part.rows))
		part.mu.Unlock()
		for _, id := range ids {
			d.keyLocks.release(id, d.keyLocks.acquire(id))
		}
	}
}
