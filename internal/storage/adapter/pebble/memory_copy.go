package pebble

import (
	"bytes"
	"maps"
	"sync"
	"sync/atomic"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Reads of a memory table are served from a copy of its rows. The copy is
// either absent, and reads go to Pebble, or it holds exactly the rows that
// Pebble holds. So:
//
//   - only a load creates a copy, by reading the whole table;
//   - every committed batch updates the copies (memoryCommitted), whether it
//     came from a local write, from Raft or from a shard split;
//   - replacing the store under them rebuilds them (ReloadMemoryTables).

// memChange is a committed change to a table that has a copy. A nil row
// deletes the key; an empty key discards the copy.
type memChange struct {
	table, key string
	row        []byte
}

func (c memChange) apply(rows map[string][]byte) {
	if c.row == nil {
		delete(rows, c.key)
	} else {
		rows[c.key] = c.row
	}
}

// memQueue holds the changes that the copies do not have yet. A range read
// can hold memMu for milliseconds, and commits of every table would wait for
// it. So a commit only takes the lock of this queue, and reads apply it.
type memQueue struct {
	// tables has the tables with a copy or a load. It is replaced, under
	// memMu, and never modified, so other tables need no lock to pass by.
	tables  atomic.Pointer[map[string]struct{}]
	mu      sync.Mutex
	changes []memChange
	pending atomic.Bool // changes is not empty
}

func (q *memQueue) copied() map[string]struct{} {
	if tables := q.tables.Load(); tables != nil {
		return *tables
	}
	return nil
}

func (q *memQueue) has(table string) bool {
	_, ok := q.copied()[table]
	return ok
}

// memLoad is a copy being built. Until it ends, reads use the previous copy,
// if there is one, or Pebble.
type memLoad struct {
	done chan struct{} // closed at the end
	err  error
	late []memChange // committed since the load began
}

// memoryCommitted takes the changes of a batch that Pebble has just committed.
func (d *DB) memoryCommitted(repr []byte) {
	q := &d.memQueue
	changes := memoryChanges(repr, q.copied())
	if len(changes) == 0 {
		return
	}
	q.mu.Lock()
	q.changes = append(q.changes, changes...)
	q.pending.Store(true)
	q.mu.Unlock()
	// Without readers there is no reason to leave the work to the next one.
	if d.memMu.TryLock() {
		d.memoryCatchUp()
		d.memMu.Unlock()
	}
}

// memoryChanges returns what a batch changes in tables.
func memoryChanges(repr []byte, tables map[string]struct{}) []memChange {
	if len(tables) == 0 {
		return nil
	}
	var out []memChange
	base, _ := storage.PrefixTables()
	batch, _ := pebbledb.ReadBatch(repr)
	for {
		// Pebble has read the same bytes to commit them, so err is always nil.
		kind, key, value, ok, err := batch.Next()
		if !ok || err != nil {
			return out
		}
		if kind == pebbledb.InternalKeyKindRangeDelete {
			for table := range tables {
				low, high := storage.PrefixPrimaryAll(table)
				if bytes.Compare(key, high) < 0 && bytes.Compare(low, value) < 0 {
					out = append(out, memChange{table: table})
				}
			}
			continue
		}
		rest, ok := bytes.CutPrefix(key, base)
		end := bytes.IndexByte(rest, '/')
		if !ok || end < 0 || !bytes.HasPrefix(rest[end:], []byte(storage.SegPrimary)) {
			continue
		}
		if _, ok := tables[string(rest[:end])]; !ok {
			continue
		}
		c := memChange{table: string(rest[:end])}
		switch kind {
		case pebbledb.InternalKeyKindSet:
			c.key, c.row = string(key), append([]byte{}, value...)
		case pebbledb.InternalKeyKindDelete:
			c.key = string(key)
		}
		out = append(out, c)
	}
}

// memoryCatchUp applies the queued changes. The caller holds memMu.
func (d *DB) memoryCatchUp() {
	q := &d.memQueue
	q.mu.Lock()
	changes := q.changes
	q.changes = nil
	q.pending.Store(false)
	q.mu.Unlock()
	for _, c := range changes {
		if c.key == "" {
			d.memoryForget(c.table)
			continue
		}
		if load := d.memLoads[c.table]; load != nil {
			load.late = append(load.late, c)
		}
		if rows := d.memTables[c.table]; rows != nil {
			c.apply(rows)
		}
	}
}

// memoryForget discards the table's copy or load. The caller holds memMu.
func (d *DB) memoryForget(table string) {
	delete(d.memTables, table)
	delete(d.memLoads, table)
	tables := maps.Clone(d.memQueue.copied())
	delete(tables, table)
	d.memQueue.tables.Store(&tables)
}

// memoryRows read-locks the copies and returns the table's one, with every
// batch committed before the call, or nil. The caller releases memMu.
func (d *DB) memoryRows(table string) map[string][]byte {
	d.memMu.RLock()
	if d.memTables[table] != nil && d.memQueue.pending.Load() {
		d.memMu.RUnlock()
		d.memMu.Lock()
		d.memoryCatchUp()
		d.memMu.Unlock()
		d.memMu.RLock()
	}
	return d.memTables[table]
}

// LoadMemoryTable copies a table into memory, unless it has a copy. Writes
// go on meanwhile; those that the load may have missed are applied at the end.
func (d *DB) LoadMemoryTable(table string) error {
	load, started := d.memoryStartLoad(table)
	if started {
		d.memoryLoad(table, load)
	}
	if load == nil {
		return nil
	}
	<-load.done
	return load.err
}

// memoryKeep loads a table of the memory class that has no copy. Writes call
// it, before they take any lock. If the load fails, reads stay on Pebble.
func (d *DB) memoryKeep(td types.TableDescriptor) {
	if !isMemoryTable(td) || d.memQueue.has(td.Name) {
		return
	}
	if d.repl != nil && !d.repl.IsLeader() {
		return // the write will be refused
	}
	if load, started := d.memoryStartLoad(td.Name); started {
		d.memoryLoad(td.Name, load)
	}
}

// memoryStartLoad returns the table's load, and whether the caller has to run
// it. The load is nil if the table needs none.
func (d *DB) memoryStartLoad(table string) (load *memLoad, started bool) {
	if !TableNameSafe(table) {
		return nil, false // its rows cannot be told apart from another table's
	}
	d.memMu.Lock()
	defer d.memMu.Unlock()
	if d.memTables[table] != nil {
		return nil, false
	}
	if load := d.memLoads[table]; load != nil {
		return load, false
	}
	load = &memLoad{done: make(chan struct{})}
	d.memLoads[table] = load
	tables := map[string]struct{}{table: {}}
	maps.Copy(tables, d.memQueue.copied())
	d.memQueue.tables.Store(&tables)
	return load, true
}

func (d *DB) memoryLoad(table string, load *memLoad) {
	defer close(load.done)
	// Commits are queued for the table by now, and the iterator will see
	// every earlier one.
	rows, err := d.readPrimaryRows(table)
	d.memMu.Lock()
	defer d.memMu.Unlock()
	d.memoryCatchUp()
	if d.memLoads[table] != load {
		return // the table was dropped, or a newer load has replaced this one
	}
	if err != nil {
		load.err = err
		d.memoryForget(table)
		return
	}
	for _, c := range load.late {
		c.apply(rows)
	}
	delete(d.memLoads, table)
	d.memTables[table] = rows
}

func (d *DB) readPrimaryRows(table string) (map[string][]byte, error) {
	it, err := d.iterNoLane(storage.PrefixPrimaryAll(table))
	if err != nil {
		return nil, err
	}
	defer it.Close()
	rows := make(map[string][]byte)
	for ok := it.First(); ok; ok = it.Next() {
		rows[string(it.Key())] = append([]byte{}, it.Value()...)
	}
	return rows, it.Error()
}

// ReloadMemoryTables rebuilds every copy. A Raft snapshot replaces the rows
// in Pebble without a commit.
func (d *DB) ReloadMemoryTables() {
	d.memMu.Lock()
	d.memoryCatchUp() // older than what the loads will read
	for table := range d.memTables {
		d.memLoads[table] = nil
	}
	loads := make(map[string]*memLoad)
	for table := range d.memLoads {
		loads[table] = &memLoad{done: make(chan struct{})}
	}
	maps.Copy(d.memLoads, loads)
	d.memMu.Unlock()
	for table, load := range loads {
		d.memoryLoad(table, load)
	}
}
