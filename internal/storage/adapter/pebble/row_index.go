package pebble

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/core/index"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// An index that is only in memory, such as one of vectors, has the rows of one
// snapshot of the store. To go on it takes another snapshot, and replaces each row
// that was written in between: the row that it has is in the first snapshot, and the
// new one in the second. So a commit only notes which keys it writes, whatever it
// comes from: an API, the TTL sweeper, a split, or the log of a leader elsewhere.
//
// A query first makes up for the commits before it. A goroutine does so too now and
// then, so that a query finds little to do.

// A RowIndex is an index of the rows that a table has in one store. Its methods run one
// at a time, but at the same time as queries.
type RowIndex interface {
	// Reset gives the index these rows, and takes away all others.
	Reset(rows iter.Seq[types.Item]) error
	// Change replaces a row. A new one has nothing before, and a deleted one nothing after.
	Change(before, after types.Item)
	// Wanted reports whether anybody may still query the index.
	Wanted() bool
	// Close ends the index. A query may still be there, but its result does not count.
	Close()
}

const (
	indexDelay     = 100 * time.Millisecond // from a write to the index, without a query
	indexCheck     = 10 * time.Second       // how long the index holds a snapshot, and stays once nobody wants it
	maxIndexBehind = 4096                   // rows that wait for the index before it slows down the writers
)

// rowIndexes are the indexes of a store.
type rowIndexes struct {
	list  atomic.Pointer[[]*followedTable] // replaced under mu, and nil without any
	blind atomic.Int64                     // commits in progress that began without any
	check time.Duration                    // indexCheck, if it is not 0

	mu      sync.Mutex
	commits []*indexedCommit // the others in progress
}

// followedTable is a RowIndex with the snapshot whose rows it has.
type followedTable struct {
	db           *DB
	desc         index.Descriptor
	index        RowIndex
	lower, upper []byte // the keys of the rows

	turn chan struct{} // full while somebody uses at, or changes the index
	at   *pebbledb.Snapshot
	over bool
	// resets is odd during a Reset: a query at that time can miss rows.
	resets atomic.Uint64

	stop chan struct{} // closed once the index is not in the list
	news chan struct{} // full if there is something to do
	much chan struct{} // full if it is a lot

	// The keys that were written after the snapshot, under db.indexes.mu.
	keys map[string]struct{}
	all  bool // it can be any key

	behind atomic.Int64 // the number of keys
	done   atomic.Int64 // the number of rows that the index has got
	due    int64        // what done has to be before all waiting writers go on, under db.indexes.mu
}

// indexedCommit is what a batch writes in the tables of the indexes.
type indexedCommit struct {
	list *[]*followedTable // when the commit began
	keys map[*followedTable][]string
	all  []*followedTable
}

func (c *indexedCommit) add(list []*followedTable, repr []byte) {
	batch, _ := pebbledb.ReadBatch(repr)
	for {
		// Pebble reads the same bytes to commit them, so err is always nil.
		kind, key, value, ok, err := batch.Next()
		if !ok || err != nil {
			return
		}
		for _, t := range list {
			switch {
			case kind == pebbledb.InternalKeyKindRangeDelete:
				if bytes.Compare(key, t.upper) < 0 && bytes.Compare(t.lower, value) < 0 {
					c.all = append(c.all, t)
				}
			case bytes.HasPrefix(key, t.lower):
				if c.keys == nil {
					c.keys = make(map[*followedTable][]string)
				}
				c.keys[t] = append(c.keys[t], string(key))
			}
		}
	}
}

// begin runs before the commit of a batch, and end after it. Meanwhile a snapshot
// can have the batch, or not, so its rows count as written before and after that.
func (x *rowIndexes) begin(repr []byte) *indexedCommit {
	list := x.list.Load()
	if list == nil {
		x.blind.Add(1)
		if list = x.list.Load(); list == nil {
			return nil
		}
		defer x.blind.Add(-1) // the first index has just come
	}
	c := &indexedCommit{list: list}
	c.add(*list, repr)
	x.mu.Lock()
	defer x.mu.Unlock()
	x.commits = append(x.commits, c)
	return c
}

func (x *rowIndexes) end(c *indexedCommit, repr []byte) {
	if c == nil {
		defer x.blind.Add(-1)
	}
	list := x.list.Load()
	if c == nil && list == nil {
		return
	}
	wrote := c
	if c == nil || c.list != list {
		// An index that came meanwhile can have a snapshot without the batch.
		wrote = &indexedCommit{}
		if list != nil {
			wrote.add(*list, repr)
		}
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	for t, keys := range wrote.keys {
		t.note(keys)
	}
	for _, t := range wrote.all {
		t.lost()
	}
	x.commits = slices.DeleteFunc(x.commits, func(other *indexedCommit) bool { return other == c })
}

// note adds keys that were written. The caller holds indexes.mu.
func (t *followedTable) note(keys []string) {
	if t.all {
		return
	}
	if t.keys == nil {
		t.keys = make(map[string]struct{})
	}
	for _, key := range keys {
		t.keys[key] = struct{}{}
	}
	t.behind.Store(int64(len(t.keys)))
	signal(t.news)
	if len(t.keys) > maxIndexBehind {
		signal(t.much)
	}
}

// lost makes the index read the whole table again. The caller holds indexes.mu.
func (t *followedTable) lost() {
	t.keys, t.all = nil, true
	t.behind.Store(0)
	signal(t.news)
}

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// lost makes some indexes read their whole tables again.
func (x *rowIndexes) lost(which func(*followedTable) bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if list := x.list.Load(); list != nil {
		for _, t := range *list {
			if which(t) {
				t.lost()
			}
		}
	}
}

// take returns the keys written since the last snapshot, and a new one. It returns no
// snapshot if the last one does.
func (t *followedTable) take(renew bool) (snap *pebbledb.Snapshot, keys map[string]struct{}, all bool) {
	x := &t.db.indexes
	x.mu.Lock()
	defer x.mu.Unlock()
	keys, all = t.keys, t.all || x.blind.Load() > 0
	for _, c := range x.commits {
		all = all || slices.Contains(c.all, t) || !slices.Contains(*c.list, t)
		for _, key := range c.keys[t] {
			if keys == nil {
				keys = make(map[string]struct{})
			}
			keys[key] = struct{}{}
		}
	}
	if len(keys) == 0 && !all && !renew {
		return nil, nil, false
	}
	t.keys, t.all = nil, false
	t.behind.Store(0)
	return t.db.db.NewSnapshot(), keys, all
}

var errIndexOver = errors.New("cefas/storage: the index was dropped")

// catchUp gives the index every row that was committed before the call. It returns the
// number of resets. The work goes on after ctx: the next query needs it as well.
func (t *followedTable) catchUp(ctx context.Context, renew bool) (resets uint64, err error) {
	select {
	case t.turn <- struct{}{}:
		defer func() { <-t.turn }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if t.over {
		return 0, errIndexOver
	}
	d := t.db
	d.reads.RLock()
	defer d.reads.RUnlock()
	if err := d.closing(); err != nil {
		return 0, err
	}
	next, keys, all := t.take(renew)
	if next == nil {
		return t.resets.Load(), nil
	}
	if all {
		t.resets.Add(1)
		err = t.reset(next)
		t.resets.Add(1)
	} else {
		err = t.change(next, keys)
	}
	if t.at != nil {
		_ = t.at.Close()
	}
	t.at = next
	if err != nil {
		_ = next.Close()
		t.at = nil
		d.indexes.mu.Lock()
		t.lost()
		d.indexes.mu.Unlock()
	}
	return t.resets.Load(), err
}

func (t *followedTable) reset(next *pebbledb.Snapshot) error {
	it, err := next.NewIter(&pebbledb.IterOptions{LowerBound: t.lower, UpperBound: t.upper})
	if err != nil {
		return fmt.Errorf("index %s of table %s: %w", t.desc.Name, t.desc.Table, err)
	}
	defer it.Close()
	var failed error
	err = t.index.Reset(func(yield func(types.Item) bool) {
		for ok := it.First(); ok; ok = it.Next() {
			if failed = t.db.closing(); failed != nil {
				return
			}
			var item types.Item
			if item, failed = storage.DecodeItem(it.Value()); failed != nil {
				failed = fmt.Errorf("decode at key %q: %w", it.Key(), failed)
				return
			}
			if !yield(item) {
				return
			}
			t.done.Add(1)
		}
		failed = it.Error()
	})
	return errors.Join(failed, err)
}

func (t *followedTable) change(next *pebbledb.Snapshot, keys map[string]struct{}) error {
	sorted := make([]string, 0, len(keys))
	for key := range keys {
		sorted = append(sorted, key)
	}
	slices.Sort(sorted)
	for _, key := range sorted {
		if err := t.db.closing(); err != nil {
			return err
		}
		t.done.Add(1)
		before, err := rowOf(t.at, key)
		if err != nil {
			return err
		}
		after, err := rowOf(next, key)
		if err != nil {
			return err
		}
		if bytes.Equal(before, after) {
			continue
		}
		var items [2]types.Item
		for i, row := range [][]byte{before, after} {
			if row == nil {
				continue
			}
			if items[i], err = storage.DecodeItem(row); err != nil {
				return fmt.Errorf("decode at key %q: %w", key, err)
			}
		}
		t.index.Change(items[0], items[1])
	}
	return nil
}

func rowOf(snap *pebbledb.Snapshot, key string) ([]byte, error) {
	v, closer, err := snap.Get([]byte(key))
	if errors.Is(err, pebbledb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read of a changed row: %w", err)
	}
	defer closer.Close()
	return bytes.Clone(v), nil
}

// follow keeps the index up to date until it is dropped or the store closes.
func (t *followedTable) follow(ctx context.Context) {
	defer t.release()
	check := time.NewTicker(cmp.Or(t.db.indexes.check, indexCheck))
	defer check.Stop()
	for renew := false; ; {
		news := t.news
		if _, err := t.catchUp(ctx, renew); err != nil {
			news = nil // a query tries again at once, but this does not
		}
		renew = false
		select {
		case <-ctx.Done():
			return
		case <-t.stop:
			return
		case <-news:
			select {
			case <-ctx.Done():
				return
			case <-t.much:
			case <-time.After(indexDelay):
			}
		case <-check.C:
			if !t.index.Wanted() {
				t.db.indexes.drop(func(other *followedTable) bool { return other == t })
				return
			}
			renew = true
		}
	}
}

// release ends the index: a query that finds nothing in it learns that from resets.
func (t *followedTable) release() {
	t.turn <- struct{}{}
	defer func() { <-t.turn }()
	t.over = true
	t.resets.Add(1)
	if t.at != nil {
		_ = t.at.Close()
		t.at = nil
	}
	t.index.Close()
}

// drop takes some indexes out of the list.
func (x *rowIndexes) drop(which func(*followedTable) bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	list := x.list.Load()
	if list == nil {
		return
	}
	var left []*followedTable
	for _, t := range *list {
		if which(t) {
			close(t.stop)
		} else {
			left = append(left, t)
		}
	}
	x.list.Store(&left)
	if len(left) == 0 {
		x.list.Store(nil)
	}
}

// get returns the index that a descriptor describes. open makes a new one, for the
// first query and after a change of the descriptor.
func (x *rowIndexes) get(d *DB, desc index.Descriptor, open func() (RowIndex, error)) (*followedTable, error) {
	if err := d.closing(); err != nil {
		return nil, err
	}
	same := func(t *followedTable) bool { return t.desc.Table == desc.Table && t.desc.Name == desc.Name }
	find := func() *followedTable {
		if list := x.list.Load(); list != nil {
			if i := slices.IndexFunc(*list, same); i >= 0 && reflect.DeepEqual((*list)[i].desc, desc) {
				return (*list)[i]
			}
		}
		return nil
	}
	if t := find(); t != nil {
		return t, nil
	}
	made, err := open()
	if err != nil {
		return nil, err
	}
	t := &followedTable{
		db: d, desc: desc, index: made, all: true,
		turn: make(chan struct{}, 1), stop: make(chan struct{}),
		news: make(chan struct{}, 1), much: make(chan struct{}, 1),
	}
	t.lower, t.upper = storage.PrefixPrimaryAll(desc.Table)
	x.drop(func(other *followedTable) bool { return same(other) && !reflect.DeepEqual(other.desc, desc) })
	x.mu.Lock()
	defer x.mu.Unlock()
	if other := find(); other != nil {
		return other, nil
	}
	var list []*followedTable
	if old := x.list.Load(); old != nil {
		list = slices.Clone(*old)
	}
	list = append(list, t)
	x.list.Store(&list)
	d.Go(t.follow)
	return t, nil
}

// closing returns an error once the background work of the store has to end.
func (d *DB) closing() error {
	if d.background.ctx.Err() != nil {
		return pebbledb.ErrClosed
	}
	return nil
}

// FollowIndex makes the store have an index, if it does not yet, and fills it in the
// background.
func (d *DB) FollowIndex(desc index.Descriptor, open func() (RowIndex, error)) error {
	_, err := d.indexes.get(d, desc, open)
	return err
}

// DropIndexes ends some indexes.
func (d *DB) DropIndexes(which func(index.Descriptor) bool) {
	d.indexes.drop(func(t *followedTable) bool { return which(t.desc) })
}

// ResetIndex makes an index read the whole table again before the next query.
func (d *DB) ResetIndex(table, name string) {
	d.indexes.lost(func(t *followedTable) bool { return t.desc.Table == table && t.desc.Name == name })
}

// QueryIndex runs query on an index of a table with these keys, once the index has every
// row committed before the call. readable tells query which of the rows are in the reader's
// partitions, and not expired. If rows go away meanwhile, query runs again.
func (r PartReader) QueryIndex(ctx context.Context, ks types.KeySchema, desc index.Descriptor, open func() (RowIndex, error), query func(x RowIndex, readable func(types.Item) bool) error) error {
	d := r.db
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		before := d.own()
		t, err := d.indexes.get(d, desc, open)
		if err != nil {
			return err
		}
		resets, err := t.catchUp(ctx, false)
		if errors.Is(err, errIndexOver) {
			continue
		}
		if err != nil {
			return err
		}
		part, err := d.checkPart(before, r.part)
		if err != nil {
			return err
		}
		td, err := d.visibilityDescriptor(desc.Table)
		if err != nil {
			return err
		}
		now := time.Now()
		if err := query(t.index, func(item types.Item) bool {
			if part != nil {
				if pk, err := storage.AttrCanonicalBytes(item[ks.PK]); err != nil || !part.Has(storage.TokenForPK(pk)) {
					return false
				}
			}
			return !itemExpired(td, item, now)
		}); err != nil {
			return err
		}
		// The index may have lost what the store has deleted since.
		if _, err := d.checkPart(before, r.part); err != nil {
			return err
		}
		if t.resets.Load() == resets && (r.part != nil || d.own() == before) {
			return nil
		}
	}
}

// waitForIndexes makes the writer of a batch wait if the index of its table is far behind,
// until that has done two rows for each one of the batch. So it catches up however fast the
// writers are, and none of them has to wait for all that there is to do.
func (d *DB) waitForIndexes(repr []byte) {
	list := d.indexes.list.Load()
	if list == nil {
		return
	}
	for _, t := range *list {
		if t.behind.Load() <= maxIndexBehind {
			continue
		}
		var c indexedCommit
		if c.add([]*followedTable{t}, repr); len(c.keys) > 0 {
			t.waitFor(2 * int64(len(c.keys[t])))
		}
	}
}

func (t *followedTable) waitFor(rows int64) {
	t.db.indexes.mu.Lock()
	t.due = max(t.due, t.done.Load()) + rows
	due := t.due
	t.db.indexes.mu.Unlock()
	for t.done.Load() < due && t.behind.Load() > maxIndexBehind && t.db.closing() == nil {
		select {
		case <-t.stop:
			return
		case <-time.After(time.Millisecond):
		}
	}
}
