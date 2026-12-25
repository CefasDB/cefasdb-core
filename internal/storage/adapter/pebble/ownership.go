package pebble

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"sync"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
)

// A split or a range move gives some partitions of a shard to another one. The
// placement that says so is on shard 0, and a node can be behind on that shard
// while it serves this one. So a store says itself which partitions it has, in a
// record that it gets through the log of its own shard:
//
//   - a store without a record never took part in a move, and leaves the
//     question to the router;
//   - the shard that gets the rows has its record once it has all of them;
//   - the shard that gives them away deletes them only after its record.
//
// So a read checks the record after it has read: if the store still owned the
// partition, nothing had been deleted. A write checks it before it enters the
// log, and again when the log is applied, because a new leader can accept a write
// before it has applied the record.
//
// A record never gives a partition back: the shard that gets some is a new one.

// Ownership is the record of the partitions that a shard's store has.
type Ownership struct {
	Shard uint32 `json:"shard"`
	// Placement is the one that gave the store its partitions. It is complete,
	// so whoever meets the record can use it, even if shard 0 is behind.
	Placement placement.PlacementCatalog `json:"placement"`

	ranges []placement.TokenRange
}

// NewOwnership returns the record of the partitions that a placement gives to a
// shard: none, if the shard does not serve requests under it.
func NewOwnership(shard uint32, cat placement.PlacementCatalog) (*Ownership, error) {
	_, sh, err := placement.FindShard(cat, shard)
	if err != nil {
		return nil, err
	}
	o := &Ownership{Shard: shard, Placement: cat}
	if sh.State.Routable() {
		o.ranges = sh.Ranges
	}
	return o, nil
}

func encodeOwnership(o *Ownership) ([]byte, error) {
	raw, err := json.Marshal(o)
	if err != nil {
		return nil, fmt.Errorf("encode ownership: %w", err)
	}
	return raw, nil
}

func decodeOwnership(raw []byte) (*Ownership, error) {
	var o Ownership
	if err := json.Unmarshal(raw, &o); err != nil {
		return nil, fmt.Errorf("decode ownership: %w", err)
	}
	return NewOwnership(o.Shard, o.Placement)
}

// Epoch is the epoch of the record's placement, 0 without a record.
func (o *Ownership) Epoch() uint64 {
	if o == nil {
		return 0
	}
	return o.Placement.Epoch
}

// Owns reports whether the store has the rows of a partition.
func (o *Ownership) Owns(token uint64) bool {
	return o == nil || contains(o.ranges, token)
}

// Covers reports whether the store has all the partitions in ranges.
func (o *Ownership) Covers(ranges []placement.TokenRange) bool {
	if o == nil || slices.Equal(o.ranges, ranges) {
		return true
	}
	return !slices.ContainsFunc(ranges, func(r placement.TokenRange) bool {
		_, err := placement.SubtractTokenRanges(o.ranges, r)
		return err != nil
	})
}

// Overlaps reports whether the store has some of the partitions in a range.
func (o *Ownership) Overlaps(rng placement.TokenRange) bool {
	return o == nil || len(placement.IntersectTokenRanges(o.ranges, []placement.TokenRange{rng})) > 0
}

func contains(ranges []placement.TokenRange, token uint64) bool {
	return slices.ContainsFunc(ranges, func(r placement.TokenRange) bool { return r.Contains(token) })
}

var (
	// ErrNotOwner means that the partition is on another shard. The operation
	// had no effect here, so the caller can run it there.
	ErrNotOwner = errors.New("cefas/storage: the partition is on another shard")
	// ErrRangeBusy means that the partition is about to move to another shard.
	// The write had no effect, and can run once the move ends or gets further.
	ErrRangeBusy = errors.New("cefas/storage: the partition is moving to another shard")
	// ErrLoading means that a Raft snapshot is replacing the rows of this
	// replica, or did so during the read, or that some of them are not back yet,
	// or that those of a new view have not come.
	ErrLoading = errors.New("cefas/storage: the replica is loading its rows")
)

// NotOwnerError is ErrNotOwner with the record that says so.
type NotOwnerError struct{ Ownership *Ownership }

func (e *NotOwnerError) Error() string {
	return fmt.Sprintf("%v (shard %d, placement epoch %d)", ErrNotOwner, e.Ownership.Shard, e.Ownership.Epoch())
}

func (e *NotOwnerError) Is(target error) bool { return target == ErrNotOwner }

// RangeBusyError is ErrRangeBusy; Done is closed when the write can run.
type RangeBusyError struct{ Done <-chan struct{} }

func (e *RangeBusyError) Error() string        { return ErrRangeBusy.Error() }
func (e *RangeBusyError) Is(target error) bool { return target == ErrRangeBusy }

// owned is what a store knows of its rows at one moment.
type owned struct {
	record  *Ownership
	loading bool          // see StoreReplacing
	loads   uint64        // how many times that began
	whole   chan struct{} // closed once the last time is over
}

// loadedSince says whether a read that began with before can have missed rows. The load can
// also have begun before the read, and be over by now.
func (o owned) loadedSince(before owned) bool { return before.loading || o.loads != before.loads }

func (d *DB) own() owned {
	if o := d.owned.Load(); o != nil {
		return *o
	}
	return owned{}
}

func (d *DB) setRecord(record *Ownership) {
	o := d.own()
	o.record = record
	d.owned.Store(&o)
}

func (d *DB) loadRecord() error {
	raw, err := d.getNoLane(storage.OwnershipKey)
	if errors.Is(err, ErrNotFound) {
		d.setRecord(nil)
		return nil
	}
	if err != nil {
		return err
	}
	record, err := decodeOwnership(raw)
	if err != nil {
		return err
	}
	d.setRecord(record)
	return nil
}

// StoreReplacing refuses reads until StoreReplaced. A Raft snapshot is about to
// replace the store, a part at a time. Log entries can follow before the store is what it
// should be. Or a crash came before it was that.
func (d *DB) StoreReplacing() {
	o := d.own()
	if !o.loading {
		o.whole = make(chan struct{})
	}
	o.loading = true
	o.loads++
	d.owned.Store(&o)
}

// StoreReplaced makes what the DB keeps in memory match a store that a Raft
// snapshot has replaced.
func (d *DB) StoreReplaced() error {
	d.ReloadMemoryTables()
	d.indexes.lost(func(*followedTable) bool { return true })
	if err := d.ReseedChangeIndex(); err != nil {
		return err
	}
	if err := d.loadRecord(); err != nil {
		return err
	}
	o := d.own()
	done := o.loading
	o.loading = false
	d.owned.Store(&o)
	for _, w := range d.watches() {
		w.changed(nil)
	}
	if done {
		close(o.whole)
	}
	return nil
}

// Whole waits, but not longer than wait, until the store has all its rows and who watches it
// knows that: see StoreReplacing and OnApply. It fails with ErrLoading.
func (d *DB) Whole(ctx context.Context, wait time.Duration) error {
	whole := d.own().whole
	if whole == nil {
		return nil
	}
	select {
	case <-whole:
		return nil
	default:
	}
	timeout := time.NewTimer(wait)
	defer timeout.Stop()
	select {
	case <-whole:
		return nil
	case <-timeout.C:
	case <-ctx.Done():
	}
	return ErrLoading
}

// Snapshot returns the store as it is now, which the caller must close. It fails with
// ErrLoading if the store does not have all its rows.
func (d *DB) Snapshot() (*pebbledb.Snapshot, error) {
	before := d.own()
	now := d.db.NewSnapshot()
	if d.own().loadedSince(before) {
		_ = now.Close()
		return nil, ErrLoading
	}
	return now, nil
}

// Ownership returns the store's record, or nil.
func (d *DB) Ownership() *Ownership { return d.own().record }

// SetOwnership replaces the store's record. With a replicator, the record takes
// effect only if its log entry has this term: the caller led the shard in that
// term, so it knows every write that comes before the record.
func (d *DB) SetOwnership(o *Ownership, term uint64) error {
	raw, err := encodeOwnership(o)
	if err != nil {
		return err
	}
	if d.repl != nil {
		return d.SetInTerm(storage.OwnershipKey, raw, term)
	}
	d.gate.Lock()
	defer d.gate.Unlock()
	if err := d.SetInTerm(storage.OwnershipKey, raw, term); err != nil {
		return err
	}
	d.setRecord(o)
	return nil
}

// SetInTerm sets a key, if this node has led the shard without interruption since
// the term. So the value can depend on what the caller read in that term, after a
// barrier. Without a replicator, the term does not matter. Once it returns, a crash takes
// neither the value nor what the shard wrote before, so other shards can rely on it.
func (d *DB) SetInTerm(key, value []byte, term uint64) error {
	b := d.Batch()
	defer b.Close()
	if err := b.Set(key, value, nil); err != nil {
		return err
	}
	return d.commitForOthers(b, term)
}

// Persist makes what the shard wrote so far survive a crash, before another shard says that
// it is there.
func (d *DB) Persist(term uint64) error { return d.SetInTerm(storage.BasedOnKey, nil, term) }

// CommitForOthers is CommitInTerm for what other shards rely on, as on the catalog: see
// SetInTerm.
func (d *DB) CommitForOthers(b *pebbledb.Batch, term uint64) error {
	return d.admit(b, true, func() error { return d.commitForOthers(b, term) })
}

func (d *DB) commitForOthers(b *pebbledb.Batch, term uint64) error {
	if d.repl == nil {
		return d.commitLocal(b, pebbledb.Sync)
	}
	repl, ok := d.repl.(interface {
		ReplicateInTerm(repr []byte, term uint64) error
	})
	if !ok {
		return errors.New("cefas/storage: the replicator does not know its term")
	}
	return repl.ReplicateInTerm(b.Repr(), term)
}

// checkOwner says whether the store had the partition of a primary key during a
// read. The caller took before at the start of the read, and has finished it.
func (d *DB) checkOwner(before owned, primaryKey []byte) error {
	now := d.own()
	if now.loadedSince(before) {
		return ErrLoading
	}
	if now.record == nil {
		return nil
	}
	if token, ok := storage.PrimaryTokenFromKey(primaryKey); ok && !now.record.Owns(token) {
		return &NotOwnerError{now.record}
	}
	return nil
}

// A Part is what a read of many partitions takes from one store.
type Part struct {
	Ranges []placement.TokenRange
	// Owns replaces Ranges under a placement that gives tokens one by one.
	Owns func(token uint64) bool
}

// Has reports whether a partition is in the part.
func (p Part) Has(token uint64) bool {
	if p.Owns != nil {
		return p.Owns(token)
	}
	return contains(p.Ranges, token)
}

// has is Has. A nil part has everything.
func (p *Part) has(token uint64) bool { return p == nil || p.Has(token) }

// checkPart is checkOwner for a part. It returns the part that the read may use: a nil
// one becomes all that the store owns, and stays nil if that is every row it has.
func (d *DB) checkPart(before owned, part *Part) (*Part, error) {
	now := d.own()
	switch {
	case now.loadedSince(before):
		return nil, ErrLoading
	case part == nil && now.record == nil:
		return nil, nil
	case part == nil:
		return &Part{Ranges: now.record.ranges}, nil
	case !now.record.Covers(part.Ranges):
		return nil, &NotOwnerError{now.record}
	}
	return part, nil
}

// writeGate lets a move wait for the writes in progress, learn of the next ones,
// and keep them out.
type writeGate struct {
	sync.RWMutex // a write holds it shared, from its ownership check to its result
	holds        []*rangeHold
	watches      []*RangeWatch
}

type rangeHold struct {
	rng  placement.TokenRange
	done chan struct{}
}

func (g *writeGate) hold(token uint64) *rangeHold {
	for _, h := range g.holds {
		if h.rng.Contains(token) {
			return h
		}
	}
	return nil
}

// HoldRange refuses the writes to a token range, with a RangeBusyError, until
// release runs. When it returns, no earlier write is in progress. Only this
// process knows of the hold: another node that becomes the leader does not.
func (d *DB) HoldRange(rng placement.TokenRange) (release func()) {
	h := &rangeHold{rng: rng, done: make(chan struct{})}
	d.gate.Lock()
	d.gate.holds = append(d.gate.holds, h)
	d.gate.Unlock()
	return sync.OnceFunc(func() {
		d.gate.Lock()
		d.gate.holds = slices.DeleteFunc(d.gate.holds, func(other *rangeHold) bool { return other == h })
		d.gate.Unlock()
		close(h.done)
	})
}

// A RangeWatch lists what changes in a token range. Like a hold, it knows only of
// the writes that go through this process.
type RangeWatch struct {
	db  *DB
	rng placement.TokenRange

	mu     sync.Mutex
	keys   map[string]struct{}
	tables map[string]struct{}
	limit  int           // see Limit
	room   chan struct{} // closed when the limit allows more keys, nil if nobody waits
}

// WatchRange starts a watch. When it returns, no earlier write is in progress.
func (d *DB) WatchRange(rng placement.TokenRange) *RangeWatch {
	w := &RangeWatch{db: d, rng: rng, keys: make(map[string]struct{}), tables: make(map[string]struct{})}
	d.gate.Lock()
	defer d.gate.Unlock()
	d.gate.watches = append(d.gate.watches, w)
	return w
}

// Take returns what may have changed since the last call: the primary keys of the
// rows, sorted, and the tables that lost all their rows at once. None of those
// writes is in progress.
func (w *RangeWatch) Take() (keys []string, emptied []string) {
	w.db.gate.Lock()
	w.mu.Lock()
	rows, tables := w.keys, w.tables
	w.keys, w.tables = make(map[string]struct{}), make(map[string]struct{})
	w.wake()
	w.mu.Unlock()
	w.db.gate.Unlock()
	return slices.Sorted(maps.Keys(rows)), slices.Sorted(maps.Keys(tables))
}

// Limit refuses the writes to more than n rows, with a RangeBusyError, until the
// next Take. 0 is no limit.
func (w *RangeWatch) Limit(n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.limit = n
	w.wake()
}

// Copied raises the limit by one for every two rows that the caller has copied. So
// the writes change at most half as many rows as it copies in the same time.
func (w *RangeWatch) Copied(rows int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.limit > 0 {
		w.limit += rows / 2
		w.wake()
	}
}

// Stop ends the watch.
func (w *RangeWatch) Stop() {
	w.Limit(0)
	w.db.gate.Lock()
	defer w.db.gate.Unlock()
	w.db.gate.watches = slices.DeleteFunc(w.db.gate.watches, func(other *RangeWatch) bool { return other == w })
}

func (w *RangeWatch) full() bool { return w.limit > 0 && len(w.keys) >= w.limit }

func (w *RangeWatch) wake() {
	if w.room != nil && !w.full() {
		close(w.room)
		w.room = nil
	}
}

// add lists what a batch changes. It refuses the batch if there is no room, but
// takes one with more rows than there is room for: it would never fit otherwise.
func (w *RangeWatch) add(repr []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	full := w.full()
	for kind, key := range batchKeys(repr) {
		if kind == pebbledb.InternalKeyKindRangeDelete {
			if table, ok := storage.TableFromKey(key); ok {
				w.tables[table] = struct{}{}
			}
			continue
		}
		token, ok := storage.PrimaryTokenFromKey(key)
		if !ok || !w.rng.Contains(token) {
			continue
		}
		if _, listed := w.keys[string(key)]; full && !listed {
			if w.room == nil {
				w.room = make(chan struct{})
			}
			return &RangeBusyError{w.room}
		}
		w.keys[string(key)] = struct{}{}
	}
	return nil
}

// checkWrite refuses a batch with a row of a partition that the store does not
// have, or that is moving. The caller holds the gate.
func (d *DB) checkWrite(repr []byte) error {
	record := d.Ownership()
	if record != nil || len(d.gate.holds) > 0 {
		for token := range batchTokens(repr) {
			if err := d.checkToken(record, token); err != nil {
				return err
			}
		}
	}
	for _, w := range d.gate.watches {
		if err := w.add(repr); err != nil {
			return err
		}
	}
	return nil
}

func (d *DB) checkToken(record *Ownership, token uint64) error {
	if !record.Owns(token) {
		return &NotOwnerError{record}
	}
	if h := d.gate.hold(token); h != nil {
		return &RangeBusyError{h.done}
	}
	return nil
}

// checkWhole is checkWrite for what concerns every row of a part. The caller holds the gate.
func (d *DB) checkWhole(part *Part) error {
	part, err := d.checkPart(d.own(), part)
	if err != nil {
		return err
	}
	for _, h := range d.gate.holds {
		if part == nil || len(placement.IntersectTokenRanges(part.Ranges, []placement.TokenRange{h.rng})) > 0 {
			return &RangeBusyError{h.done}
		}
	}
	return nil
}

// writable reports whether a write to a partition would pass checkWrite now.
func (d *DB) writable(token uint64) bool {
	d.gate.RLock()
	defer d.gate.RUnlock()
	return d.checkToken(d.Ownership(), token) == nil
}

// batchKeys iterates over what a batch sets and deletes. The key of a range deletion is
// where the range starts.
func batchKeys(repr []byte) iter.Seq2[pebbledb.InternalKeyKind, []byte] {
	return func(yield func(pebbledb.InternalKeyKind, []byte) bool) {
		batch, _ := pebbledb.ReadBatch(repr)
		for {
			kind, key, _, ok, err := batch.Next()
			if !ok || err != nil || !yield(kind, key) {
				return
			}
		}
	}
}

// batchTokens iterates over the partitions that the store must have for a batch. A range
// deletion does not count: the store deletes whole tables only.
func batchTokens(repr []byte) iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		batch, _ := pebbledb.ReadBatch(repr)
		for {
			_, key, value, ok, err := batch.Next()
			if !ok || err != nil {
				return
			}
			for token := range recordTokens(key, value) {
				if !yield(token) {
					return
				}
			}
		}
	}
}

// recordTokens is batchTokens for what a batch sets or deletes with one key: the partition
// of that row, or those of the rows that the batch is based on (see storage.BasedOnKey).
func recordTokens(key, value []byte) iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		if token, ok := storage.PrimaryTokenFromKey(key); ok {
			yield(token)
		} else if bytes.Equal(key, storage.BasedOnKey) {
			for len(value) >= 8 && yield(binary.BigEndian.Uint64(value)) {
				value = value[8:]
			}
		}
	}
}

// ownsBatch reports whether the store has the partitions that a batch needs.
func (o *Ownership) ownsBatch(repr []byte) bool {
	for token := range batchTokens(repr) {
		if !o.Owns(token) {
			return false
		}
	}
	return true
}
