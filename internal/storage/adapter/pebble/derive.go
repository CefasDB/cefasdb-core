package pebble

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/CefasDb/cefasdb/internal/derived"
	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Materialized views and global indexes are derived tables: their rows come from those of
// a base table. A store has what its own base rows give, and changes that in the batch of
// the base row, whatever function writes it. So both change together on every replica, also
// in a crash and when rows move to another shard. In return, a reader has to ask every
// shard.

// DerivedTables knows the derived tables of the catalog.
type DerivedTables interface {
	// DerivedFrom returns those that follow the writes of a table, and the table as it is
	// now. It is cheap. It fails if there is no such table, or now one with other keys, or
	// if it is a derived one itself, since nobody else writes its rows. The answer, also an
	// error, knows all changes of the catalog up to the clock.
	DerivedFrom(table string, keys types.KeySchema) (td *types.TableDescriptor, all []*derived.Table, clock uint64, err error)
	// Clock returns the clock that DerivedFrom has now, a number that grows with every
	// change of the catalog. It is cheap too.
	Clock() uint64
}

type deriving struct {
	from   atomic.Pointer[DerivedTables]
	rows   primaryLocks // derived rows; who also locks base rows does so before
	builds primaryLocks
	noting sync.Mutex
	noted  atomic.Pointer[notedClock]
}

// notedClock is what the log of the shard already has: see noteCatalog.
type notedClock struct{ term, clock uint64 }

// SetDerivedTables makes the writes of rows change the derived tables too. Only the first
// call has an effect.
func (d *DB) SetDerivedTables(from DerivedTables) { d.derive.from.CompareAndSwap(nil, &from) }

// ErrCatalogBehind means that this node leads a shard, but does not know the last changes
// of the catalog yet. The write had no effect.
var ErrCatalogBehind = errors.New("cefas/storage: the catalog of this node is not up to date yet")

// catalogWait is how long a new leader waits for its catalog.
const catalogWait = 5 * time.Second

// noteCatalog keeps a new leader of the shard from writing with an older catalog than an
// earlier one, whose rows it would not know how to change. The catalog follows the log of
// another shard, so it can be behind. Therefore a leader notes the clock of its catalog in
// the log of the shard before it writes rows, and first waits for its own catalog to have
// what is there. Usually there is nothing to do: see hasNoted.
func (d *DB) noteCatalog(term uint64) error {
	from := d.derive.from.Load()
	if from == nil || d.hasNoted(term, (*from).Clock()) {
		return nil
	}
	if err := d.waitForCatalog(*from); err != nil {
		return err
	}
	d.derive.noting.Lock()
	defer d.derive.noting.Unlock()
	clock := (*from).Clock()
	if d.hasNoted(term, clock) {
		return nil
	}
	switch need, err := d.notedClock(); {
	case err != nil:
		return err
	case clock < need:
		return catalogBehind(clock, need)
	case clock > need:
		if err := d.SetInTerm(storage.KeyCatalogKnown(), binary.BigEndian.AppendUint64(nil, clock), term); err != nil {
			return err
		}
	}
	d.derive.noted.Store(&notedClock{term, clock})
	return nil
}

// hasNoted says whether this leader may write rows as a catalog with this clock knows them.
func (d *DB) hasNoted(term, clock uint64) bool {
	n := d.derive.noted.Load()
	return d.repl == nil || n != nil && *n == notedClock{term, clock}
}

func catalogBehind(clock, need uint64) error {
	return fmt.Errorf("%w: it has change %d, and earlier writes of this shard knew change %d", ErrCatalogBehind, clock, need)
}

// waitForCatalog waits until the catalog has what the log of the shard says. In a term
// this is over with the first write.
func (d *DB) waitForCatalog(from DerivedTables) error {
	need, err := d.notedClock()
	if err != nil {
		return err
	}
	for until := time.Now().Add(catalogWait); ; time.Sleep(5 * time.Millisecond) {
		switch clock := from.Clock(); {
		case clock >= need:
			return nil
		case time.Now().After(until):
			return catalogBehind(clock, need)
		}
	}
}

func (d *DB) notedClock() (uint64, error) {
	raw, err := d.getNoLane(storage.KeyCatalogKnown())
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err == nil && len(raw) != 8 {
		err = fmt.Errorf("catalog clock of %d bytes", len(raw))
	}
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(raw), nil
}

// NoteCatalog makes every later leader of the shard, which this node leads, know at least
// the catalog that this one knows before it writes rows.
func (d *DB) NoteCatalog() error {
	term, err := d.LeadTerm()
	if err == nil {
		err = d.noteCatalog(term)
	}
	return err
}

// NoteCatalog is DB.NoteCatalog for all the rows of the part, wherever they go: a split
// notes the catalog in the log of the new shard while it holds the partitions. So if it does
// that now, or has done it, the caller must try again, maybe there.
func (r PartReader) NoteCatalog() error {
	if err := r.db.NoteCatalog(); err != nil {
		return err
	}
	r.db.gate.RLock()
	defer r.db.gate.RUnlock()
	return r.db.checkWhole(r.part)
}

// follow finds what a write has to change besides the rows of a table, as the catalog says
// now: the indexes, the stream and the TTL of the table, and the derived tables. The
// caller of the write can have read an older description of the table.
func (w *rowWrite) follow(td types.TableDescriptor) error {
	w.table = td
	from := w.d.derive.from.Load()
	if from == nil {
		return nil
	}
	for {
		now, tables, clock, err := (*from).DerivedFrom(td.Name, td.KeySchema)
		if !w.d.hasNoted(w.term, clock) {
			if err := w.d.noteCatalog(w.term); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		w.table, w.derived = *now, tables
		return nil
	}
}

// LeadTerm returns the term in which this node leads the shard, once it has applied what
// earlier leaders wrote. A write that depends on what it read since then must commit with
// CommitInTerm: in between, another leader can have changed that. It is 0 without a
// replicator.
func (d *DB) LeadTerm() (uint64, error) {
	if err := d.LeaderRead(); err != nil {
		return 0, err
	}
	term := d.readTerm.Load()
	return term, d.stillLeads(term)
}

func (d *DB) stillLeads(term uint64) error {
	if d.repl == nil {
		return nil
	}
	raft, ok := d.repl.(interface{ Term() uint64 })
	if !d.repl.IsLeader() || ok && raft.Term() != term {
		return &NotLeaderError{LeaderURL: d.repl.LeaderHTTPAddr()}
	}
	return nil
}

// rowWrite is a write of some rows of a table, which it keeps locked.
type rowWrite struct {
	d       *DB
	term    uint64
	guard   primaryGuard
	rows    func()                // unlocks them, instead of guard
	table   types.TableDescriptor // as it is now
	derived []*derived.Table      // those that the write must change too
	ops     []derived.Op
}

// lockRow locks a row for a write, which must unlock it. All that it reads in between is
// current. The table and its derived tables are those of a catalog that the write finds when
// it has the lock. So who waits for the writes in progress after a change of the catalog,
// as for the first build of a derived table, knows that the others follow the change.
func (d *DB) lockRow(td types.TableDescriptor, key []byte) (w rowWrite, err error) {
	if w, err = d.beginWrite(); err != nil {
		return w, err
	}
	w.guard = d.lockPrimaryKey(key)
	if err = w.follow(td); err != nil {
		w.unlock()
	}
	return w, err
}

// lockRows is lockRow for several rows.
func (d *DB) lockRows(td types.TableDescriptor, keys [][]byte) (w rowWrite, err error) {
	if w, err = d.beginWrite(); err != nil {
		return w, err
	}
	w.rows = d.lockPrimaryKeys(keys)
	if err = w.follow(td); err != nil {
		w.unlock()
	}
	return w, err
}

// beginWrite does what a new leader may have to wait for, before the write keeps others
// waiting.
func (d *DB) beginWrite() (w rowWrite, err error) {
	w.d = d
	if w.term, err = d.LeadTerm(); err == nil {
		err = d.noteCatalog(w.term)
	}
	return w, err
}

func (w *rowWrite) unlock() {
	if w.rows != nil {
		w.rows()
	} else {
		w.guard.unlock()
	}
}

// changed says that the write changes a row. before or after is nil if there was or will
// be no row.
func (w *rowWrite) changed(before, after types.Item) error {
	for _, t := range w.derived {
		if after != nil {
			if err := t.Accepts(after); err != nil {
				return err
			}
		}
		ops, err := t.Changes(before, after)
		if err != nil {
			return err
		}
		w.ops = append(w.ops, ops...)
	}
	return nil
}

// commit commits a batch with the rows that changed.
func (w *rowWrite) commit(b *pebbledb.Batch) error {
	ops := w.ops
	w.ops = nil
	if len(ops) > 0 {
		defer w.d.lockDerived(ops)()
		if err := w.d.applyDerived(b, ops); err != nil {
			return err
		}
	}
	return w.d.CommitInTerm(b, w.term)
}

// WriteDerived changes rows of tables that do not follow the writes of their base table.
func (d *DB) WriteDerived(ops []derived.Op) error {
	if len(ops) == 0 {
		return nil
	}
	term, err := d.LeadTerm()
	if err != nil {
		return err
	}
	b := d.Batch()
	defer b.Close()
	defer d.lockDerived(ops)()
	if err := d.applyDerived(b, ops); err != nil {
		return err
	}
	return d.CommitInTerm(b, term)
}

// CommitInTerm is CommitBatch for what depends on what this node read in a term: see
// LeadTerm.
func (d *DB) CommitInTerm(b *pebbledb.Batch, term uint64) error {
	if err := d.stillLeads(term); err != nil {
		return err
	}
	return d.CommitBatch(b)
}

// lockDerived locks the derived rows of some ops until their batch is committed.
func (d *DB) lockDerived(ops []derived.Op) (unlock func()) {
	keys := make([][]byte, len(ops))
	for i, op := range ops {
		keys[i] = storage.KeyDerived(op.Name, op.Key)
	}
	return d.derive.rows.lockAll(keys)
}

// applyDerived adds the changes of derived rows to a batch. The caller has locked them.
func (d *DB) applyDerived(b *pebbledb.Batch, ops []derived.Op) error {
	rows := derivedRows{d: d}
	for _, op := range ops {
		if err := rows.apply(op); err != nil {
			return fmt.Errorf("%s: %w", op.Table, err)
		}
	}
	return rows.addTo(b)
}

// derivedRows are derived rows that a batch changes.
type derivedRows struct {
	d       *DB
	changed map[string][]byte // by storage key; nil: deleted
}

func (r *derivedRows) set(key, value []byte) {
	if r.changed == nil {
		r.changed = make(map[string][]byte)
	}
	r.changed[string(key)] = value
}

// get returns ok = false if there is no row, or only one of an earlier table with this
// name.
func (r *derivedRows) get(t *derived.Table, key []byte) (row storage.Derived, item types.Item, ok bool, err error) {
	value, changed := r.changed[string(key)]
	if !changed {
		if value, err = r.d.getNoLane(key); errors.Is(err, ErrNotFound) {
			return row, nil, false, nil
		}
	}
	if value == nil || err != nil {
		return row, nil, false, err
	}
	if row, err = storage.DecodeDerived(value); err != nil || row.Generation < t.Created {
		return row, nil, false, err
	}
	item, err = storage.DecodeItem(row.Row)
	return row, item, err == nil, err
}

func (r *derivedRows) apply(op derived.Op) error {
	key := storage.KeyDerived(op.Name, op.Key)
	if len(op.Sums) == 0 {
		if op.Row == nil {
			r.set(key, nil)
		} else {
			r.set(key, op.Value().Encode())
		}
		return nil
	}

	// The store has what each base row adds, so an op can come twice, and one that
	// replaces another need not know what that did.
	addend := storage.KeyAddend(op.Name, op.Key, op.Base)
	_, before, _, err := r.get(op.Table, addend)
	if err != nil {
		return err
	}
	var after types.Item
	if op.Row != nil {
		if after, err = storage.DecodeItem(op.Row); err != nil {
			return err
		}
		r.set(addend, op.Value().Encode())
	} else if before != nil {
		r.set(addend, nil)
	} else {
		return nil
	}
	_, total, _, err := r.get(op.Table, key)
	if err != nil {
		return err
	}
	if total == nil {
		total = types.Item{}
	}
	for _, name := range []string{op.Keys.PK, op.Keys.SK} {
		if v, ok := after[name]; ok {
			total[name] = v
		}
	}
	for _, name := range op.Sums {
		total[name] = storage.AddNumbers(total[name], after[name], before[name])
	}
	value := op.Value()
	value.Base = nil
	return r.setItem(key, value, total)
}

func (r *derivedRows) setItem(key []byte, row storage.Derived, item types.Item) (err error) {
	if row.Row, err = storage.EncodeItem(item); err != nil {
		return err
	}
	r.set(key, row.Encode())
	return nil
}

func (r *derivedRows) addTo(b *pebbledb.Batch) (err error) {
	for key, value := range r.changed {
		if value == nil {
			err = b.Delete([]byte(key), nil)
		} else {
			err = b.Set([]byte(key), value, nil)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// hasFirstBuild returns ErrLoading while the store lacks rows that a complete table has: see
// types.Derivation. The catalog follows another log, so it can know of them before.
func (d *DB) hasFirstBuild(t *derived.Table) error {
	if d.repl == nil || t.Complete == 0 {
		return nil
	}
	noted, err := d.notedClock()
	if err == nil && noted < t.Complete {
		err = fmt.Errorf("%w: the first ones of %s", ErrLoading, t)
	}
	return err
}

// VisitDerived visits the rows of a derived table with keys in [lower, upper), where nil is
// no bound, in key order or backwards. visit is like a RowVisitor.
func (r PartReader) VisitDerived(ctx context.Context, t *derived.Table, lower, upper []byte, desc bool, visit func(key []byte, row storage.Derived) (more bool, err error)) error {
	if err := r.db.hasFirstBuild(t); err != nil {
		return err
	}
	prefix, end := storage.PrefixDerived(t.Name)
	s := scan{lower: prefix, upper: end, desc: desc, gets: len(t.Sums) > 0, between: r.between}
	if lower != nil {
		s.lower = storage.KeyDerived(t.Name, lower)
	}
	if upper != nil {
		s.upper = storage.KeyDerived(t.Name, upper)
	}
	var mine *Part
	s.owner = func(before owned) (err error) {
		mine, err = r.db.checkPart(before, r.part)
		return err
	}
	merge := derived.Merger{Table: t, Visit: visit}
	sums := partSums{t: t}
	err := r.db.iterate(ctx, s, func(snap pebbledb.Reader, key, value []byte) (bool, error) {
		row, err := storage.DecodeDerived(value)
		if err != nil || row.Generation < t.Created {
			return true, err
		}
		key = key[len(prefix):]
		if len(t.Sums) > 0 {
			if err := sums.limit(snap, mine, key, &row); err != nil {
				return false, err
			}
		} else if !mine.has(row.Token()) {
			return true, nil
		}
		return merge.Add(t.Group(key, row), row)
	})
	if err == nil {
		_, err = merge.End()
	}
	if err == nil && r.between != nil {
		err = r.between()
	}
	return err
}

// partSums makes the sums of a store those of a part.
type partSums struct {
	t       *derived.Table
	checked bool
	others  bool // the store has base rows that are not in the part
}

func (s *partSums) limit(snap pebbledb.Reader, part *Part, key []byte, row *storage.Derived) (err error) {
	if !s.checked {
		if s.others, err = hasOthers(snap, s.t.Base, part); err != nil {
			return err
		}
		s.checked = true
	}
	if !s.others {
		return nil
	}
	total, err := storage.DecodeItem(row.Row)
	if err != nil {
		return err
	}
	for _, name := range s.t.Sums {
		total[name] = types.AttributeValue{T: types.AttrN, N: "0"}
	}
	lower, upper := storage.PrefixAddends(s.t.Name, key)
	it, err := snap.NewIter(&pebbledb.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return err
	}
	for ok := it.First(); ok && err == nil; ok = it.Next() {
		addend, bad := storage.DecodeDerived(it.Value())
		if err = bad; err != nil || addend.Generation < s.t.Created || !part.has(addend.Token()) {
			continue
		}
		var item types.Item
		item, err = storage.DecodeItem(addend.Row)
		for _, name := range s.t.Sums {
			total[name] = storage.AddNumbers(total[name], item[name], types.AttributeValue{})
		}
	}
	if err = errors.Join(err, it.Close()); err != nil {
		return err
	}
	row.Row, err = storage.EncodeItem(total)
	return err
}

// hasOthers reports whether a store has rows of a table that are not in a part. That is so
// for a while after some of them moved to another shard.
func hasOthers(snap pebbledb.Reader, table string, part *Part) (bool, error) {
	if part == nil || part.Owns != nil { // no row ever moves under such a placement
		return false, nil
	}
	for _, gap := range placement.Gaps(part.Ranges) {
		lower, upper := storage.RangePrimaryByToken(table, gap.Start, gap.End)
		it, err := snap.NewIter(&pebbledb.IterOptions{LowerBound: lower, UpperBound: upper})
		if err != nil {
			return false, err
		}
		found := it.First()
		if err := it.Close(); err != nil || found {
			return found, err
		}
	}
	return false, nil
}

// A batch of a rebuild is one Raft entry.
const (
	derivedBatchRows  = 256
	derivedBatchBytes = 1 << 20
)

type baseRow struct {
	key  []byte
	item types.Item
}

// derivedJob changes the rows of a derived table on the leader of a shard. It ends if
// another node leads in between, since that one may do a later job.
type derivedJob struct {
	d    *DB
	t    *derived.Table
	term uint64
}

// BuildDerived writes what the rows of the part give to a derived table, removes what they
// gave before, and returns how many of them give something. The node must lead the shard,
// and its catalog already have this generation of the table. If the table does not follow
// the writes of the base table, it gets the rows that a reader saw at one moment.
func (r PartReader) BuildDerived(ctx context.Context, t *derived.Table) (rows int64, err error) {
	d := r.db
	defer d.derive.builds.lockAll([][]byte{[]byte(t.Name)})()
	term, err := d.LeadTerm()
	if err != nil {
		return 0, err
	}
	// Later leaders must know the table: it will have all its rows.
	if err := d.noteCatalog(term); err != nil {
		return 0, err
	}
	job := derivedJob{d, t, term}
	if rows, err = job.build(ctx, r.part); err == nil {
		err = job.sweep(ctx, r.part)
	}
	if err != nil {
		return 0, err
	}
	return rows, d.Persist(term) // The catalog will say that the table has these rows.
}

func (j derivedJob) build(ctx context.Context, want *Part) (rows int64, err error) {
	d := j.d
	d.waitForWrites() // those that began before that
	before := d.own()
	lower, upper := storage.PrefixPrimaryAll(j.t.Base)
	it, err := d.Iter(lower, upper)
	if err != nil {
		return 0, err
	}
	defer it.Close()
	part, err := d.checkPart(before, want)
	if err != nil {
		return 0, err
	}
	var visible types.TableDescriptor
	if !j.t.Live {
		if visible, err = d.visibilityDescriptor(j.t.Base); err != nil {
			return 0, err
		}
	}
	var page []baseRow
	bytesInPage := 0
	for ok := it.First(); ; ok = it.Next() {
		if !ok || len(page) == derivedBatchRows || bytesInPage >= derivedBatchBytes {
			n, err := j.page(ctx, page)
			if rows += n; err != nil || !ok {
				return rows, errors.Join(err, it.Error())
			}
			page, bytesInPage = page[:0], 0
		}
		if token, isRow := storage.PrimaryTokenFromKey(it.Key()); !isRow || !part.has(token) {
			continue
		}
		item, err := storage.DecodeItem(it.Value())
		if err != nil {
			return rows, fmt.Errorf("decode at key %q: %w", it.Key(), err)
		}
		if itemExpired(visible, item, time.Now()) {
			continue
		}
		page = append(page, baseRow{bytes.Clone(it.Key()), item})
		bytesInPage += len(it.Value())
	}
}

func (j derivedJob) page(ctx context.Context, page []baseRow) (rows int64, err error) {
	for len(page) > 0 {
		if err := j.d.waitForRoom(ctx); err != nil {
			return rows, err
		}
		n, again, err := j.some(page)
		if busy := (*RangeBusyError)(nil); errors.As(err, &busy) {
			select {
			case <-busy.Done:
				continue
			case <-ctx.Done():
				return rows, ctx.Err()
			}
		}
		rows += n
		if err != nil {
			return rows, err
		}
		page = again
	}
	return rows, ctx.Err()
}

// some returns the rows that changed so that it must try again.
func (j derivedJob) some(page []baseRow) (rows int64, again []baseRow, err error) {
	d, t := j.d, j.t
	var ops []derived.Op
	var basedOn []byte // see storage.BasedOnKey
	gives := func(row baseRow, allowed map[string]bool) error {
		some, err := t.Changes(nil, row.item)
		if err != nil || len(some) == 0 {
			return err
		}
		if allowed != nil && !allowed[string(some[0].Key)] {
			again = append(again, row)
			return nil
		}
		rows++
		ops = append(ops, some...)
		token, _ := storage.PrimaryTokenFromKey(row.key)
		basedOn = binary.BigEndian.AppendUint64(basedOn, token)
		return nil
	}
	for _, row := range page {
		if err := gives(row, nil); err != nil {
			return 0, nil, err
		}
	}
	defer d.lockDerived(ops)()
	if t.Live {
		// The rows may have changed since the caller read them. To lock them would keep many
		// writers waiting. But one that changes what its row gives needs the lock of that
		// derived row too: it is either over, or comes later.
		locked := make(map[string]bool, len(ops))
		for _, op := range ops {
			locked[string(op.Key)] = true
		}
		rows, ops, basedOn = 0, ops[:0], basedOn[:0]
		for _, row := range page {
			raw, err := d.readPrimary(row.key)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err == nil {
				row.item, err = storage.DecodeItem(raw)
			}
			if err == nil {
				err = gives(row, locked)
			}
			if err != nil {
				return 0, nil, err
			}
		}
	}
	if len(ops) == 0 {
		return 0, again, nil
	}
	b := d.Batch()
	defer b.Close()
	err = d.applyDerived(b, ops)
	if err == nil {
		err = b.Set(storage.BasedOnKey, basedOn, nil)
	}
	if err == nil {
		err = d.CommitInTerm(b, j.term)
	}
	return rows, again, err
}

// sweep removes what the base rows of the part gave to the table before, and the rebuild
// did not write again.
func (j derivedJob) sweep(ctx context.Context, want *Part) error {
	d, t := j.d, j.t
	part, err := d.checkPart(d.own(), want)
	if err != nil {
		return err
	}
	if t.Built == 0 {
		// An older version kept the rows like those of a table, on a single node.
		b := d.Batch()
		defer b.Close()
		lower, upper := storage.PrefixPrimaryAll(t.Name)
		if err := b.DeleteRange(lower, upper, nil); err != nil {
			return err
		}
		if err := d.CommitInTerm(b, j.term); err != nil {
			return err
		}
	}
	old := func(row storage.Derived) bool { return row.Generation < t.Generation }
	gone := func(row storage.Derived) bool { return old(row) && part.has(row.Token()) }
	if err := j.take(ctx, gone); err != nil || len(t.Sums) == 0 {
		return err
	}
	// No base row of the part adds to these sums any more, but one of another part can.
	lower, upper := storage.PrefixDerived(t.Name)
	return d.sweep(ctx, j.term, lower, upper, old, bytes.Clone, func(rows *derivedRows, key []byte, row storage.Derived) error {
		adds, err := d.hasKeys(storage.PrefixAddends(t.Name, key[len(lower):]))
		if adds || err != nil {
			return err
		}
		return rows.remove(key, row)
	})
}

// ForgetDerived removes the rows of a dropped table that were made before a time of the
// catalog's clock. This node leads the shard and knows of the drop.
func (d *DB) ForgetDerived(ctx context.Context, name string, before uint64) error {
	term, err := d.LeadTerm()
	if err != nil {
		return err
	}
	d.waitForWrites() // some may not know of the drop
	// The writes of a new table with this name go on, also to the same keys.
	old := func(row storage.Derived) bool { return row.Generation < before }
	lower, upper := storage.PrefixDerived(name)
	if err := d.sweep(ctx, term, lower, upper, old, bytes.Clone, (*derivedRows).remove); err != nil {
		return err
	}
	lower, upper = storage.PrefixAllAddends(name)
	return d.sweep(ctx, term, lower, upper, old, totalOf(name), (*derivedRows).remove)
}

// totalOf returns the storage key of the row that what a base row adds belongs to. Its lock
// is the one for both.
func totalOf(table string) func(addend []byte) []byte {
	return func(addend []byte) []byte {
		key, _, _ := storage.ParseAddend(table, addend)
		return storage.KeyDerived(table, key)
	}
}

// ClearDropped deletes the rows of a dropped table, unless used says that a write of this
// node can know a table with this name again. This node leads the shard and knows of the
// drop. used must not wait for the catalog, which can wait for a commit here.
//
// The part is what the caller takes the shard to have. If another one has some of it, that
// one must delete these rows: a split leaves it those that it copied before the drop.
func (r PartReader) ClearDropped(table string, used func() bool) error {
	d := r.db
	term, err := d.LeadTerm()
	if err != nil {
		return err
	}
	// If an earlier leader wrote rows of a new table, this node knows that table now. And
	// the later ones know of the drop.
	if err := d.noteCatalog(term); err != nil {
		return err
	}
	d.waitForWrites() // some may not know of the drop
	lower, upper := storage.PrefixTable(table)
	b := d.Batch()
	defer b.Close()
	if err := b.DeleteRange(lower, upper, nil); err != nil {
		return err
	}
	// The writes of a new table get here only after they know it.
	d.gate.Lock()
	defer d.gate.Unlock()
	if err := d.checkWhole(r.part); err != nil || used() {
		return err
	}
	if has, err := d.TableHasData(table); err != nil || !has {
		return err
	}
	for _, w := range d.gate.watches {
		if err := w.add(b.Repr()); err != nil {
			return err
		}
	}
	return d.commitForOthers(b, term)
}

func (r *derivedRows) remove(key []byte, _ storage.Derived) error {
	r.set(key, nil)
	return nil
}

// take takes away what some base rows gave to the table.
func (j derivedJob) take(ctx context.Context, gone func(row storage.Derived) bool) error {
	d, t := j.d, j.t
	if len(t.Sums) == 0 {
		lower, upper := storage.PrefixDerived(t.Name)
		return d.sweep(ctx, j.term, lower, upper, gone, bytes.Clone, (*derivedRows).remove)
	}
	of := totalOf(t.Name)
	lower, upper := storage.PrefixAllAddends(t.Name)
	return d.sweep(ctx, j.term, lower, upper, gone, of, func(rows *derivedRows, key []byte, _ storage.Derived) error {
		_, addend, ok, err := rows.get(t, key)
		rows.set(key, nil)
		if !ok || err != nil {
			return err
		}
		row, total, ok, err := rows.get(t, of(key))
		if !ok || err != nil {
			return err
		}
		for _, name := range t.Sums {
			total[name] = storage.AddNumbers(total[name], types.AttributeValue{}, addend[name])
		}
		return rows.setItem(of(key), row, total)
	})
}

// sweep calls remove for the rows in [lower, upper) that are gone, with the lock of the
// derived row that lockOf returns.
func (d *DB) sweep(ctx context.Context, term uint64, lower, upper []byte, gone func(storage.Derived) bool, lockOf func(key []byte) []byte, remove func(rows *derivedRows, key []byte, row storage.Derived) error) error {
	it, err := d.Iter(lower, upper)
	if err != nil {
		return err
	}
	defer it.Close()
	var keys, locks [][]byte
	for ok := it.First(); ; ok = it.Next() {
		if !ok || len(keys) == derivedBatchRows {
			if len(keys) > 0 {
				if err := errors.Join(ctx.Err(), d.waitForRoom(ctx)); err != nil {
					return err
				}
				if err := d.sweepOnce(term, keys, locks, gone, remove); err != nil {
					return err
				}
				keys, locks = keys[:0], locks[:0]
			}
			if !ok {
				return it.Error()
			}
		}
		row, err := storage.DecodeDerived(it.Value())
		if err != nil {
			return fmt.Errorf("decode at key %q: %w", it.Key(), err)
		}
		if gone(row) {
			keys = append(keys, bytes.Clone(it.Key()))
			locks = append(locks, lockOf(it.Key()))
		}
	}
}

func (d *DB) sweepOnce(term uint64, keys, locks [][]byte, gone func(storage.Derived) bool, remove func(rows *derivedRows, key []byte, row storage.Derived) error) error {
	defer d.derive.rows.lockAll(locks)()
	rows := &derivedRows{d: d}
	for _, key := range keys {
		value, err := d.getNoLane(key)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		row, err := storage.DecodeDerived(value)
		if err != nil {
			return err
		}
		if gone(row) {
			if err := remove(rows, key, row); err != nil {
				return err
			}
		}
	}
	if len(rows.changed) == 0 {
		return nil
	}
	b := d.Batch()
	defer b.Close()
	if err := rows.addTo(b); err != nil {
		return err
	}
	return d.CommitInTerm(b, term)
}
