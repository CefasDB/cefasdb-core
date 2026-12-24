// Package replication replicates cefas writes across a cluster using
// hashicorp/raft. Every write to storage.DB flows through Replicate as
// an opaque pebble.Batch.Repr; raft replicates the bytes; followers
// apply them to their local Pebble via the FSM. Reads stay local.
package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	pebbledb "github.com/cockroachdb/pebble"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// fsm is the hashicorp/raft.FSM for a cefas node. Apply replays a
// pebble.Batch.Repr committed through the log; Snapshot/Restore handle
// log compaction over the cefas/ keyspace (raft/ state is excluded —
// the new node rebuilds its own log/stable views from the snapshot
// install protocol).
//
// raft serializes Apply calls. Snapshot may run concurrently with
// Apply because it captures a point-in-time pebble.Snapshot inside
// Snapshot() before returning the FSMSnapshot — the iterator sees a
// stable view even as new entries land.
type fsm struct {
	pebble    *pebbledb.DB
	applier   CommittedBatchApplier
	publisher *Publisher // nil when no CDC subscribers ever attached
	// applyIndex tracks the most recent log index for the CDC event
	// stamps. The raft engine hands us the log via Apply(*Log) so we
	// pull it from there.

	history *history
	// Up to where Raft on this node has taken the log for certain, up to where it has passed that on, and the
	// term that it is in.
	committed, applied, term func() uint64
	members                  func() hraft.Configuration // those that Raft goes by

	out      io.Writer     // see say
	group    string        // what say calls the group
	cuts     atomic.Uint64 // how often the log has lost its end, or may have
	passed   atomic.Uint64 // the last entry from Raft at the last of these cuts, in the store or on its way there
	settled  atomic.Uint64 // up to which of the cuts the store agrees with the log
	partial  atomic.Bool   // the store lacks rows, and refuses reads: see mark.lacks
	helpless atomic.Uint64 // see needsRows
	installs atomic.Uint64 // how often the leader sent a snapshot
	stuck    atomic.Uint64 // the term in which Raft could not go on: see asks
	saysSo   sync.Mutex    // guards saidSo
	saidSo   bool          // that it is stuck
	misled   atomic.Bool   // see membersFor
	doubt    chan struct{} // see wake
	markless atomic.Bool   // the log is known to have an entry for earlier versions: see takesMark

	mu   sync.Mutex // Raft calls one after the other, but settleNow comes from elsewhere
	last mark       // the last entry that the store has
	has  place      // up to where it has the log, unless in doubt: entries after last can be without effect
	seen place      // the last entry from Raft, or the end of its snapshot: before last after a start
	told place      // the last entry that subscribers got: a store that begins again does not repeat them
	led  place      // see lead
}

// inTerm is the Extensions of a log entry that takes effect only in one term.
func inTerm(term uint64) []byte { return binary.BigEndian.AppendUint64(nil, term) }

// say tells the operator something.
func (f *fsm) say(format string, args ...any) {
	fmt.Fprintf(f.out, "raft: "+f.group+format+"\n", args...)
}

func newFSM(pebble *pebbledb.DB, applier CommittedBatchApplier) *fsm {
	none, nobody := func() uint64 { return 0 }, func() hraft.Configuration { return hraft.Configuration{} }
	return &fsm{pebble: pebble, applier: applier, history: new(history), committed: none, applied: none, term: none, members: nobody, out: io.Discard, doubt: make(chan struct{}, 1)}
}

// AttachPublisher wires a Publisher onto the FSM. After this call
// every committed batch emits ChangeEvents for the cefas/ keys it
// touched.
func (f *fsm) AttachPublisher(p *Publisher) { f.publisher = p }

// Apply replays the committed log entry into Pebble. The Data slice is
// produced by storage.DB.CommitBatch → Replicator.Replicate(batch.Repr).
// We copy it before handing to Pebble because raft reuses its log
// buffer on the next dispatch.
//
// Non-command entries and empty payloads are no-ops — raft's runFSM
// already filters most of them but defensive code costs nothing.
//
// After a start, raft begins with entries that the store has already.
func (f *fsm) Apply(log *hraft.Log) any {
	if log == nil || log.Type != hraft.LogCommand {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen = placeOf(log)
	if f.inDoubt() {
		if apply, err := f.settle(log); err != nil {
			if !errors.Is(err, errNeedsRows) { // which it says once
				f.say("apply entry %d: %v", log.Index, err)
			}
			return fmt.Errorf("fsm apply: %w", err)
		} else if !apply {
			return nil
		}
	}
	if log.Index <= f.has.index {
		return nil
	}
	if keepsRows(log) {
		if _, err := f.passes(f.cuts.Load(), log.Index, log.Index); err != nil {
			return fmt.Errorf("fsm apply: %w", err)
		}
	} else {
		f.has = placeOf(log)
		if err := f.apply(log); err != nil {
			return err
		}
	}
	if err := f.loaded(); err != nil {
		return fmt.Errorf("fsm apply: %w", err)
	}
	return nil
}

func (f *fsm) apply(log *hraft.Log) any {
	if !forStore(log) {
		return nil
	}
	if len(log.Extensions) > 0 && !bytes.Equal(log.Extensions, inTerm(log.Term)) {
		return ErrTermChanged
	}
	repr, err := decodeRaftPayload(log.Data)
	if err != nil {
		return fmt.Errorf("fsm apply: decode raft payload: %w", err)
	}
	was, lacks, mixed := f.last.was, f.last.lacks, f.last.mixed
	f.last = markOf(f.history.log, log)
	f.last.was, f.last.lacks, f.last.mixed = was, lacks, mixed
	applied := f.last.encode()
	isNew := f.last.after(f.told)
	if isNew {
		f.told = f.last.place
	}

	if f.publisher != nil && isNew {
		if err := applyAndPublish(f.pebble, repr, applied, log.Index, f.publisher, f.applier); err != nil {
			return fmt.Errorf("fsm apply (cdc): %w", err)
		}
		return nil
	}

	if f.applier != nil {
		if err := f.applier.ApplyCommittedBatch(repr, applied); err != nil {
			return fmt.Errorf("fsm apply: %w", err)
		}
		return nil
	}

	batch := f.pebble.NewBatch()
	defer batch.Close()
	if err := batch.SetRepr(repr); err != nil {
		return fmt.Errorf("fsm apply: SetRepr: %w", err)
	}
	if err := batch.Set(storage.AppliedKey, applied, nil); err != nil {
		return fmt.Errorf("fsm apply: %w", err)
	}
	if err := batch.Commit(pebbledb.NoSync); err != nil {
		return fmt.Errorf("fsm apply: commit: %w", err)
	}
	return nil
}

// Snapshot grabs a point-in-time pebble.Snapshot. The snapshot stays
// pinned until raft calls Persist or Release on the returned
// FSMSnapshot.
//
// Raft labels it with the last entry that it has passed on. The store must not have
// later ones, and the log must not have lost that one: see Persist.
func (f *fsm) Snapshot() (hraft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inDoubt() || f.seen.index < f.last.index {
		return nil, hraft.ErrNothingNewToSnapshot
	}
	return &fsmSnapshot{snap: f.pebble.NewSnapshot(), fsm: f, cuts: f.cuts.Load(), installs: f.installs.Load()}, nil
}

// Restore wipes the local cefas/ range and re-populates it from rc.
// Called by raft on startup or after an install_snapshot RPC.
func (f *fsm) Restore(rc io.ReadCloser) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var as mark
	snapshot, known := snapshotOf(rc)
	if known {
		as = mark{log: f.history.log, place: place{snapshot.Index, snapshot.Term}}
	}
	if f.history.begun.Load() {
		err := f.history.takes(as.place) // a new snapshot of this node can have shortened the log
		if err == nil {
			err = f.history.keepsMembers(as.place)
		}
		if err != nil {
			f.isStuck()
			return fmt.Errorf("fsm restore: %w", err)
		}
		f.installs.Add(1)
	}
	if f.needsRows() && as.index > f.history.least.Load() { // an older state of this node may not lead to these rows
		if err := f.history.beginsAt(as.index); err != nil {
			return fmt.Errorf("fsm restore: %w", err)
		}
	}
	err := f.load(rc, as)
	if err == nil && known && f.history.begun.Load() {
		err = f.installed(snapshot)
	}
	if err != nil {
		// Raft goes on as if there had been no snapshot. The store must not: it lacks rows.
		f.lost(max(f.passed.Load(), f.seen.index))
		return fmt.Errorf("fsm restore: %w", err)
	}
	f.seen = as.place
	f.passed.Store(as.index) // Raft goes on from there
	f.history.latest.Store(&place{as.index, as.term})
	f.helpless.Store(0)
	f.misled.Store(false)
	if last := f.history.remembered(); last > 0 && last == as.index {
		// Raft compares the entry before the next ones with the last one that the log had, and not with this.
		f.isStuck()
	} else {
		f.isNotStuck()
	}
	if f.history.begun.Load() && f.committed() > as.index {
		// While this node follows, Raft passes on the entries after the snapshot only once the group is
		// further than that again. If the others have lost entries, this can be long. So the store gets
		// them from the log: see settleNow.
		f.cuts.Add(1)
	}
	f.wake()
	return f.loaded()
}

// installed is called when the store has a snapshot of the leader, but before readers see it: if
// a crash comes before the log has changed, it is as if the snapshot had never come.
func (f *fsm) installed(snapshot hraft.SnapshotMeta) error {
	last, err1 := f.history.logs.LastIndex()
	follows, err2 := f.history.follows(place{snapshot.Index, snapshot.Term})
	if err := errors.Join(err1, err2); err != nil || follows && last >= snapshot.Index {
		return err
	}
	if err := f.history.replacedBy(place{snapshot.Index, snapshot.Term}); err != nil {
		return err
	}
	f.settled.Store(f.cuts.Load()) // there is nothing to compare the store with
	return nil
}

// load replaces the store with a snapshot, which has the mark as. Reads must not see the store
// half replaced, nor older than it was: it refuses them until it is there again, or knows that
// the entries up to there are lost. The mark says so from the first batch on, because the node
// can crash.
func (f *fsm) load(rc io.ReadCloser, as mark) error {
	defer rc.Close()
	as.was, as.lacks = f.last.last(), true
	f.last, f.has = mark{was: as.was, lacks: true}, place{}
	f.replacing()
	if err := readSnapshot(rc, f.pebble, f.last.encode()); err != nil {
		return err
	}
	f.last, f.has = as, as.place
	return f.keepMark()
}

func (f *fsm) keepMark() error {
	return f.pebble.Set(storage.AppliedKey, f.last.encode(), pebbledb.NoSync)
}

func (f *fsm) replacing() {
	f.partial.Store(true)
	if store, ok := f.applier.(replaceable); ok {
		store.StoreReplacing()
	}
}

// loaded lets the store answer reads again, if it was replaced and has all its rows now.
func (f *fsm) loaded() error {
	if !f.partial.Load() || f.last.was.after(f.has) {
		return nil
	}
	f.last.was, f.last.lacks, f.last.mixed = f.has, false, false
	if err := f.keepMark(); err != nil {
		return err
	}
	if store, ok := f.applier.(replaceable); ok {
		if err := store.StoreReplaced(); err != nil {
			return err
		}
	}
	f.partial.Store(false)
	return nil
}

// replaceable is an applier that keeps parts of the store in memory.
type replaceable interface {
	StoreReplacing()
	StoreReplaced() error
}

type fsmSnapshot struct {
	snap *pebbledb.Snapshot

	fsm            *fsm
	cuts, installs uint64 // those of the fsm then
}

var errOutdated = errors.New("the log has lost the last entry of the snapshot, or the leader has sent another one")

// Persist fails if the log does not have the last entry of the snapshot any more. Raft would take
// that for the last one that this node has: it would refuse what comes next, or vote for a
// candidate that has less than this node.
//
// The log can also have lost it before. Raft does not pass on the entry that took its place, and
// goes on to use the old one until another command or barrier comes.
func (s *fsmSnapshot) Persist(sink hraft.SnapshotSink) error {
	to := sink.(*endingSink)
	end := to.end
	fits, err := s.fsm.history.fits(hraft.SnapshotMeta{Index: end.index, Term: end.term})
	if err == nil && !fits {
		err = errOutdated
	}
	if err == nil {
		var right members
		if right, err = s.fsm.membersFor(s, end, to.members); err == nil {
			err = to.with(right)
		}
	}
	if err == nil {
		err = writeSnapshot(sink, s.snap)
	}
	if err == nil {
		err = s.check(end)
	}
	if err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("fsm snapshot persist: %w", err)
	}
	if err := sink.Close(); err != nil { // it can take long to wait for the disk
		return err
	}
	if err := s.check(end); err != nil {
		return errors.Join(err, s.fsm.history.loses(sink.ID()))
	}
	s.fsm.history.latest.Store(&end)
	return nil
}

func (s *fsmSnapshot) check(end place) error {
	if s.installs != s.fsm.installs.Load() {
		return errOutdated
	}
	if s.cuts == s.fsm.cuts.Load() {
		return nil
	}
	has, err := s.fsm.history.has(end)
	if err == nil && !has {
		err = errOutdated
	}
	return err
}

func (s *fsmSnapshot) Release() {
	if s.snap != nil {
		_ = s.snap.Close()
		s.snap = nil
	}
}
