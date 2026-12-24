// Package replication replicates cefas writes across a cluster using
// hashicorp/raft. Every write to storage.DB flows through Replicate as
// an opaque pebble.Batch.Repr; raft replicates the bytes; followers
// apply them to their local Pebble via the FSM. Reads stay local.
package replication

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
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

	history history
	out     io.Writer     // for what the operator should know
	cuts    atomic.Uint64 // how often the log has lost its end, or may have
	settled atomic.Uint64 // up to which of these cuts the store agrees with the log
	partial atomic.Bool   // the store lacks rows, and refuses reads: see mark.lacks

	mu   sync.Mutex // Raft calls one after the other, but settleNow comes from elsewhere
	last mark       // the last entry that the store has
	has  place      // up to where it has the log, unless in doubt: entries after last can be without effect
	seen uint64     // the last entry from Raft, which is before last after a start
	told place      // the last entry that subscribers got: a store that begins again does not repeat them
	led  uint64     // see lead
}

// inTerm is the Extensions of a log entry that takes effect only in one term.
func inTerm(term uint64) []byte { return binary.BigEndian.AppendUint64(nil, term) }

func newFSM(pebble *pebbledb.DB, applier CommittedBatchApplier) *fsm {
	return &fsm{pebble: pebble, applier: applier, out: io.Discard, led: math.MaxUint64}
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
	if f.inDoubt() {
		if apply, err := f.settle(log); err != nil {
			fmt.Fprintf(f.out, "raft: apply entry %d: %v\n", log.Index, err)
			return fmt.Errorf("fsm apply: %w", err)
		} else if !apply {
			return nil
		}
	}
	f.seen = log.Index
	if log.Index <= f.has.index {
		return nil
	}
	f.has = placeOf(log)
	if err := f.apply(log); err != nil {
		return err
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
	was, lacks := f.last.was, f.last.lacks
	f.last = markOf(f.history.log, log)
	f.last.was, f.last.lacks = was, lacks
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
// later ones.
func (f *fsm) Snapshot() (hraft.FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inDoubt() || f.seen < f.last.index {
		return nil, hraft.ErrNothingNewToSnapshot
	}
	snap := f.pebble.NewSnapshot()
	return &fsmSnapshot{snap: snap}, nil
}

// Restore wipes the local cefas/ range and re-populates it from rc.
// Called by raft on startup or after an install_snapshot RPC.
func (f *fsm) Restore(rc io.ReadCloser) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var as mark
	if snapshot, ok := snapshotOf(rc); ok {
		as = mark{log: f.history.log, place: place{snapshot.Index, snapshot.Term}}
	}
	if err := f.load(rc, as); err != nil {
		return err
	}
	return f.loaded()
}

// load replaces the store with a snapshot, which has the mark as. Reads must not see the store
// half replaced, nor older than it was: it refuses them until it is there again, or knows that
// the entries up to there are lost. The mark says so from the first batch on, because the node
// can crash.
func (f *fsm) load(rc io.ReadCloser, as mark) error {
	defer rc.Close()
	as.was, as.lacks = f.last.last(), true
	f.last, f.has, f.seen = mark{was: as.was, lacks: true}, place{}, 0
	f.replacing()
	if err := readSnapshot(rc, f.pebble, f.last.encode()); err != nil {
		return fmt.Errorf("fsm restore: %w", err)
	}
	f.last, f.has, f.seen = as, as.place, as.index
	return f.keepMark()
}

func (f *fsm) keepMark() error {
	if err := f.pebble.Set(storage.AppliedKey, f.last.encode(), pebbledb.NoSync); err != nil {
		return fmt.Errorf("fsm restore: %w", err)
	}
	return nil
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
	f.last.was, f.last.lacks = f.has, false
	if err := f.keepMark(); err != nil {
		return err
	}
	if store, ok := f.applier.(replaceable); ok {
		if err := store.StoreReplaced(); err != nil {
			return fmt.Errorf("fsm restore: %w", err)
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
}

func (s *fsmSnapshot) Persist(sink hraft.SnapshotSink) error {
	if err := writeSnapshot(sink, s.snap); err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("fsm snapshot persist: %w", err)
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {
	if s.snap != nil {
		_ = s.snap.Close()
		s.snap = nil
	}
}
