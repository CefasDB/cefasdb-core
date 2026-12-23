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

	pebbledb "github.com/cockroachdb/pebble"
	hraft "github.com/hashicorp/raft"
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
}

// inTerm is the Extensions of a log entry that takes effect only in one term.
func inTerm(term uint64) []byte { return binary.BigEndian.AppendUint64(nil, term) }

func newFSM(pebble *pebbledb.DB, applier CommittedBatchApplier) *fsm {
	return &fsm{pebble: pebble, applier: applier}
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
func (f *fsm) Apply(log *hraft.Log) any {
	if log == nil || log.Type != hraft.LogCommand || len(log.Data) == 0 {
		return nil
	}
	if len(log.Extensions) > 0 && !bytes.Equal(log.Extensions, inTerm(log.Term)) {
		return ErrTermChanged
	}
	repr, err := decodeRaftPayload(log.Data)
	if err != nil {
		return fmt.Errorf("fsm apply: decode raft payload: %w", err)
	}

	if f.publisher != nil {
		if err := applyAndPublish(f.pebble, repr, log.Index, f.publisher, f.applier); err != nil {
			return fmt.Errorf("fsm apply (cdc): %w", err)
		}
		return nil
	}

	if f.applier != nil {
		if err := f.applier.ApplyCommittedBatch(repr); err != nil {
			return fmt.Errorf("fsm apply: %w", err)
		}
		return nil
	}

	batch := f.pebble.NewBatch()
	defer batch.Close()
	if err := batch.SetRepr(repr); err != nil {
		return fmt.Errorf("fsm apply: SetRepr: %w", err)
	}
	if err := batch.Commit(pebbledb.NoSync); err != nil {
		return fmt.Errorf("fsm apply: commit: %w", err)
	}
	return nil
}

// Snapshot grabs a point-in-time pebble.Snapshot. The snapshot stays
// pinned until raft calls Persist or Release on the returned
// FSMSnapshot.
func (f *fsm) Snapshot() (hraft.FSMSnapshot, error) {
	snap := f.pebble.NewSnapshot()
	return &fsmSnapshot{snap: snap}, nil
}

// Restore wipes the local cefas/ range and re-populates it from rc.
// Called by raft on startup or after an install_snapshot RPC.
func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	// The applier keeps parts of the store in memory, and its reads must not see
	// a store that is half replaced.
	store, _ := f.applier.(interface {
		StoreReplacing()
		StoreReplaced() error
	})
	if store != nil {
		store.StoreReplacing()
	}
	if err := readSnapshot(rc, f.pebble); err != nil {
		return fmt.Errorf("fsm restore: %w", err)
	}
	if store != nil {
		if err := store.StoreReplaced(); err != nil {
			return fmt.Errorf("fsm restore: %w", err)
		}
	}
	return nil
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
