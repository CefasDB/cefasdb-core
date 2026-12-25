package replication

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

	pebbledb "github.com/cockroachdb/pebble"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// newSnapshotStore wraps hashicorp/raft's FileSnapshotStore. retain=3
// keeps the last three snapshots on disk; older ones are reaped
// automatically. This matches the hashicorp/raft default.
func newSnapshotStore(dir string) (hraft.SnapshotStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("snapshot dir %s: %w", dir, err)
	}
	snaps, err := hraft.NewFileSnapshotStore(dir, 3, os.Stderr)
	if err != nil {
		return nil, err
	}
	return snapshotStore{snaps}, nil
}

// Snapshot wire format (streamed into the raft SnapshotSink):
//
//	[4]  magic       "CFAS"
//	[4]  version     uint32 BE (currently 1)
//	loop:
//	  [1] tag        0x01=entry, 0x00=eof
//	  if entry:
//	    [4] klen     uint32 BE
//	    [klen] key   raw bytes
//	    [4] vlen     uint32 BE
//	    [vlen] val   raw bytes
//
// Format is internal — bumping the version field cleanly breaks
// compatibility should we ever need to reshape the on-wire layout.
const (
	snapshotMagic       = "CFAS"
	snapshotVersionV1   = uint32(1)
	snapshotTagEntry    = byte(0x01)
	snapshotTagEOF      = byte(0x00)
	snapshotStatePrefix = "cefas/" // FSM-relevant key range
	snapshotStateEnd    = "cefas0" // one past 'cefas/' (0x30 > 0x2F)
)

// writeSnapshot streams the live cefas/ keys from a pebble.Snapshot
// into w. The caller passes a snapshot (not the raw DB) so the
// iterator sees a stable point-in-time view even as new writes land.
func writeSnapshot(w io.Writer, snap *pebbledb.Snapshot) error {
	bw := bufio.NewWriter(w)

	if _, err := bw.WriteString(snapshotMagic); err != nil {
		return err
	}
	if err := binary.Write(bw, binary.BigEndian, snapshotVersionV1); err != nil {
		return err
	}

	iter, err := snap.NewIter(&pebbledb.IterOptions{
		LowerBound: []byte(snapshotStatePrefix),
		UpperBound: []byte(snapshotStateEnd),
	})
	if err != nil {
		return fmt.Errorf("snapshot iter: %w", err)
	}
	defer iter.Close()

	var lenBuf [4]byte
	for ok := iter.First(); ok; ok = iter.Next() {
		key := iter.Key()
		if bytes.Equal(key, storage.AppliedKey) {
			continue // of this replica
		}
		val := iter.Value()
		if err := bw.WriteByte(snapshotTagEntry); err != nil {
			return err
		}
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(key)))
		if _, err := bw.Write(lenBuf[:]); err != nil {
			return err
		}
		if _, err := bw.Write(key); err != nil {
			return err
		}
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(val)))
		if _, err := bw.Write(lenBuf[:]); err != nil {
			return err
		}
		if _, err := bw.Write(val); err != nil {
			return err
		}
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("snapshot iter error: %w", err)
	}
	if err := bw.WriteByte(snapshotTagEOF); err != nil {
		return err
	}
	return bw.Flush()
}

// emptySnapshot returns the snapshot of an empty store.
func emptySnapshot() []byte {
	raw := binary.BigEndian.AppendUint32([]byte(snapshotMagic), snapshotVersionV1)
	return append(raw, snapshotTagEOF)
}

// snapshotBatch is how many keys go into the store at once.
var snapshotBatch = 1024

// readSnapshot drains r and applies every (k, v) pair to db. Before
// streaming new keys it wipes the existing cefas/ range so the
// follower's state ends up exactly matching the leader at snapshot
// time. The raft/ range is left alone — log and stable state belong
// to the local node, not the snapshot stream. The store gets the mark
// (storage.AppliedKey) at the moment when it loses its old keys.
func readSnapshot(r io.Reader, db *pebbledb.DB, mark []byte) error {
	br := bufio.NewReader(r)

	header := make([]byte, len(snapshotMagic))
	if _, err := io.ReadFull(br, header); err != nil {
		return fmt.Errorf("snapshot header: %w", err)
	}
	if string(header) != snapshotMagic {
		return fmt.Errorf("snapshot magic mismatch: got %q, want %q", header, snapshotMagic)
	}
	var version uint32
	if err := binary.Read(br, binary.BigEndian, &version); err != nil {
		return fmt.Errorf("snapshot version: %w", err)
	}
	if version != snapshotVersionV1 {
		return fmt.Errorf("snapshot version %d not supported (this build expects %d)", version, snapshotVersionV1)
	}

	batch := db.NewBatch()
	defer func() { _ = batch.Close() }() // the last one: others can use the first again by then
	if err := errors.Join(batch.DeleteRange([]byte(snapshotStatePrefix), []byte(snapshotStateEnd), nil), batch.Set(storage.AppliedKey, mark, nil)); err != nil {
		return fmt.Errorf("snapshot wipe: %w", err)
	}
	pending := 1 // an empty snapshot wipes the store, too

	var lenBuf [4]byte
	for {
		tag, err := br.ReadByte()
		if err != nil {
			return fmt.Errorf("snapshot tag: %w", err)
		}
		if tag == snapshotTagEOF {
			break
		}
		if tag != snapshotTagEntry {
			return fmt.Errorf("snapshot: unknown tag 0x%02x", tag)
		}
		if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
			return fmt.Errorf("snapshot klen: %w", err)
		}
		klen := binary.BigEndian.Uint32(lenBuf[:])
		key := make([]byte, klen)
		if _, err := io.ReadFull(br, key); err != nil {
			return fmt.Errorf("snapshot key: %w", err)
		}
		if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
			return fmt.Errorf("snapshot vlen: %w", err)
		}
		vlen := binary.BigEndian.Uint32(lenBuf[:])
		val := make([]byte, vlen)
		if _, err := io.ReadFull(br, val); err != nil {
			return fmt.Errorf("snapshot val: %w", err)
		}
		if bytes.Equal(key, storage.AppliedKey) {
			continue // An earlier version sends it, if its store was once open in this one.
		}
		if err := batch.Set(key, val, nil); err != nil {
			return fmt.Errorf("snapshot batch set: %w", err)
		}
		pending++
		if pending >= snapshotBatch {
			if err := batch.Commit(pebbledb.NoSync); err != nil {
				return fmt.Errorf("snapshot batch commit: %w", err)
			}
			batch.Close()
			batch = db.NewBatch()
			pending = 0
		}
	}
	if pending > 0 {
		if err := batch.Commit(pebbledb.NoSync); err != nil {
			return fmt.Errorf("snapshot final commit: %w", err)
		}
	}
	return nil
}
