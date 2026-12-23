package replication

import (
	"encoding/binary"
	"errors"
	"fmt"

	pebbledb "github.com/cockroachdb/pebble"
)

// stableStore implements hashicorp/raft.StableStore over Pebble. Term,
// vote, and other small durable state lives under raft/stable/ in the
// raft metadata store.
//
// Per the StableStore docstring (raft@v1.7.3/stable.go:16-17), missing
// keys return zero values — not errors.
//
// A vote always waits for the disk, also without Config.QuorumSync. Otherwise a crash of a
// majority could take the last term from them, and they would use it again. Raft tells two
// entries of the log apart only by index and term, so a voter that still has an entry of
// the first time would keep it for good, and never take the one that the others have.
type stableStore struct {
	pebble *pebbledb.DB
	write  *pebbledb.WriteOptions
}

var stableKeyPrefix = []byte("raft/stable/")

func newStableStore(p *pebbledb.DB, write *pebbledb.WriteOptions) *stableStore {
	return &stableStore{pebble: p, write: write}
}

func stableKey(key []byte) []byte {
	out := make([]byte, len(stableKeyPrefix)+len(key))
	copy(out, stableKeyPrefix)
	copy(out[len(stableKeyPrefix):], key)
	return out
}

// Set ends a vote: Raft gives the candidate to Set after the term to SetUint64. What is on
// the disk keeps there what was written before it.
func (s *stableStore) Set(key, val []byte) error {
	return s.pebble.Set(stableKey(key), val, pebbledb.Sync)
}

func (s *stableStore) Get(key []byte) ([]byte, error) {
	v, closer, err := s.pebble.Get(stableKey(key))
	if errors.Is(err, pebbledb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	out := make([]byte, len(v))
	copy(out, v)
	return out, nil
}

func (s *stableStore) SetUint64(key []byte, val uint64) error {
	return s.pebble.Set(stableKey(key), binary.BigEndian.AppendUint64(nil, val), s.write)
}

func (s *stableStore) GetUint64(key []byte) (uint64, error) {
	v, err := s.Get(key)
	if err != nil {
		return 0, err
	}
	if v == nil {
		return 0, nil
	}
	if len(v) != 8 {
		return 0, fmt.Errorf("stableStore.GetUint64: key %q value len=%d, want 8", key, len(v))
	}
	return binary.BigEndian.Uint64(v), nil
}
