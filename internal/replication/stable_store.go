package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	pebbledb "github.com/cockroachdb/pebble"
	hraft "github.com/hashicorp/raft"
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

// raftVotes is the stable store as Raft sees it. It does not take the vote for a candidate that lacks
// entries of this node. Raft looks at that itself, but not always at the right ones: see
// history.overlooked.
//
// Raft judges a candidate and votes on one goroutine. It reads its last vote then, which it does not do
// before its own vote. A heartbeat can set the term of the node at the same time, on another goroutine.
type raftVotes struct {
	*stableStore
	overlooked func() (*place, error)
	candidate  hraft.RequestVoteRequest // the last one that asked
	judges     bool                     // that one; otherwise Raft has refused it at once
}

var (
	keyLastVoteTerm = []byte("LastVoteTerm") // the name is that of Raft

	errVoteLosesEntries = errors.New("raft: the candidate lacks entries that this node has confirmed")
)

// hears is a filter of what Raft observes. Raft calls it before it judges a candidate.
func (v *raftVotes) hears(o *hraft.Observation) bool {
	if req, ok := o.Data.(hraft.RequestVoteRequest); ok {
		v.candidate, v.judges = req, false
	}
	return false
}

func (v *raftVotes) GetUint64(key []byte) (uint64, error) {
	if bytes.Equal(key, keyLastVoteTerm) {
		v.judges = true
	}
	return v.stableStore.GetUint64(key)
}

// SetUint64 returns an error for a vote before anything of it is there: Raft gives a vote once more if it
// finds the same candidate.
func (v *raftVotes) SetUint64(key []byte, val uint64) error {
	if bytes.Equal(key, keyLastVoteTerm) && v.judges && val == v.candidate.Term {
		if last, err := v.overlooked(); err != nil {
			return err
		} else if last != nil && last.after(place{v.candidate.LastLogIndex, v.candidate.LastLogTerm}) {
			return errVoteLosesEntries
		}
	}
	return v.stableStore.SetUint64(key, val)
}
