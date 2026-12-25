package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"

	pebbledb "github.com/cockroachdb/pebble"
	codec "github.com/hashicorp/go-msgpack/v2/codec"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/writestats"
)

// logStore implements hashicorp/raft.LogStore over Pebble. Entries
// live under raft/log/<be8 index> in the raft metadata store. Values are msgpack-encoded
// hraft.Log structs — same encoding hashicorp/raft-boltdb uses, so the
// on-disk shape is unsurprising.
//
// The raft engine never interleaves the writers of the end of the log
// with each other, so appending needs no order of its own; multi-write
// atomicity uses Pebble batches.
type logStore struct {
	stats  *writestats.Recorder
	pebble *pebbledb.DB
	write  *pebbledb.WriteOptions
	cut    func() // runs after the log has lost its end

	// The log can lose its beginning while it gets a new end. begins decides whether it may, and
	// does not want to see less or more than what the log has then. mu also guards the list of
	// the lost snapshots: see history.losesBeginning.
	mu     sync.Mutex
	begins func(b *pebbledb.Batch, upTo uint64) (bool, error)

	// With each lead, Raft starts a goroutine that looks at the oldest entry every ten seconds, and its
	// shutdown does not wait for that one. So FirstIndex and GetLog can come when the stores are closed,
	// and Pebble panics then. They hold open while they read, and after closing they return an error.
	open   sync.RWMutex
	closed bool
}

var errLogClosed = errors.New("raft: the log is closed")

// closing is called when Raft has stopped, before the store of the log closes.
func (s *logStore) closing() {
	s.open.Lock()
	defer s.open.Unlock()
	s.closed = true
}

// raftLogs is the log as Raft sees it. It notices when a follower cannot take the entries of the
// leader, because they belong where its log has a gap, or before its log. And it lets a follower go
// on after its last snapshot, also if the log begins after that. The log of a leader gets no gap where
// the others need the entries.
//
// If the leader has sent a snapshot that the log does not go on from, the log is gone: see
// history.replacedBy. But Raft remembers where it ended, so it can ask for the entries after the snapshot.
// It gets some that no leader has, and makes room for what the leader sends. It does not ask for the last
// one, though. If the leader has that, too, then not what the snapshot has: a crash took it from the others
// since. Raft would go on from an entry that is not there any more. So this node needs the rows of the leader.
type raftLogs struct {
	*logStore
	fsm *fsm
	is  func(hraft.RaftState) bool // says in which state Raft is
}

// follows says whether the entries come from another node. A candidate can get some, too, from the node to
// which it has given the lead.
func (l raftLogs) follows() bool { return l.is(hraft.Follower) || l.is(hraft.Candidate) }

func (l raftLogs) GetLog(index uint64, out *hraft.Log) error {
	err := l.logStore.GetLog(index, out)
	if !errors.Is(err, hraft.ErrLogNotFound) || !l.follows() {
		return err
	}
	before, latest := l.fsm.history.before.Load(), l.fsm.history.latest.Load()
	for _, known := range []*place{before, latest} {
		if known != nil && known.index == index && index > 0 {
			// The log begins right after it. Raft does not look for it elsewhere, and the leader would
			// send the same snapshot again and again.
			*out = hraft.Log{Index: index, Term: known.term, Type: hraft.LogNoop}
			return nil
		}
	}
	last, err2 := l.LastIndex()
	if latest != nil {
		last = max(last, latest.index)
	}
	if err2 == nil && index > last && index <= l.fsm.history.remembered() {
		*out = hraft.Log{Index: index, Type: hraft.LogNoop} // of term 0
		return nil
	}
	if err2 == nil && index < last {
		l.fsm.isStuck()
	}
	return err
}

var errGoneLog = errors.New("raft: the entries come after one that a snapshot of the leader has replaced")

func (l raftLogs) StoreLogs(logs []*hraft.Log) error {
	if len(logs) == 0 {
		return nil
	}
	h, first := l.fsm.history, logs[0].Index
	switch latest, last := h.latest.Load(), h.remembered(); {
	case latest == nil || first != latest.index+1 && last == 0: // as usual
	case l.is(hraft.Leader):
		var err error
		if first, err = l.fill(logs[0], *latest); err != nil {
			return err
		}
	case last > 0 && (last == latest.index || first > latest.index+1):
		l.fsm.isStuck()
		return errGoneLog
	case first == latest.index+1:
		if err := l.startsAfter(*latest); err != nil {
			return err
		}
	}
	if err := l.logStore.StoreLogs(logs); err != nil {
		return err
	}
	if h.gone.Load() > 0 {
		h.gone.Store(0) // Raft has another end of the log now
	}
	l.fsm.goesOn(first)
	return nil
}

// startsAfter is called before the entry right after a snapshot: see history.startsAfter.
func (l raftLogs) startsAfter(snapshot place) error {
	other, err := l.fsm.history.startsAfter(snapshot)
	if other && l.cut != nil {
		l.cut()
	}
	return err
}

// fill puts entries without effect before the first one of a new leader, if the log does not go on there.
// Raft lets a leader go on after its last snapshot, or after the end of a log that is gone: see
// history.overlooked. The others would get a snapshot then, instead of what the log has. It returns
// the first entry that is new.
func (l raftLogs) fill(next *hraft.Log, snapshot place) (uint64, error) {
	last, err := l.fsm.history.overlooked()
	if err != nil {
		return 0, err
	}
	if last == nil {
		return next.Index, l.startsAfter(snapshot)
	}
	for from := last.index + 1; from < next.Index; {
		var logs []*hraft.Log
		for ; from < next.Index && len(logs) < 1000; from++ {
			logs = append(logs, &hraft.Log{Index: from, Term: next.Term, Type: hraft.LogNoop, AppendedAt: next.AppendedAt})
		}
		if err := l.logStore.StoreLogs(logs); err != nil {
			return 0, err
		}
	}
	return last.index + 1, nil
}

func (l raftLogs) DeleteRange(min, max uint64) error {
	err := l.logStore.DeleteRange(min, max)
	if last := l.fsm.history.remembered(); err == nil && l.cut != nil && last > 0 && max == last {
		l.cut() // there was nothing to delete, but Raft can have passed on some of these entries
	}
	return err
}

var (
	logKeyPrefix    = []byte("raft/log/")
	logKeyPrefixEnd = []byte("raft/log0") // one past '/' (0x2F → 0x30)

	errLogNotFound = hraft.ErrLogNotFound

	msgpackHandle = &codec.MsgpackHandle{}
	// Large coalesced entries otherwise grow the decoder's byte slice in
	// 256 KiB increments, copying the prefix each time. Limit the larger
	// initial allocation to local log reads. Encoding and Raft RPCs keep
	// their existing handles. Both handles are immutable after first use.
	largeLogHandle = func() *codec.MsgpackHandle {
		h := &codec.MsgpackHandle{}
		h.MaxInitLen = 1 << 20
		return h
	}()
)

func newLogStore(p *pebbledb.DB, write *pebbledb.WriteOptions) *logStore {
	return &logStore{pebble: p, write: write}
}

func logKey(index uint64) []byte {
	out := make([]byte, len(logKeyPrefix)+8)
	copy(out, logKeyPrefix)
	binary.BigEndian.PutUint64(out[len(logKeyPrefix):], index)
	return out
}

func indexFromKey(key []byte) (uint64, bool) {
	if !bytes.HasPrefix(key, logKeyPrefix) {
		return 0, false
	}
	suffix := key[len(logKeyPrefix):]
	if len(suffix) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(suffix), true
}

func encodeLog(log *hraft.Log) ([]byte, error) {
	var buf bytes.Buffer
	enc := codec.NewEncoder(&buf, msgpackHandle)
	if err := enc.Encode(log); err != nil {
		return nil, fmt.Errorf("encode log: %w", err)
	}
	return buf.Bytes(), nil
}

func decodeLog(value []byte, out *hraft.Log) error {
	handle := msgpackHandle
	if len(value) > 256<<10 {
		handle = largeLogHandle
	}
	dec := codec.NewDecoderBytes(value, handle)
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("decode log: %w", err)
	}
	return nil
}

func (s *logStore) FirstIndex() (uint64, error) {
	s.open.RLock()
	defer s.open.RUnlock()
	if s.closed {
		return 0, errLogClosed
	}
	return s.next(0)
}

// next returns the first entry from one on that the log has, or 0 if there is none.
func (s *logStore) next(from uint64) (uint64, error) {
	iter, err := s.pebble.NewIter(&pebbledb.IterOptions{LowerBound: logKey(from), UpperBound: logKeyPrefixEnd})
	if err != nil {
		return 0, err
	}
	defer iter.Close()
	if !iter.First() {
		return 0, iter.Error()
	}
	idx, ok := indexFromKey(iter.Key())
	if !ok {
		return 0, fmt.Errorf("logStore: malformed key %q", iter.Key())
	}
	return idx, iter.Error()
}

func (s *logStore) LastIndex() (uint64, error) { return s.previous(math.MaxUint64) }

// previous returns the last entry before one that the log has, or 0 if there is none.
func (s *logStore) previous(to uint64) (uint64, error) {
	iter, err := s.pebble.NewIter(&pebbledb.IterOptions{LowerBound: logKeyPrefix, UpperBound: logKey(to)})
	if err != nil {
		return 0, err
	}
	defer iter.Close()
	if !iter.Last() {
		return 0, iter.Error()
	}
	idx, ok := indexFromKey(iter.Key())
	if !ok {
		return 0, fmt.Errorf("logStore: malformed key %q", iter.Key())
	}
	return idx, iter.Error()
}

func (s *logStore) GetLog(index uint64, log *hraft.Log) error {
	s.open.RLock()
	defer s.open.RUnlock()
	if s.closed {
		return errLogClosed
	}
	val, closer, err := s.pebble.Get(logKey(index))
	if errors.Is(err, pebbledb.ErrNotFound) {
		return errLogNotFound
	}
	if err != nil {
		return err
	}
	defer closer.Close()
	return decodeLog(val, log)
}

// hasAll says whether the log has every entry from one up to another.
func (s *logStore) hasAll(from, to uint64) (bool, error) {
	if from > to {
		return true, nil
	}
	iter, err := s.pebble.NewIter(&pebbledb.IterOptions{LowerBound: logKey(from), UpperBound: logKeyPrefixEnd})
	if err != nil {
		return false, err
	}
	defer iter.Close()
	for ok := iter.First(); ok; ok = iter.Next() {
		if index, ok := indexFromKey(iter.Key()); !ok || index != from {
			return false, iter.Error()
		}
		if from == to {
			return true, iter.Error()
		}
		from++
	}
	return false, iter.Error()
}

func (s *logStore) StoreLog(log *hraft.Log) error {
	enc, err := encodeLog(log)
	if err != nil {
		return err
	}
	if s.stats != nil {
		defer s.stats.Since(writestats.WAL, s.stats.Start())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pebble.Set(logKey(log.Index), enc, s.options(log))
}

// options returns how to write some entries. Usually they do not wait for the disk, so a
// crash of a majority takes the last ones: see Config.QuorumSync. But other shards rely on
// what ReplicateInTerm sends, such as which rows a shard has, or the tables that there are.
// If only this log lost it, the shards would contradict each other from then on. An entry
// that is on the disk keeps those before it there.
//
// What a leader knows of the catalog is no such entry. Only the rows after it in the same
// log depend on it.
//
// A change of the members waits, too. Otherwise a crash of one node would be enough for two majorities: a node
// that has forgotten the change can lead alone, or with the vote of one that has left the group. So does the
// first entry of a leader, because a change from an earlier term is certain only with that one.
func (s *logStore) options(logs ...*hraft.Log) *pebbledb.WriteOptions {
	for _, log := range logs {
		switch {
		case log.Type == hraft.LogConfiguration, log.Type == hraft.LogNoop:
			return pebbledb.Sync
		case len(log.Extensions) > 0 && !setsOnly(log, storage.KeyCatalogKnown()):
			return pebbledb.Sync
		}
	}
	return s.write
}

// setsOnly says whether an entry changes a key and nothing else.
func setsOnly(log *hraft.Log, key []byte) bool {
	repr, err := decodeRaftPayload(log.Data)
	if err != nil {
		return false
	}
	batch, count := pebbledb.ReadBatch(repr)
	_, first, _, ok, err := batch.Next()
	return err == nil && ok && count == 1 && bytes.Equal(first, key)
}

func (s *logStore) StoreLogs(logs []*hraft.Log) error {
	if len(logs) == 0 {
		return nil
	}
	b := s.pebble.NewBatch()
	defer b.Close()
	for _, log := range logs {
		enc, err := encodeLog(log)
		if err != nil {
			return err
		}
		if err := b.Set(logKey(log.Index), enc, nil); err != nil {
			return err
		}
	}
	if s.stats != nil {
		defer s.stats.Since(writestats.WAL, s.stats.Start())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return b.Commit(s.options(logs...))
}

// discard takes the entries up to one away, and changes what fill says with them. It waits for the disk.
func (s *logStore) discard(upTo uint64, fill func(*pebbledb.Batch) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, end := s.pebble.NewBatch(), logKeyPrefixEnd
	defer b.Close()
	if upTo < math.MaxUint64 {
		end = logKey(upTo + 1)
	}
	if err := errors.Join(b.DeleteRange(logKeyPrefix, end, nil), fill(b)); err != nil {
		return err
	}
	return b.Commit(pebbledb.Sync)
}

// locked calls a function while the log changes neither its beginning nor its end.
func (s *logStore) locked(do func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return do()
}

func (s *logStore) DeleteRange(min, max uint64) error {
	if min > max {
		return fmt.Errorf("logStore.DeleteRange: min=%d > max=%d", min, max)
	}
	// Pebble DeleteRange end-key is exclusive; pass max+1 to make
	// the range inclusive on both ends.
	end := logKey(max)
	endNext := make([]byte, len(end))
	copy(endNext, end)
	for i := len(endNext) - 1; i >= len(logKeyPrefix); i-- {
		endNext[i]++
		if endNext[i] != 0 {
			break
		}
	}
	last, err := s.deleteRange(logKey(min), endNext, max)
	if err == nil && s.cut != nil && last > 0 && max >= last {
		s.cut()
	}
	return err
}

// deleteRange returns the last index from before.
func (s *logStore) deleteRange(from, to []byte, max uint64) (last uint64, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if last, err = s.LastIndex(); err != nil {
		return 0, err
	}
	b := s.pebble.NewBatch()
	defer b.Close()
	if s.begins != nil && max < last {
		if may, err := s.begins(b, max); err != nil || !may {
			return last, err
		}
	}
	if err := b.DeleteRange(from, to, nil); err != nil {
		return 0, err
	}
	return last, b.Commit(s.write)
}
