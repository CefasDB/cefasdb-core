package replication

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/cespare/xxhash/v2"
	pebbledb "github.com/cockroachdb/pebble"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// Raft tells a state machine at each start to begin again: with the last snapshot, and
// then with every entry of the log since then. Our state machine is a store on disk, which
// has all that already, and more recent rows than the entries that come first. So the store
// says how far it has applied the log, and a start goes on from there.
//
// After a crash the log can be the one that lacks something: unless Config.QuorumSync is
// set, neither of them waits for the disk, and each loses another number of last writes.
// Then the store has writes that the log does not know. If the other voters still have
// them, they come again. If not, the store must not keep them: the next entries were made
// without them. See follow.

// logID tells a log from another one that takes its place, for instance because somebody
// has deleted the files of the first.
type logID [16]byte

// A mark says up to which log entry a store has the writes. It changes in the same batch
// as the store.
type mark struct {
	log   logID
	index uint64
	term  uint64
	entry uint64 // see digest; 0 if the store comes from a snapshot
}

func markOf(log logID, entry *hraft.Log) mark {
	return mark{log, entry.Index, entry.Term, digest(entry)}
}

// is says whether the mark means this entry.
func (m mark) is(entry *hraft.Log) bool {
	return m.index == entry.Index && m.term == entry.Term && (m.entry == 0 || m.entry == digest(entry))
}

// after says whether the entry of a mark is the more recent one. A leader has a higher term
// than those before it, also if its first entries take the place of theirs.
func (m mark) after(other mark) bool {
	return m.term > other.term || m.term == other.term && m.index > other.index
}

// digest tells entries with the same index and term from each other. There are none as long
// as the voters remember their votes, for which they wait for the disk.
func digest(entry *hraft.Log) uint64 {
	return xxhash.Sum64(entry.Data) ^ uint64(entry.AppendedAt.UnixNano())
}

func (m mark) encode() []byte {
	raw := append(make([]byte, 0, 40), m.log[:]...)
	raw = binary.BigEndian.AppendUint64(raw, m.index)
	raw = binary.BigEndian.AppendUint64(raw, m.term)
	return binary.BigEndian.AppendUint64(raw, m.entry)
}

// readMark returns the mark of a store, or an empty one.
func readMark(db *pebbledb.DB) (m mark, err error) {
	raw, closer, err := db.Get(storage.AppliedKey)
	if errors.Is(err, pebbledb.ErrNotFound) {
		return m, nil
	}
	if err != nil {
		return m, err
	}
	defer closer.Close()
	if len(raw) != 40 {
		return m, fmt.Errorf("mark of %d bytes", len(raw))
	}
	copy(m.log[:], raw)
	numbers := raw[len(m.log):]
	m.index, m.term, m.entry = binary.BigEndian.Uint64(numbers), binary.BigEndian.Uint64(numbers[8:]), binary.BigEndian.Uint64(numbers[16:])
	return m, nil
}

// A history is what a store can be made from: a log, and snapshots that replace the
// beginning of the log.
type history struct {
	log   logID
	whole bool // the store had nothing before the first entry of the log
	logs  hraft.LogStore
	snaps hraft.SnapshotStore
}

var logIDKey = []byte("cefas-log-id")

func openHistory(logs hraft.LogStore, stable *stableStore, snaps hraft.SnapshotStore, data *pebbledb.DB) (h history, err error) {
	h.logs, h.snaps = logs, snaps
	raw, err := stable.Get(logIDKey)
	if err != nil {
		return h, err
	}
	if len(raw) == len(h.log)+1 {
		h.whole = raw[len(h.log)] == 1
		copy(h.log[:], raw)
		return h, nil
	}
	_, _ = rand.Read(h.log[:]) // never fails
	if h.whole, err = h.empty(data); err != nil {
		return h, err
	}
	raw = append(h.log[:], 0)
	if h.whole {
		raw[len(h.log)] = 1
	}
	// Marks with this ID must not outlive it.
	return h, stable.pebble.Set(stableKey(logIDKey), raw, pebbledb.Sync)
}

// empty says whether a store has nothing, and will not get anything from a snapshot.
func (h *history) empty(data *pebbledb.DB) (bool, error) {
	if snapshot, err := h.newest(); err != nil || snapshot.ID != "" {
		return false, err
	}
	it, err := data.NewIter(&pebbledb.IterOptions{LowerBound: []byte(snapshotStatePrefix), UpperBound: []byte(snapshotStateEnd)})
	if err != nil {
		return false, err
	}
	defer it.Close()
	return !it.First(), it.Error()
}

// newest returns the last snapshot, or an empty description.
func (h *history) newest() (hraft.SnapshotMeta, error) {
	all, err := h.snaps.List()
	if err != nil || len(all) == 0 {
		return hraft.SnapshotMeta{}, err
	}
	return *all[0], nil
}

// end returns the last entry of the log, or that of a snapshot which knows more. A snapshot
// can also have writes of an earlier term that the voters have lost since.
func (h *history) end() (index, term uint64, err error) {
	snapshot, err := h.newest()
	if err != nil {
		return 0, 0, err
	}
	last, err := h.logs.LastIndex()
	if err != nil {
		return 0, 0, err
	}
	var entry hraft.Log
	if _, err := h.get(last, &entry); err != nil {
		return 0, 0, err
	}
	if last >= snapshot.Index || entry.Term > snapshot.Term {
		return last, entry.Term, nil
	}
	return snapshot.Index, snapshot.Term, nil
}

func (h *history) get(index uint64, entry *hraft.Log) (found bool, err error) {
	*entry = hraft.Log{}
	err = h.logs.GetLog(index, entry)
	if errors.Is(err, hraft.ErrLogNotFound) {
		return false, nil
	}
	return err == nil, err
}

// covers says whether a store with a mark has all that a snapshot has. The snapshot can end
// with entries that are not for the store, such as barriers.
func (h *history) covers(m mark, snapshot uint64) (bool, error) {
	var entry hraft.Log
	for i := m.index + 1; i <= snapshot; i++ {
		if found, err := h.get(i, &entry); err != nil || !found || forStore(&entry) {
			return false, err
		}
	}
	return true, nil
}

// alone says whether a node is the only voter, so that nobody else has what it lost.
func (h *history) alone(self hraft.ServerID, snapshot hraft.SnapshotMeta, last uint64) (bool, error) {
	servers := snapshot.Configuration.Servers
	var entry hraft.Log
	for i := last; i > snapshot.Index; i-- {
		if _, err := h.get(i, &entry); err != nil {
			return false, err
		}
		if entry.Type == hraft.LogConfiguration {
			servers = hraft.DecodeConfiguration(entry.Data).Servers
			break
		}
	}
	alone := false
	for _, server := range servers {
		if server.Suffrage == hraft.Voter {
			if server.ID != self {
				return false, nil
			}
			alone = true
		}
	}
	return alone, nil
}

// leads says whether the log leads from the state after an entry to that after the entry to.
// It does not if it lost the first, or one in between.
func (h *history) leads(index, term, to uint64) (bool, error) {
	var entry hraft.Log
	if found, err := h.get(index, &entry); err != nil || index > to || found && entry.Term != term {
		return false, err
	}
	for i := index + 1; i <= to; i++ {
		if found, err := h.get(i, &entry); err != nil || !found {
			return false, err
		}
	}
	return true, nil
}

func forStore(entry *hraft.Log) bool { return entry.Type == hraft.LogCommand && len(entry.Data) > 0 }

// resume finds out how far the store has applied the log. It returns false if the store has
// to begin again with the newest snapshot, or with the first entry if there is none.
func (f *fsm) resume(self hraft.ServerID) (bool, error) {
	f.cuts.Add(1) // for settle: the log may have lost its end
	m, err := readMark(f.pebble)
	if err != nil || m.log != f.history.log {
		return false, err
	}
	snapshot, err := f.history.newest()
	if err != nil {
		return false, err
	}
	if covers, err := f.history.covers(m, snapshot.Index); err != nil || !covers {
		return false, err
	}
	f.last, f.seen, f.told = m, snapshot.Index, m
	last, err := f.history.logs.LastIndex()
	if err != nil {
		return false, err
	}
	if last = max(last, snapshot.Index); m.index <= last {
		return true, f.settleNow(snapshot.Index)
	}
	if alone, err := f.history.alone(self, snapshot, last); err != nil || !alone {
		return true, err
	}
	// Only this store has the writes. So the end of the log now stands for what the store
	// has, and that must be on the disk before the log goes on.
	fmt.Fprintf(f.out, "raft: the log lost the entries after %d. The store has them up to %d, and keeps them.\n", last, m.index)
	f.last = mark{log: f.history.log, index: snapshot.Index, term: snapshot.Term}
	var entry hraft.Log
	if found, err := f.history.get(last, &entry); err != nil {
		return false, err
	} else if found {
		f.last = markOf(f.history.log, &entry)
	}
	if err := f.pebble.Set(storage.AppliedKey, f.last.encode(), pebbledb.Sync); err != nil {
		return false, err
	}
	return true, f.settleNow(snapshot.Index)
}

// inDoubt says whether the log lost its end since the store last compared itself with it.
func (f *fsm) inDoubt() bool { return f.cuts.Load() != f.settled.Load() }

// settle makes the store what the log says before the entry next, after the log lost its
// end or got another one. It returns false if next is not for the store.
func (f *fsm) settle(next *hraft.Log) (bool, error) {
	cuts := f.cuts.Load() // before the rest: the log can lose more in the meantime
	var entry hraft.Log
	if found, err := f.history.get(next.Index, &entry); err != nil || !found || !markOf(f.history.log, next).is(&entry) {
		return false, err // it was waiting here when the log lost it
	}
	known := next.Term
	if len(next.Data) == 0 { // the first command of a leader that does not wait for what its log lost
		known = math.MaxUint64
	}
	follows, err := f.follow(next.Index, known, next.Index-1)
	if err != nil || !follows {
		return false, err
	}
	f.settled.Store(cuts)
	return true, nil
}

// settleNow is settle if no command comes: there may be none for long. Raft has passed on
// the entries up to raftHas, or will do so. If the log has fewer now, it does not pass on those
// that take their place, so the store stays in doubt until it has got them here.
func (f *fsm) settleNow(raftHas uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cuts := f.cuts.Load()
	if cuts == f.settled.Load() {
		return nil
	}
	last, term, err := f.history.end()
	if err != nil {
		return err
	}
	to := last
	if raftHas < last {
		var entry hraft.Log
		if _, err := f.history.get(raftHas, &entry); err != nil {
			return err
		}
		to, term = raftHas, entry.Term
	}
	if follows, err := f.follow(to, term, to); err != nil || !follows || last < raftHas {
		return err
	}
	f.settled.Store(cuts)
	return nil
}

// follow makes the store what the log says after the entry to. It returns false if that is
// not certain yet: the entry known, of the given term, is the last one that is known not to
// change, and the others can still send again what this log lost.
func (f *fsm) follow(known, term, to uint64) (bool, error) {
	first, err1 := f.history.logs.FirstIndex()
	last, err2 := f.history.logs.LastIndex()
	var entry hraft.Log
	from := f.last.index
	found, err3 := f.history.get(from, &entry)
	if err := errors.Join(err1, err2, err3); err != nil {
		return false, err
	}
	switch {
	case found && f.last.is(&entry):
	case !found && from < last && !f.partial:
		from = max(from, first-1) // the log begins later, after a snapshot that the store has
	case term > f.last.term, from <= known && (found || f.partial):
		var err error
		if from, err = f.restart(to); err != nil {
			return false, err
		}
	default:
		return false, nil
	}
	for i := from + 1; i <= to; i++ {
		if err := f.history.logs.GetLog(i, &entry); err != nil {
			return false, err
		}
		f.apply(&entry)
	}
	f.has = max(from, to)
	if f.partial {
		return true, f.loaded()
	}
	return true, nil
}

// restart takes the store back to a state from which the log leads to that after the entry
// to, and returns the last entry of that state.
func (f *fsm) restart(to uint64) (uint64, error) {
	fmt.Fprintf(f.out, "raft: the store has writes up to entry %d that the log lost. It begins again.\n", f.last.index)
	snapshots, err := f.history.snaps.List() // the newest first
	if err != nil {
		return 0, err
	}
	for _, snapshot := range snapshots {
		if leads, err := f.history.leads(snapshot.Index, snapshot.Term, to); err != nil {
			return 0, err
		} else if leads {
			_, source, err := f.history.snaps.Open(snapshot.ID)
			if err != nil {
				return 0, err
			}
			return snapshot.Index, f.load(source)
		}
	}
	if leads, err := f.history.leads(0, 0, to); err != nil {
		return 0, err
	} else if leads && f.history.whole {
		return 0, f.load(io.NopCloser(bytes.NewReader(emptySnapshot())))
	}
	fmt.Fprintf(f.out, "raft: nothing to begin with: the store can differ from those of the other voters.\n")
	return to, nil
}

// snapshotStore lets the state machine know which snapshot it restores.
type snapshotStore struct{ hraft.SnapshotStore }

type openSnapshot struct {
	io.ReadCloser
	meta *hraft.SnapshotMeta
}

func (s snapshotStore) Open(id string) (*hraft.SnapshotMeta, io.ReadCloser, error) {
	meta, source, err := s.SnapshotStore.Open(id)
	if err != nil {
		return nil, nil, err
	}
	return meta, openSnapshot{source, meta}, nil
}

// snapshotOf returns the description of a snapshot that a snapshotStore has opened.
func snapshotOf(source io.ReadCloser) (hraft.SnapshotMeta, bool) {
	if wrapper, ok := source.(hraft.ReadCloserWrapper); ok {
		source = wrapper.WrappedReadCloser()
	}
	if open, ok := source.(openSnapshot); ok {
		return *open.meta, true
	}
	return hraft.SnapshotMeta{}, false
}
