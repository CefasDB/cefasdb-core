package replication

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"sync/atomic"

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
// without them. See follow. A crash can also come while the store begins again, and then the
// next start must know that the store lacks rows: see mark.lacks. And if nothing here leads to
// what the log says, the rows must come from another voter: see needsRows.

// logID tells a log from another one that takes its place, for instance because somebody
// has deleted the files of the first.
type logID [16]byte

// A place is that of an entry in the history of a group.
type place struct{ index, term uint64 }

func placeOf(entry *hraft.Log) place { return place{entry.Index, entry.Term} }

// after says whether a place is the later one. A leader has a higher term than those before
// it, also if its first entries take the place of theirs: then these are lost.
func (p place) after(other place) bool {
	return p.term > other.term || p.term == other.term && p.index > other.index
}

// A mark says up to which log entry a store has the writes. It changes in the same batch
// as the store.
type mark struct {
	log logID // empty while a snapshot replaces the store
	place
	entry uint64 // see digest; 0 if the store comes from a snapshot
	was   place  // where the store was once, if that is after its last write
	lacks bool   // rows that it had there
	mixed bool   // it can still have some of these: an earlier version made it, and left no mark
}

func markOf(log logID, entry *hraft.Log) mark {
	return mark{log: log, place: placeOf(entry), entry: digest(entry)}
}

// is says whether the mark means this entry.
func (m mark) is(entry *hraft.Log) bool {
	return m.place == placeOf(entry) && (m.entry == 0 || m.entry == digest(entry))
}

// last returns the last place where the store was.
func (m mark) last() place {
	if m.was.after(m.place) {
		return m.was
	}
	return m.place
}

// writes returns the last entry that the store can have writes of.
func (m mark) writes() mark {
	if m.mixed {
		return mark{place: m.last()}
	}
	return m
}

// digest tells entries with the same index and term from each other. There are none as long
// as the voters remember their votes, for which they wait for the disk.
func digest(entry *hraft.Log) uint64 {
	return xxhash.Sum64(entry.Data) ^ uint64(entry.AppendedAt.UnixNano())
}

const markSize = 16 + 5*8 + 1

func (m mark) encode() []byte {
	raw := append(make([]byte, 0, markSize), m.log[:]...)
	for _, number := range []uint64{m.index, m.term, m.entry, m.was.index, m.was.term} {
		raw = binary.BigEndian.AppendUint64(raw, number)
	}
	flags := byte(0)
	if m.lacks {
		flags |= 1
	}
	if m.mixed {
		flags |= 2
	}
	return append(raw, flags)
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
	return decodeMark(raw)
}

func decodeMark(raw []byte) (m mark, err error) {
	if len(raw) != markSize {
		return m, fmt.Errorf("mark of %d bytes", len(raw))
	}
	raw = raw[copy(m.log[:], raw):]
	for _, number := range []*uint64{&m.index, &m.term, &m.entry, &m.was.index, &m.was.term} {
		*number, raw = binary.BigEndian.Uint64(raw), raw[8:]
	}
	m.lacks, m.mixed = raw[0]&1 != 0, raw[0]&2 != 0
	return m, nil
}

// A history is what a store can be made from: a log, and snapshots that replace the
// beginning of the log.
type history struct {
	log logID
	// least is the first entry that is of use: the store has rows from before it that no entry
	// has, so only a snapshot of that entry or a later one leads to all rows. It is 0 if the
	// store had nothing before the first entry of the log.
	least  atomic.Uint64
	lost   atomic.Pointer[[]string] // see losesBeginning
	logs   historyLogs
	stable *stableStore
	snaps  hraft.SnapshotStore
	begin  []*hraft.SnapshotMeta // see begins
	begun  atomic.Bool           // Raft runs, so a snapshot for the store comes from the leader
	latest atomic.Pointer[place] // the end of the last snapshot, as far as Raft knows
}

type historyLogs interface {
	hraft.LogStore
	hasAll(from, to uint64) (bool, error)
	discard(func(*pebbledb.Batch) error) error
	locked(func() error) error
}

var (
	logIDKey         = []byte("cefas-log-id")
	lostSnapshotsKey = []byte("cefas-lost-snapshots")
)

func openHistory(logs historyLogs, stable *stableStore, snaps hraft.SnapshotStore, data *pebbledb.DB) (*history, error) {
	h := &history{logs: logs, stable: stable, snaps: snaps}
	lost, err1 := stable.Get(lostSnapshotsKey)
	raw, err2 := stable.Get(logIDKey)
	if err := errors.Join(err1, err2); err != nil {
		return nil, err
	}
	ids := strings.Fields(string(lost))
	h.lost.Store(&ids)
	if len(raw) == len(h.log)+8 {
		h.least.Store(binary.BigEndian.Uint64(raw[copy(h.log[:], raw):]))
		return h, nil
	}
	_, _ = rand.Read(h.log[:]) // never fails
	least := uint64(0)
	if empty, err := h.empty(data); err != nil {
		return nil, err
	} else if !empty {
		least = 1
	}
	return h, h.beginsAt(least)
}

// beginsAt changes least. It is on the disk then: no mark may outlive the ID of its log, and
// no store the loss of what it has from elsewhere.
func (h *history) beginsAt(least uint64) error {
	h.least.Store(least)
	return h.stable.pebble.Set(stableKey(logIDKey), h.id(least), pebbledb.Sync)
}

func (h *history) id(least uint64) []byte {
	return binary.BigEndian.AppendUint64(h.log[:len(h.log):len(h.log)], least)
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

// newest returns the snapshot with the latest place, or an empty description. It can have writes
// that are lost.
func (h *history) newest() (hraft.SnapshotMeta, error) {
	all, err := h.snaps.List()
	if err != nil || len(all) == 0 {
		return hraft.SnapshotMeta{}, err
	}
	return *all[0], nil
}

// base returns the snapshot that Raft began with, or an empty description.
func (h *history) base() hraft.SnapshotMeta {
	if len(h.begin) == 0 {
		return hraft.SnapshotMeta{}
	}
	return *h.begin[0]
}

// begins finds the snapshots that Raft can begin with, the best first. It takes the first that it
// can load, and then needs each entry after that, or else it panics. The newest is not always
// right: it can have writes that are lost. Then the log goes on from another one, which can
// even be of an earlier term, or it still has everything from the first entry on.
func (h *history) begins() error {
	last, err1 := h.logs.LastIndex()
	all, err2 := h.snaps.List()
	if err := errors.Join(err1, err2); err != nil {
		return err
	}
	var leading, fitting []*hraft.SnapshotMeta
	for _, snapshot := range all {
		leads, err1 := h.leadsOn(snapshot.Index)
		fits, err2 := h.fits(*snapshot)
		if err := errors.Join(err1, err2); err != nil {
			return err
		}
		if leads {
			leading = append(leading, snapshot)
		}
		if leads && fits {
			fitting = append(fitting, snapshot)
		}
	}
	whole, err := h.logs.hasAll(1, last)
	if err != nil {
		return err
	}
	begin := all
	switch {
	case len(fitting) > 0: // the store can have more: see least
		begin = fitting
	case whole && last > 0:
		begin = nil
	case len(leading) > 0: // the store finds out that it is not right
		begin = leading
	}
	h.begin = nil
	for _, snapshot := range begin {
		right, err := h.withMembers(*snapshot)
		if err != nil {
			return err
		}
		h.begin = append(h.begin, &right)
	}
	return nil
}

// withMembers returns a snapshot for Raft to begin with. Raft takes the members of the group from
// there, and reads only the entries that come after it. But if it has writes that are lost, the log
// can have a change of the members before its end. Raft would never look at that.
func (h *history) withMembers(snapshot hraft.SnapshotMeta) (hraft.SnapshotMeta, error) {
	last, err1 := h.logs.LastIndex()
	has, err2 := h.has(place{snapshot.Index, snapshot.Term})
	fits, err3 := h.fits(snapshot)
	if err := errors.Join(err1, err2, err3); err != nil || has || fits && last < snapshot.ConfigurationIndex {
		return snapshot, err
	}
	change, err := h.lastChange(0, snapshot.Index)
	if change != nil {
		snapshot.Configuration, snapshot.ConfigurationIndex = change.Configuration, change.index
	}
	return snapshot, err
}

// leadsOn says whether Raft can go on after a snapshot that ends with an entry: the log has all
// entries after that, or none.
func (h *history) leadsOn(index uint64) (bool, error) {
	last, err := h.logs.LastIndex()
	if err != nil {
		return false, err
	}
	return h.logs.hasAll(index+1, last)
}

var errNoWayOn = errors.New("raft: the log goes on after this snapshot, but lacks entries in between")

// takes returns an error if Raft must not have a snapshot of the leader: it could not go on from
// there, and would panic, now or at its next start. This node needs a later one then.
func (h *history) takes(index uint64) error {
	leads, err := h.leadsOn(index)
	if err == nil && !leads {
		err = errNoWayOn
	}
	return err
}

// offered returns the snapshots that lead to all rows, with the log after them, the newest first.
// To go on after one, Raft must know its last entry: from the log, or because it is the latest.
func (h *history) offered() (offered []*hraft.SnapshotMeta, err error) {
	all, err := h.snaps.List()
	if err != nil {
		return nil, err
	}
	for _, snapshot := range all {
		latest := h.latest.Load()
		known := latest != nil && *latest == place{snapshot.Index, snapshot.Term}
		if !known {
			if known, err = h.logs.hasAll(snapshot.Index, snapshot.Index); err != nil {
				return nil, err
			}
		}
		usable, err1 := h.usable(*snapshot)
		leads, err2 := h.leadsOn(snapshot.Index)
		if err := errors.Join(err1, err2); err != nil {
			return nil, err
		} else if usable && leads && known {
			offered = append(offered, snapshot)
		}
	}
	return offered, nil
}

// end returns the last entry of the log, or that of a snapshot which knows more.
func (h *history) end() (place, error) {
	last, err1 := h.logs.LastIndex()
	all, err2 := h.snaps.List()
	if err := errors.Join(err1, err2); err != nil {
		return place{}, err
	}
	for _, snapshot := range all {
		if snapshot.Index <= last {
			continue
		}
		if usable, err := h.usable(*snapshot); err != nil {
			return place{}, err
		} else if usable {
			return place{snapshot.Index, snapshot.Term}, nil
		}
	}
	var entry hraft.Log
	_, err := h.get(last, &entry)
	return place{last, entry.Term}, err
}

// writes returns the last place where a store can be that has nothing but what the log and
// the snapshots say.
func (h *history) writes() (place, error) {
	snapshot, err1 := h.newest()
	last, err2 := h.logs.LastIndex()
	if err := errors.Join(err1, err2); err != nil {
		return place{}, err
	}
	end := place{snapshot.Index, snapshot.Term}
	for i := last; ; i-- {
		var entry hraft.Log
		if found, err := h.get(i, &entry); err != nil || !found || !placeOf(&entry).after(end) {
			return end, err
		}
		if forStore(&entry) {
			return placeOf(&entry), nil
		}
	}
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
func (h *history) covers(m mark, snapshot hraft.SnapshotMeta) (bool, error) {
	if m.index == snapshot.Index {
		return m.term == snapshot.Term, nil
	}
	if m.mixed { // it can have a part of the snapshot: an earlier version wrote it, or a start that a crash ended
		return false, nil
	}
	var entry hraft.Log
	if m.index > 0 && m.index < snapshot.Index { // otherwise the store can have lost writes
		if found, err := h.get(m.index, &entry); err != nil || !found || !m.is(&entry) {
			return false, err
		}
	}
	for i := m.index + 1; i <= snapshot.Index; i++ {
		if found, err := h.get(i, &entry); err != nil || !found || forStore(&entry) {
			return false, err
		}
	}
	return true, nil
}

// fits says whether the log goes on from a snapshot, or can. If the log has lost its end since,
// and got another one, it does not: the snapshot has writes that are lost.
func (h *history) fits(snapshot hraft.SnapshotMeta) (bool, error) {
	if lost := h.lost.Load(); lost != nil && slices.Contains(*lost, snapshot.ID) {
		return false, nil
	}
	last, err := h.logs.LastIndex()
	if err != nil {
		return false, err
	}
	var entry hraft.Log
	found, err := h.get(min(last, snapshot.Index), &entry)
	switch {
	case err != nil:
		return false, err
	case last < snapshot.Index:
		return entry.Term <= snapshot.Term, nil
	case found:
		return entry.Term == snapshot.Term, nil
	}
	_, err = h.get(last, &entry) // the log begins later. Its terms never go down
	return entry.Term >= snapshot.Term, err
}

// has says whether the log has this very entry.
func (h *history) has(p place) (bool, error) {
	var entry hraft.Log
	found, err := h.get(p.index, &entry)
	return found && entry.Term == p.term, err
}

// corrects returns what to send in place of a request of the leader. If a snapshot ends with the
// entry before the first one that Raft sends, Raft takes the term of that from the snapshot. But
// the snapshot can have writes that are lost, and the log another entry there. A follower that
// has the same snapshot would go on from it, with rows that the others do not have.
func (h *history) corrects(req *hraft.AppendEntriesRequest) *hraft.AppendEntriesRequest {
	latest := h.latest.Load()
	if latest == nil || latest.index == 0 || *latest != (place{req.PrevLogEntry, req.PrevLogTerm}) {
		return req
	}
	var entry hraft.Log
	if found, err := h.get(latest.index, &entry); err != nil || !found || entry.Term == latest.term {
		return req
	}
	right := *req
	right.PrevLogTerm = entry.Term
	return &right
}

// replacedBy is called when the store has a snapshot of the leader, and the log ends before that.
// Raft goes on after the snapshot, and leaves the log as it is. But it is of no use any more, and
// it does harm if its last entries are lost ones: they can be of a later term than the snapshot,
// so after a start they would seem to have replaced it. The same goes for the other snapshots.
func (h *history) replacedBy(snapshot hraft.SnapshotMeta) error {
	first, err1 := h.logs.FirstIndex()
	all, err2 := h.snaps.List()
	if err := errors.Join(err1, err2); err != nil {
		return err
	}
	if first == 0 && len(all) <= 1 && h.least.Load() <= snapshot.Index {
		return nil // a new member of the group
	}
	return h.logs.discard(func(b *pebbledb.Batch) error {
		others := []string{}
		for _, other := range all {
			if other.ID != snapshot.ID {
				others = append(others, other.ID)
			}
		}
		h.lost.Store(&others)
		h.least.Store(min(h.least.Load(), snapshot.Index))
		return errors.Join(b.Set(stableKey(lostSnapshotsKey), []byte(strings.Join(others, " ")), nil),
			b.Set(stableKey(logIDKey), h.id(h.least.Load()), nil))
	})
}

// loses notes that a snapshot has writes that are lost.
func (h *history) loses(id string) error {
	return h.logs.locked(func() error {
		lost := append(slices.Clone(*h.lost.Load()), id)
		h.lost.Store(&lost)
		return h.stable.Set(lostSnapshotsKey, []byte(strings.Join(lost, " ")))
	})
}

// losesBeginning is called before the log loses its entries up to one, with the batch that takes
// them. It returns false if they must stay: Raft has a snapshot instead, but that does not fit.
// Of the others, it notes which do not fit. Without these entries, nobody could tell any more.
func (h *history) losesBeginning(b *pebbledb.Batch, upTo uint64) (bool, error) {
	all, err := h.snaps.List()
	if err != nil {
		return false, err
	}
	has, lost := false, []string{}
	for _, snapshot := range all {
		fits, err := h.fits(*snapshot)
		if err != nil {
			return false, err
		}
		if !fits {
			lost = append(lost, snapshot.ID)
		}
		has = has || fits && snapshot.Index >= upTo
	}
	if !has {
		return false, nil
	}
	h.lost.Store(&lost)
	return true, b.Set(stableKey(lostSnapshotsKey), []byte(strings.Join(lost, " ")), nil)
}

// usable says whether a snapshot leads to all rows, or can.
func (h *history) usable(snapshot hraft.SnapshotMeta) (bool, error) {
	fits, err := h.fits(snapshot)
	return fits && snapshot.Index >= h.least.Load(), err
}

// complete says whether a node that has nothing gets all rows from this one: from the log, or
// from a snapshot if the log does not have the first entry any more. This node can begin again
// with the same.
func (h *history) complete() (bool, error) {
	first, err1 := h.logs.FirstIndex()
	last, err2 := h.logs.LastIndex()
	newest, err3 := h.newest()
	if err := errors.Join(err1, err2, err3); err != nil {
		return false, err
	}
	if first == 1 && h.least.Load() > 0 {
		return false, nil // it would get the entries before that: see trim
	}
	if (first == 1 || newest.ID == "") && h.least.Load() == 0 {
		if whole, err := h.logs.hasAll(1, last); err != nil || whole {
			return whole, err
		}
	}
	offered, err := h.offered()
	return len(offered) > 0, err
}

// alone says whether the group has no other member, so that nobody else has what this one lost.
func (h *history) alone(self hraft.ServerID, snapshot hraft.SnapshotMeta) (bool, error) {
	servers := snapshot.Configuration.Servers
	change, err := h.lastChange(snapshot.Index, math.MaxUint64)
	if change != nil {
		servers = change.Servers
	}
	return len(servers) == 1 && servers[0].ID == self && servers[0].Suffrage == hraft.Voter, err
}

// lastChange returns the last change of the members that the log has after an entry, up to another
// one, or nil.
func (h *history) lastChange(after, upTo uint64) (*members, error) {
	last, err := h.logs.LastIndex()
	if err != nil {
		return nil, err
	}
	var entry hraft.Log
	for i := min(last, upTo); i > after; i-- {
		if found, err := h.get(i, &entry); err != nil || !found {
			return nil, err
		}
		if entry.Type == hraft.LogConfiguration {
			return &members{hraft.DecodeConfiguration(entry.Data), i}, nil
		}
	}
	return nil, nil
}

// members are those of the group, as Raft knows them, and the entry that says so.
type members struct {
	hraft.Configuration
	index uint64
}

// are compares them with others. The first entry of a log can have them in another order on each node.
func (m members) are(others hraft.Configuration) bool {
	byID := func(servers []hraft.Server) []hraft.Server {
		return slices.SortedFunc(slices.Values(servers), func(a, b hraft.Server) int { return cmp.Compare(a.ID, b.ID) })
	}
	return slices.Equal(byID(m.Servers), byID(others.Servers))
}

// agrees says whether the members that Raft goes by are right. It knows each change that it gets, but
// a crash can take one from all others that this node has seen as certain. Then its log gets other
// entries, and Raft does not go back to the members before that: it still goes by those that are
// lost. A start ends that, or a snapshot of the leader.
func (h *history) agrees(m members) (bool, error) {
	var entry hraft.Log
	found, err := h.get(m.index, &entry)
	if err != nil || m.index == 0 {
		return err == nil, err
	}
	if found {
		return entry.Type == hraft.LogConfiguration && m.are(hraft.DecodeConfiguration(entry.Data)), nil
	}
	offered, err := h.offered() // the log begins later
	if err != nil || len(offered) == 0 {
		return err == nil, err
	}
	return offered[0].ConfigurationIndex == m.index && m.are(offered[0].Configuration), nil
}

// keepsMembers returns an error if Raft would forget members of the group with a snapshot of the
// leader: it takes them from there, but the log can know later ones already, and Raft does not look
// at these entries again. This node needs a later snapshot then.
func (h *history) keepsMembers(snapshot place) error {
	var entry hraft.Log
	if found, err := h.get(snapshot.index, &entry); err != nil || found && entry.Term != snapshot.term {
		return err // the log has other entries than the leader
	}
	change, err := h.lastChange(snapshot.index, math.MaxUint64)
	if err == nil && change != nil {
		err = errors.New("raft: the members of the group have changed since this snapshot")
	}
	return err
}

func forStore(entry *hraft.Log) bool { return entry.Type == hraft.LogCommand && len(entry.Data) > 0 }

// resume finds out how far the store has applied the log. It returns false if the store has
// to begin again with the snapshot that Raft begins with, or with the first entry if there is none.
func (f *fsm) resume(self hraft.ServerID) (bool, error) {
	f.lost(0) // the log may have lost its end
	m, err := readMark(f.pebble)
	if err := errors.Join(err, f.history.begins()); err != nil {
		return false, err
	}
	base := f.history.base()
	f.history.latest.Store(&place{base.Index, base.Term})
	known := m.log == f.history.log
	if known || m.log == (logID{}) && m.lacks {
		f.told = m.last()
	} else { // from an earlier version, or from another log: it can have all that this one has
		m = mark{log: f.history.log}
		if m.was, err = f.history.writes(); err != nil {
			return false, err
		}
		m.lacks = m.was != place{}
		m.mixed = m.lacks
		if m.mixed { // it must be on the disk before the log changes: then nobody can tell any more
			if err := f.pebble.Set(storage.AppliedKey, m.encode(), pebbledb.Sync); err != nil {
				return false, err
			}
		}
	}
	if f.last = m; m.lacks {
		f.say("the store can lack rows. It refuses reads until it has the log up to entry %d.", m.last().index)
		f.replacing()
	}
	if !known {
		return false, nil
	}
	snapshot := f.history.base()
	usable := snapshot.ID == ""
	if !usable {
		if usable, err = f.history.usable(snapshot); err != nil {
			return false, err
		}
	}
	if usable {
		if covers, err := f.history.covers(m, snapshot); err != nil || !covers {
			return false, err
		}
	} else if first, err := f.history.logs.FirstIndex(); err != nil {
		return false, err
	} else if m.index+1 < first {
		// Raft takes only the index of this snapshot. But the log does not have all that the
		// store can lack, so the store must begin again with another one.
		f.last = mark{was: m.last(), lacks: true}
		f.replacing()
	}
	f.seen = place{snapshot.Index, snapshot.Term}
	last, err := f.history.logs.LastIndex()
	if err != nil {
		return false, err
	}
	if last = max(last, snapshot.Index); m.index <= last {
		return true, f.settleNow(snapshot.Index)
	}
	if alone, err := f.history.alone(self, snapshot); err != nil || !alone {
		return true, err
	}
	// Only this store has the writes. So the end of the log now stands for what the store
	// has, and that must be on the disk before the log goes on. Who gets the log needs a
	// snapshot, too: see DB.newBase.
	f.say("the log lost the entries after %d. The store has them up to %d, and keeps them.", last, m.index)
	if err := f.history.beginsAt(last + 1); err != nil {
		return false, err
	}
	f.last = mark{log: f.history.log, place: place{snapshot.Index, snapshot.Term}}
	var entry hraft.Log
	if found, err := f.history.get(last, &entry); err != nil {
		return false, err
	} else if found {
		f.last = markOf(f.history.log, &entry)
	}
	f.last.was, f.last.lacks = m.was, m.lacks
	if err := f.pebble.Set(storage.AppliedKey, f.last.encode(), pebbledb.Sync); err != nil {
		return false, err
	}
	return true, f.settleNow(snapshot.Index)
}

// lost tells the store that the log has lost its end. Raft had passed on the entries up to
// passed by then, and does not pass on those that take the place of these.
func (f *fsm) lost(passed uint64) {
	f.passed.Store(passed)
	f.cuts.Add(1)
	f.wake()
}

// wake lets DB.settleLoop look whether the store is in doubt.
func (f *fsm) wake() {
	select {
	case f.doubt <- struct{}{}:
	default:
	}
}

// inDoubt says whether the log lost its end since the store last compared itself with it, or
// the store lacks rows.
func (f *fsm) inDoubt() bool { return f.cuts.Load() != f.settled.Load() || f.partial.Load() }

// needsRows says whether nothing that this node has leads to what the log says. The log can
// change that if it gets another end once more. Otherwise it takes a snapshot of another voter:
// see rows.go. Until then the store refuses reads, and changes no more.
func (f *fsm) needsRows() bool {
	since := f.helpless.Load()
	return since > 0 && since == f.cuts.Load()
}

var errNeedsRows = errors.New("raft: the store waits for the rows of another voter")

// strays returns the last snapshot of the leader if the log has another entry where that ends: it
// has lost entries there, which the leader could not replace, because it does not have the ones
// before them any more. The store has the right rows then, and nothing in the log is for it.
//
// Raft does not know that. It remembers where the log ends, so the old entries cannot go behind its
// back. But when it asks for the entry where the snapshot ends, it gets the one of the snapshot. So
// it takes the next entries of the leader, and makes room for them, and then the whole log goes: see
// raftLogs. If the log ends there, too, Raft does not ask, but takes what it remembers. Then it can
// only go on if the log is right, and this node needs a later snapshot if it is not.
func (f *fsm) strays() *hraft.SnapshotMeta {
	if s := f.strayed.Load(); s != nil && s.since == f.cuts.Load() {
		return &s.after
	}
	return nil
}

type straying struct {
	since uint64 // which of the cuts was the last one then
	after hraft.SnapshotMeta
}

var errStrays = errors.New("raft: the entry is from before the log of the leader")

// asksForRows says whether only a new snapshot of the leader helps this node: because its store
// needs rows, or because Raft cannot take the entries of the leader. That is so if they belong
// before the log, or into a gap: Raft leaves one before a snapshot. It is also so if the store of
// the snapshots drops the one of the leader at once, because it has some with lost entries of a
// later term. Raft has no remedy but to wait until the leader takes its next snapshot, and that
// can be long. The third reason is that Raft goes by the wrong members of the group.
func (f *fsm) asksForRows() bool { return f.mustNotLead() || f.stuck.Load() }

func (f *fsm) mustNotLead() bool { return f.needsRows() || f.misled.Load() }

var errMisled = errors.New("raft: this node goes by a change of the members of the group that the others have lost")

// isLedBy returns an error if these are the wrong members.
func (f *fsm) isLedBy(m members) error {
	agrees, err := f.history.agrees(m)
	if err != nil || agrees {
		return err
	}
	if !f.misled.Swap(true) {
		f.say("a crash took the last change of the members of the group from the others, but this node still goes by it. It asks the leader for a snapshot. A restart helps, too.")
		f.wake()
	}
	return errMisled
}

// isStuck is called when Raft cannot take the entries or the snapshot of the leader.
func (f *fsm) isStuck() {
	if !f.stuck.Swap(true) {
		f.say("this node cannot go on from what the leader sends, because its log does not fit. It asks for a later snapshot.")
	}
}

func (f *fsm) isNotStuck() {
	if f.stuck.Load() && f.stuck.Swap(false) {
		f.say("this node goes on.")
	}
}

// goesOn is called whenever Raft has appended entries from one on: then it is not stuck. If the log
// strayed until now, it is a new one, or it was right: this node leads now, or the leader has the same
// entries. And if the new ones are not later than the last snapshot, that ends with another one than
// the leader has.
func (f *fsm) goesOn(first uint64) {
	f.isNotStuck()
	if latest := f.history.latest.Load(); f.strays() != nil || latest != nil && first <= latest.index {
		f.lost(f.passed.Load())
	}
}

// losesBeginning is that of the history, but a log that strays cannot judge the snapshots.
func (f *fsm) losesBeginning(b *pebbledb.Batch, upTo uint64) (bool, error) {
	if f.strays() != nil {
		return false, nil
	}
	return f.history.losesBeginning(b, upTo)
}

// settle makes the store what the log says before the entry next, after the log lost its
// end or got another one. It returns false if next is not for the store.
func (f *fsm) settle(next *hraft.Log) (bool, error) {
	if f.needsRows() {
		return false, errNeedsRows
	}
	term := next.Term
	if len(next.Data) == 0 && next.Index > f.led {
		term = math.MaxUint64 // this node leads, and does not wait for what its log lost
	}
	if cuts := f.cuts.Load(); cuts != f.settled.Load() { // the log can lose more in the meantime
		passed := f.passed.Load()
		var entry hraft.Log
		if found, err := f.history.get(next.Index, &entry); err != nil || !found || !markOf(f.history.log, next).is(&entry) {
			return false, err // it was waiting here when the log lost it
		}
		if follows, err := f.follow(cuts, next.Index, term, next.Index-1); err != nil || !follows {
			return false, err
		}
		if next.Index >= passed { // so no other entry that the log lost waits here
			f.settled.Store(cuts)
		}
	}
	if term == math.MaxUint64 {
		f.last.was = place{}
	}
	return true, nil
}

// lead tells the store that this node leads, and up to where the log was before that.
func (f *fsm) lead(last uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.led = min(f.led, last)
}

// settleNow is settle if no command comes: there may be none for long. The group has the
// entries up to committed. Raft has passed on some of them, or will do so. But if it had passed on
// more when the log lost its end, it does not pass on what takes their place. The store must get
// that here, and stays in doubt until the log is that long again. The number committed can be from
// before that.
func (f *fsm) settleNow(committed uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cuts := f.cuts.Load()
	if !f.inDoubt() || f.needsRows() || f.strays() != nil {
		return nil
	}
	end, err := f.history.end()
	if err != nil {
		return err
	}
	to, raftHas := end, max(committed, f.passed.Load())
	if raftHas < end.index {
		var entry hraft.Log
		if _, err := f.history.get(raftHas, &entry); err != nil {
			return err
		}
		to = place{raftHas, entry.Term}
	}
	if follows, err := f.follow(cuts, to.index, to.term, to.index); errors.Is(err, errNeedsRows) {
		return nil
	} else if err != nil || !follows || end.index < raftHas {
		return err
	}
	f.settled.Store(cuts)
	return nil
}

// follow makes the store what the log says after the entry to. It returns false if that is
// not certain yet: the entry known, of the given term, is the last one that is known not to
// change, and the others can still send again what this log lost.
func (f *fsm) follow(cuts, known, term, to uint64) (bool, error) {
	last, err1 := f.history.logs.LastIndex()
	first, err2 := f.history.logs.FirstIndex() // later: an empty log can get entries in between
	var entry hraft.Log
	from, has := f.last.index, f.last.writes()
	found, err3 := f.history.get(has.index, &entry)
	if err := errors.Join(err1, err2, err3); err != nil {
		return false, err
	}
	switch {
	case last > 0 && first == 0:
		return false, nil // it has just lost them all
	case found && has.is(&entry):
	case !found && has.index < last && f.last.log == f.history.log && max(from, f.has.index)+1 >= first:
		from = max(from, first-1) // the log begins later, after a snapshot that the store has
	case term > has.term, has.index <= known && (found || f.partial.Load() && has.index <= last):
		var err error
		if from, err = f.restart(cuts, to); err != nil {
			return false, err
		}
	default:
		return false, nil
	}
	missing, err := f.goOn(from, to)
	if err == nil && missing > 0 {
		if first, err = f.history.logs.FirstIndex(); err == nil && first < missing {
			// The log has a gap: this node had a snapshot with more than its log when it began
			// to lead, and Raft went on after that. So the entries before the gap are lost, as
			// soon as one after it is known not to change.
			if found, err := f.history.get(known, &entry); err != nil || !found {
				return false, err
			}
			if from, err = f.restart(cuts, to); err == nil {
				missing, err = f.goOn(from, to)
			}
		}
	}
	if err == nil && missing > 0 {
		err = fmt.Errorf("entry %d: %w", missing, hraft.ErrLogNotFound)
	}
	if err != nil {
		return false, err
	}
	return true, f.loaded()
}

// goOn applies the entries after from up to to. It ends before one that the log does not have,
// and returns its index, or else 0.
func (f *fsm) goOn(from, to uint64) (missing uint64, err error) {
	f.has = place{from, f.last.term}
	var entry hraft.Log
	for i := from + 1; i <= to; i++ {
		if found, err := f.history.get(i, &entry); err != nil || !found {
			return i, err
		}
		f.apply(&entry)
		f.has = placeOf(&entry)
	}
	return 0, nil
}

// restart takes the store back to a state from which the log leads to that after the entry
// to, and returns the last entry of that state.
func (f *fsm) restart(cuts, to uint64) (uint64, error) {
	if f.last.index > 0 {
		f.say("the store has writes up to entry %d that the log lost. It begins again.", f.last.index)
	}
	snapshots, err := f.history.snaps.List() // the newest first
	if err != nil {
		return 0, err
	}
	for _, snapshot := range snapshots {
		usable, err1 := f.history.usable(*snapshot)
		leads, err2 := f.history.logs.hasAll(snapshot.Index+1, to)
		if err := errors.Join(err1, err2); err != nil {
			return 0, err
		} else if !usable || !leads || snapshot.Index > to {
			continue
		}
		_, source, err := f.history.snaps.Open(snapshot.ID)
		if err == nil {
			err = f.load(source, mark{log: f.history.log, place: place{snapshot.Index, snapshot.Term}})
		}
		if err == nil {
			return snapshot.Index, nil
		}
		f.say("snapshot %s: %v", snapshot.ID, err)
	}
	if leads, err := f.history.logs.hasAll(1, to); err != nil {
		return 0, err
	} else if leads && f.history.least.Load() == 0 {
		return 0, f.load(io.NopCloser(bytes.NewReader(emptySnapshot())), mark{log: f.history.log})
	}
	f.say("nothing here leads to what the log says. The store refuses reads until it has the rows of another voter.")
	f.replacing()
	f.last.lacks = true // also after the next start
	f.helpless.Store(cuts)
	return 0, errors.Join(errNeedsRows, f.keepMark())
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
