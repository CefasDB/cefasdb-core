package replication

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/record"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/testutil/random"
)

// The simulation runs the state machines, the logs and the snapshots of some voters in one
// goroutine, under a small Raft that does what hashicorp/raft 1.7.3 does. A seed decides what
// comes next. So a state machine can be far behind its log, or wait in the middle of
// something while Raft goes on, and a crash comes at any moment. It takes any number of the
// last batches from each store, except those that waited for the disk.
//
// The simulation knows every entry that there ever was, so it knows which rows are right:
//   - A reader sees the rows after some entry, never a mixture, and never goes back behind
//     what the group still has.
//   - A store that is not in doubt has what its log says.
//   - A leader has the right rows after its first barrier.
//   - In the end all are the same.
//   - Raft never forgets a change of the members of the group. It can go by one that a crash took
//     from the others, until it starts again.
//   - With Config.QuorumSync, the group keeps each entry that a majority once had.

type simEntry struct {
	parent  place
	n       uint64 // the value that it writes; 0 if it has no effect
	members string // which change of the members of the group it is
}

// changeOf says which change made these the members of the group. They stay the same, so it is the
// address of the first one that says so.
func changeOf(members hraft.Configuration) string {
	if len(members.Servers) == 0 {
		return ""
	}
	return string(members.Servers[0].Address)
}

type simulation struct {
	rng        *rand.Rand
	nodes      []*simNode
	trailing   uint64
	quorumSync bool
	safe       []place // with quorumSync, what a majority has

	tree   map[place]simEntry
	byN    map[uint64]place
	states map[place]map[string]uint64 // see state
	alias  map[place]place             // the only voter keeps more than its log: what its last entry stands for
	kept   map[place]place             // see keep

	n, clock  uint64
	terms     uint64 // the last one
	changes   int    // of the members
	restarted bool   // all nodes, after the last crash
	snapshots int
	inHook    bool

	trace  []string
	failed string
	limit  string // the run met a limit of the library
	stats  map[string]int
}

func (s *simulation) logf(format string, args ...any) {
	s.trace = append(s.trace, fmt.Sprintf(format, args...))
}

func (s *simulation) fail(format string, args ...any) {
	if s.failed == "" {
		s.failed = fmt.Sprintf(format, args...)
		s.logf("FAIL %s", s.failed)
	}
}

func (s *simulation) over() bool { return s.failed != "" || s.limit != "" }

func must(errs ...error) {
	if err := errors.Join(errs...); err != nil {
		panic(err)
	}
}

// state returns the rows after an entry.
func (s *simulation) state(p place) map[string]uint64 {
	if p == (place{}) {
		return map[string]uint64{}
	}
	if rows, ok := s.states[p]; ok {
		return rows
	}
	e, ok := s.tree[p]
	if !ok {
		panic(fmt.Sprintf("no entry %v", p))
	}
	rows := s.state(e.parent)
	if e.n != 0 {
		rows = maps.Clone(rows)
		rows[fmt.Sprintf("row/%d", p.index%4)] = e.n
		rows[fmt.Sprintf("only/%d", e.n)] = e.n
	}
	s.states[p] = rows
	return rows
}

// stateOf returns after which entry the rows are these.
func (s *simulation) stateOf(rows map[string]uint64) (place, bool) {
	for p, base := range s.kept {
		if maps.Equal(s.states[base], rows) {
			return p, true
		}
	}
	var last place
	for key, n := range rows {
		if strings.HasPrefix(key, "only/") {
			if p, ok := s.byN[n]; !ok {
				return last, false
			} else if p.after(last) {
				last = p
			}
		}
	}
	return last, maps.Equal(s.state(last), rows)
}

// at returns the entry that the last one of a log stands for.
func (s *simulation) at(p place) place {
	if to, ok := s.alias[p]; ok {
		return to
	}
	return p
}

// keep makes rows those after an entry, because no voter had the right ones.
func (s *simulation) keep(p place, rows map[string]uint64) {
	base := place{index: 1<<40 + uint64(len(s.kept))}
	s.tree[p], s.tree[base], s.kept[p] = simEntry{parent: base}, simEntry{}, base
	states := map[place]map[string]uint64{base: rows}
	for _, base := range s.kept {
		if rows, ok := s.states[base]; ok {
			states[base] = rows
		}
	}
	s.states = states
	s.stats["no voter had the rows"]++
}

// A simDisk is a store that can lose its last batches.
type simDisk struct {
	db      *pebbledb.DB
	fs      *simFS
	batches [][]byte // while it is closed
	durable int      // how many of them waited for the disk
}

// simFS knows how much of the write-ahead log is on the disk.
type simFS struct {
	*vfs.MemFS
	wal *simWAL
}

const simWALName = "store/000002.log"

func (fs *simFS) Create(name string) (vfs.File, error) {
	file, err := fs.MemFS.Create(name)
	if name == simWALName {
		fs.wal = &simWAL{File: file}
		return fs.wal, err
	}
	return file, err
}

type simWAL struct {
	vfs.File
	size, durable int64
	closing       atomic.Bool
}

func (f *simWAL) Write(p []byte) (int, error) {
	n, err := f.File.Write(p)
	f.size += int64(n)
	return n, err
}

func (f *simWAL) Sync() error {
	if !f.closing.Load() {
		f.durable = f.size
	}
	return f.File.Sync()
}

func (f *simWAL) SyncData() error { return f.Sync() }

func (d *simDisk) open() {
	d.fs = &simFS{MemFS: vfs.NewMem()}
	var err error
	d.db, err = pebbledb.Open("store", &pebbledb.Options{FS: d.fs, DisableAutomaticCompactions: true, MemTableSize: 1 << 20, Logger: simQuiet{}})
	must(err)
	for i, repr := range d.batches {
		sync := pebbledb.NoSync
		if i == len(d.batches)-1 {
			sync = pebbledb.Sync
		}
		b := d.db.NewBatch()
		must(b.SetRepr(bytes.Clone(repr)), b.Commit(sync), b.Close())
	}
}

type simQuiet struct{}

func (simQuiet) Infof(string, ...any)           {}
func (simQuiet) Errorf(string, ...any)          {}
func (simQuiet) Fatalf(format string, a ...any) { panic(fmt.Sprintf(format, a...)) }

func (d *simDisk) close() {
	d.fs.wal.closing.Store(true)
	must(d.db.Close())
	if _, err := d.fs.Stat("store/000004.log"); err == nil {
		panic("the store has a second WAL")
	}
	file, err := d.fs.Open(simWALName)
	must(err)
	defer file.Close()
	d.db, d.batches, d.durable = nil, nil, 0
	for from := record.NewReader(file, 2); ; {
		next, err := from.Next()
		if errors.Is(err, io.EOF) {
			return
		}
		must(err)
		repr, err := io.ReadAll(next)
		must(err)
		if d.batches = append(d.batches, repr); from.Offset() <= d.fs.wal.durable {
			d.durable++
		}
	}
}

// crash takes some of the last batches, as how says, or by chance.
func (d *simDisk) crash(rng *rand.Rand, how int) string {
	d.close()
	all, durable := len(d.batches), d.durable
	left := all
	if how == byChance {
		how = rng.IntN(5)
	}
	switch how {
	case keepsAll:
	case keepsDurable:
		left = durable
	case 2:
		left = max(durable, all-rng.IntN(4))
	default:
		left = durable + rng.IntN(all-durable+1)
	}
	d.batches = d.batches[:left]
	return fmt.Sprintf("%d of %d..%d", left, durable, all)
}

const (
	keepsAll = iota
	keepsDurable
	byChance = -1
)

type simNode struct {
	*simulation
	id   int
	up   bool
	data simDisk
	log  simDisk

	snaps    *testSnapshots
	offered  offeredSnapshots
	raftLogs raftLogs

	fsm    *fsm
	logs   *logStore
	stable *stableStore
	said   bytes.Buffer
	oldest bool // the next start is that of a new version after an old one

	// Raft
	term, commit, applied uint64
	last, snapshot        place // the end of the log, and of the last snapshot
	blocked               bool  // it waits for the state machine
	queue                 []simItem
	label                 place // the last entry that the state machine got
	pending               *simSnapshot
	members, committed    members // the last ones, and the last that are certain

	// Raft, on a leader
	leader      bool
	begin       uint64 // the first entry of its term
	next, match []uint64
	inflight    []uint64
	heard       map[int]heard
	refused     map[int]uint64
	helps       *simHelp
	gave        *rowsGiven
	ends        uint64 // see base

	// DB.settleLoop
	settles, hasRead bool
	raftHas          uint64

	loading bool
	needed  bool
	visible []simSeen   // what readers saw
	earlier [][]simSeen // in the lives before
}

// simItem waits for the state machine: an entry, or a snapshot.
type simItem struct {
	log     *hraft.Log
	restore string
	from    *simNode // the leader, if its Raft has sent the snapshot
	term    uint64
}

type simSnapshot struct {
	rows  hraft.FSMSnapshot
	label place
}

// simSink is where a node writes a snapshot of its own.
type simSink struct {
	bytes.Buffer
	node    *simNode
	label   place
	members members
	meta    *hraft.SnapshotMeta
}

func (s *simSink) ID() string    { return s.meta.ID }
func (s *simSink) Cancel() error { return nil }
func (s *simSink) Close() error {
	s.node.hook()
	s.meta = s.node.keepSnapshot(s.label, s.members, s.Bytes())
	s.node.hook()
	return nil
}

// simHelp is what DB.sendRows does.
type simHelp struct {
	to       *simNode
	barrier  uint64
	snapshot *hraft.SnapshotMeta
}

// simSeen is what a reader saw, and up to where the store had the log then.
type simSeen struct{ place, claim place }

func (n *simNode) name() hraft.ServerID { return hraft.ServerID(fmt.Sprintf("n%d", n.id+1)) }

func (n *simNode) logf(format string, args ...any) {
	n.simulation.logf("%s %s", n.name(), fmt.Sprintf(format, args...))
}

func (s *simulation) configuration() hraft.Configuration {
	var voters []hraft.ServerID
	for _, n := range s.nodes {
		voters = append(voters, n.name())
	}
	return configurationOf(voters...)
}

// learns lets Raft look at new entries of its log.
func (n *simNode) learns(entries ...*hraft.Log) {
	for _, e := range entries {
		if e.Type == hraft.LogConfiguration {
			n.committed, n.members = n.members, members{hraft.DecodeConfiguration(e.Data), e.Index}
		}
	}
}

func (n *simNode) certain() {
	if n.members.index <= n.commit {
		n.committed = n.members
	}
}

// change is one of the members of the group. There is only one at a time.
func (n *simNode) change() {
	if n.members.index != n.committed.index || n.commit < n.begin {
		return
	}
	n.changes++
	next := n.configuration()
	next.Servers[0].Address = hraft.ServerAddress(fmt.Sprintf("change %d", n.changes))
	n.append(hraft.LogConfiguration, hraft.EncodeConfiguration(next), nil, 0)
	n.members = members{next, n.last.index}
	n.stats["changes of the members"]++
}

func (n *simNode) StoreReplacing() {
	if !n.loading {
		n.stats["stores that lack rows"]++
	}
	n.loading = true
}

func (n *simNode) StoreReplaced() error {
	n.loading = false
	n.stats["replaced"]++
	return nil
}

func (n *simNode) ApplyCommittedBatch(repr, applied []byte) error {
	n.read("before a batch")
	n.hook()
	b := n.data.db.NewBatch()
	defer b.Close()
	must(b.SetRepr(bytes.Clone(repr)), b.Set(storage.AppliedKey, applied, nil), b.Commit(pebbledb.NoSync))
	n.read("after a batch")
	return nil
}

func simContents(db pebbledb.Reader) map[string]uint64 {
	it, err := db.NewIter(&pebbledb.IterOptions{LowerBound: []byte(testRows), UpperBound: []byte("cefas/test0")})
	must(err)
	all := map[string]uint64{}
	for ok := it.First(); ok; ok = it.Next() {
		all[strings.TrimPrefix(string(it.Key()), testRows)] = binary.BigEndian.Uint64(it.Value())
	}
	must(it.Error(), it.Close())
	return all
}

// read notes what a reader sees now.
func (n *simNode) read(when string) {
	if n.loading {
		n.stats["reads refused"]++
		return
	}
	n.stats["reads"]++
	rows := simContents(n.data.db)
	p, ok := n.stateOf(rows)
	if !ok {
		n.fail("%s %s: a reader sees %v, which never was a state: the one after %v is %v", n.name(), when, rows, p, n.state(p))
		return
	}
	seen := simSeen{p, n.fsm.has}
	if last := n.fsm.last.last(); last.after(seen.claim) {
		seen.claim = last
	}
	if len(n.visible) == 0 || n.visible[len(n.visible)-1] != seen {
		if len(n.visible) == 0 || n.visible[len(n.visible)-1].place != p {
			n.logf("shows %v %s", p, when)
		}
		n.visible = append(n.visible, seen)
	}
}

// check compares a store that is not in doubt with its log, and then reads it.
func (n *simNode) check(when string) {
	n.noteNeed()
	n.read(when)
	if latest := *n.fsm.history.latest.Load(); !n.blocked && latest != n.snapshot {
		n.fail("%s %s: the last snapshot is %v, but the store thinks %v", n.name(), when, n.snapshot, latest)
	}
	if n.fsm.inDoubt() || n.over() {
		return
	}
	if _, ok := n.tree[n.fsm.has]; !ok {
		return
	}
	if rows, want := simContents(n.data.db), n.state(n.at(n.fsm.has)); !maps.Equal(rows, want) {
		n.fail("%s %s: the store has %v, but the log up to %v says %v", n.name(), when, rows, n.fsm.has, want)
	}
}

// simLogs lets Raft do something whenever the state machine reads the log.
type simLogs struct {
	*logStore
	n *simNode
}

func (l simLogs) GetLog(index uint64, out *hraft.Log) error {
	l.n.hook()
	return l.logStore.GetLog(index, out)
}

func (l simLogs) LastIndex() (uint64, error) {
	l.n.hook()
	return l.logStore.LastIndex()
}

func (l simLogs) FirstIndex() (uint64, error) {
	l.n.hook()
	return l.logStore.FirstIndex()
}

func (l simLogs) hasAll(from, to uint64) (bool, error) {
	l.n.hook()
	return l.logStore.hasAll(from, to)
}

// hook does what the other goroutines of a node can do while its state machine works.
func (n *simNode) hook() {
	if n.inHook || !n.up || n.rng.IntN(12) != 0 {
		return
	}
	n.inHook = true
	defer func() { n.inHook = false }()
	for range 1 + n.rng.IntN(3) {
		if l := n.someLeader(); l != nil && l != n {
			l.replicate(n, 4)
		}
	}
	if n.rng.IntN(4) == 0 {
		n.trim()
	}
}

func (n *simNode) store(entries ...*hraft.Log) {
	must(n.raftLogs.StoreLogs(entries))
	n.last = placeOf(entries[len(entries)-1])
}

func (n *simNode) setTerm(term uint64) {
	must(n.stable.SetUint64([]byte("CurrentTerm"), term))
	n.term, n.leader, n.helps, n.ends, n.terms = term, false, nil, 0, max(n.terms, term)
}

func (n *simNode) vote(candidate *simNode) {
	must(n.stable.SetUint64([]byte("LastVoteTerm"), n.term), n.stable.Set([]byte("LastVoteCand"), []byte(candidate.name())))
}

// end is what a voter compares with the log of a candidate.
func (n *simNode) end() place {
	if n.last.index >= n.snapshot.index {
		return n.last
	}
	return n.snapshot
}

func (n *simNode) compact(snapshot uint64) {
	first, err := n.logs.FirstIndex()
	must(err)
	if n.last.index <= n.trailing {
		return
	}
	if last := min(snapshot, n.last.index-n.trailing); first <= last {
		n.logf("compacts its log: %d..%d", first, last)
		must(n.logs.DeleteRange(first, last))
	}
}

// start does what Open and NewRaft do.
func (n *simNode) start() {
	n.data.open()
	n.log.open()
	if n.oldest {
		must(n.data.db.Delete(storage.AppliedKey, pebbledb.NoSync), n.log.db.Delete(stableKey(logIDKey), pebbledb.NoSync))
		n.stats["upgrades"]++
	}
	lost := n.leastOnDisk()
	*n = simNode{simulation: n.simulation, id: n.id, up: true, data: n.data, log: n.log, snaps: n.snaps, settles: true, earlier: append(n.earlier, n.visible)}
	if lost != (place{}) {
		n.visible = []simSeen{{lost, lost}} // the store on the disk was there
	}
	hooked := n.inHook
	n.inHook = true
	defer func() { n.inHook = hooked }()

	n.logs, n.stable = newRaftStores(n.log.db, n.quorumSync)
	n.fsm = newFSM(n.data.db, n)
	n.fsm.out = &n.said
	mark, err1 := readMark(n.data.db)
	var err2, err3 error
	n.fsm.history, err2 = openHistory(simLogs{n.logs, n}, n.stable, snapshotStore{n.snaps}, n.data.db)
	n.logs.begins = func(b *pebbledb.Batch, upTo uint64) (bool, error) {
		hooked := n.inHook
		n.inHook = true // the others wait for the log
		defer func() { n.inHook = hooked }()
		return n.fsm.losesBeginning(b, upTo)
	}
	n.logs.cut = func() { n.fsm.lost(n.applied) }
	goesOn, err := n.fsm.resume(n.name())
	n.term, err3 = n.stable.GetUint64([]byte("CurrentTerm"))
	must(err1, err2, err, err3)
	var last hraft.Log
	index, err := n.logs.LastIndex()
	must(err)
	if index > 0 {
		must(n.logs.GetLog(index, &last))
		n.last = placeOf(&last)
	}
	if strings.Contains(n.said.String(), "keeps them") {
		n.alias[n.last] = mark.place
		if base := n.fsm.history.base(); base.Index > n.last.index {
			n.alias[place{base.Index, base.Term}] = mark.place
		}
		n.stats["the only voter keeps more"]++
	}
	n.logf("starts: log ..%v, least %d, mark %v was %v lacks %v, snapshots %s, goes on %v, term %d", n.last, n.fsm.history.least.Load(), mark.place, mark.was, mark.lacks, n.snapshots_(), goesOn, n.term)
	n.offered = offeredSnapshots{n.fsm.history.snaps, n.fsm}
	offered, err := n.offered.List()
	must(err)
	for _, base := range offered {
		if !goesOn {
			n.read("before it loads a snapshot")
			_, source, err := n.offered.Open(base.ID)
			must(err, n.fsm.Restore(source))
			n.label = place{base.Index, base.Term}
		}
		n.applied, n.snapshot = base.Index, place{base.Index, base.Term}
		n.members = members{base.Configuration, base.ConfigurationIndex}
		if base.Index != n.snaps.metas[0].Index {
			n.stats["the newest snapshot is of no use"]++
		}
		break
	}
	if len(offered) == 0 && len(n.snaps.metas) > 0 {
		n.stats["the newest snapshot is of no use"]++
	}
	n.fsm.history.begun.Store(true)
	n.raftLogs = raftLogs{n.logs, n.fsm, func() bool { return !n.leader }}
	n.committed = n.members
	for i := n.snapshot.index + 1; i <= n.last.index; i++ {
		var e hraft.Log
		if err := n.logs.GetLog(i, &e); err != nil {
			n.fail("%s cannot start: entry %d: %v", n.name(), i, err)
			return
		}
		n.learns(&e)
	}
	n.check("after the start")
}

// leastOnDisk returns the last state that readers could see with what is on the disk.
func (n *simNode) leastOnDisk() (last place) {
	for _, repr := range n.data.batches {
		for from, _ := pebbledb.ReadBatch(repr); ; {
			kind, key, value, ok, err := from.Next()
			must(err)
			if !ok {
				break
			}
			if kind != pebbledb.InternalKeyKindSet || !bytes.Equal(key, storage.AppliedKey) {
				continue
			}
			if m, err := decodeMark(value); err != nil {
				panic(err)
			} else if !m.lacks && m.last().after(last) {
				last = m.last()
			}
		}
	}
	return last
}

func (n *simNode) snapshots_() string {
	var all []string
	for _, meta := range n.snaps.metas {
		all = append(all, fmt.Sprintf("{%d %d}", meta.Index, meta.Term))
	}
	return strings.Join(all, " ")
}

func (n *simNode) down() {
	if n.pending != nil {
		n.pending.rows.Release()
	}
	n.up, n.leader, n.blocked, n.queue, n.pending, n.helps = false, false, false, nil, nil, nil
}

func (n *simNode) stop() {
	n.down()
	n.data.close()
	n.log.close()
}

func (n *simNode) crash(store, log int) {
	n.down()
	n.logf("crashes: store %s, log %s", n.data.crash(n.rng, store), n.log.crash(n.rng, log))
	n.stats["crashes"]++
}

// replaceDisk takes everything from a node. It does not take part in elections that it could
// have voted in before: Raft would not stand that.
func (n *simNode) replaceDisk() {
	n.logf("gets a new disk")
	n.visible, n.earlier = nil, nil
	n.snaps = &testSnapshots{raw: map[string][]byte{}}
	n.data.batches = nil
	n.bootstrap()
	n.log.open()
	stable := newStableStore(n.log.db, pebbledb.NoSync)
	must(stable.SetUint64([]byte("CurrentTerm"), n.terms), stable.SetUint64([]byte("LastVoteTerm"), n.terms))
	n.log.close()
	n.stats["new disks"]++
}

// bootstrap leaves only the first entry in the log, which says who the voters are.
func (n *simNode) bootstrap() {
	n.log.batches = nil
	n.log.open()
	first := &hraft.Log{Index: 1, Term: 1, Type: hraft.LogConfiguration, Data: hraft.EncodeConfiguration(n.configuration())}
	n.tree[placeOf(first)] = simEntry{members: changeOf(n.configuration())}
	logs, stable := newRaftStores(n.log.db, false)
	must(stable.SetUint64([]byte("CurrentTerm"), 1), logs.StoreLog(first))
	n.log.close()
}

func (s *simulation) someLeader() *simNode {
	var all []*simNode
	for _, n := range s.nodes {
		if n.up && n.leader && !n.blocked {
			all = append(all, n)
		}
	}
	if len(all) == 0 {
		return nil
	}
	return all[s.rng.IntN(len(all))]
}

func (n *simNode) elect(reach func(*simNode) bool) bool {
	if !n.up || n.blocked || n.leader {
		return false
	}
	n.setTerm(n.term + 1)
	n.vote(n)
	end, votes := n.end(), 1
	for _, v := range n.nodes {
		if v == n || !v.up || v.blocked || !reach(v) || n.term < v.term {
			continue
		}
		if n.term > v.term {
			v.setTerm(n.term)
		}
		voted, err := v.stable.GetUint64([]byte("LastVoteTerm"))
		must(err)
		if voted == n.term || v.end().after(end) {
			continue
		}
		v.vote(n)
		votes++
	}
	if 2*votes <= len(n.nodes) {
		n.logf("gets %d votes in term %d", votes, n.term)
		return false
	}
	n.logf("leads in term %d after %v", n.term, end)
	n.leader, n.begin, n.inflight, n.heard, n.refused, n.gave = true, end.index+1, nil, map[int]heard{}, map[int]uint64{}, new(rowsGiven)
	n.next, n.match = make([]uint64, len(n.nodes)), make([]uint64, len(n.nodes))
	for i := range n.next {
		n.next[i] = n.begin
	}
	n.append(hraft.LogNoop, nil, nil, 0)
	n.stats["leaders"]++
	return true
}

func (n *simNode) append(kind hraft.LogType, data, extensions []byte, value uint64) {
	parent := n.end()
	n.clock++
	e := &hraft.Log{Index: parent.index + 1, Term: n.term, Type: kind, Data: data, Extensions: extensions, AppendedAt: time.Unix(0, int64(n.clock))}
	if _, ok := n.tree[placeOf(e)]; ok {
		panic(fmt.Sprintf("two entries %v", placeOf(e)))
	}
	entry := simEntry{parent: n.at(parent), n: value}
	if kind == hraft.LogConfiguration {
		entry.members = changeOf(hraft.DecodeConfiguration(data))
	}
	n.tree[placeOf(e)] = entry
	if value != 0 {
		n.byN[value] = placeOf(e)
	}
	n.store(e)
	n.inflight = append(n.inflight, e.Index)
	n.logf("appends %v type %d value %d", placeOf(e), kind, value)
	n.matched(n, e.Index)
}

func (n *simNode) command() ([]byte, uint64) {
	n.n++
	b := n.data.db.NewBatch()
	defer b.Close()
	raw := binary.BigEndian.AppendUint64(nil, n.n)
	must(b.Set(fmt.Appendf(nil, "%srow/%d", testRows, (n.end().index+1)%4), raw, nil), b.Set(fmt.Appendf(nil, "%sonly/%d", testRows, n.n), raw, nil))
	return bytes.Clone(b.Repr()), n.n
}

// barrier does one step of DB.Barrier.
func (n *simNode) barrier() {
	if !n.fsm.inDoubt() {
		n.append(hraft.LogBarrier, nil, nil, 0)
		return
	}
	if last := n.end().index; last >= n.applied {
		n.fsm.lead(last)
		if n.rng.IntN(20) == 0 {
			return // it does not lead any more when it wants to append
		}
	}
	n.append(hraft.LogCommand, nil, nil, 0)
}

// write is a client that writes to a leader, or reads from it.
func (n *simNode) write() {
	if n.fsm.inDoubt() {
		n.barrier()
		return
	}
	data, value := n.command()
	switch n.rng.IntN(12) {
	case 0:
		n.barrier()
	case 1:
		n.append(hraft.LogCommand, data, inTerm(n.term), value)
	case 2:
		n.append(hraft.LogCommand, data, inTerm(n.term-1), 0)
	case 3:
		n.change()
	default:
		n.append(hraft.LogCommand, data, nil, value)
	}
}

// matched notes on a leader up to where a node has its log.
func (n *simNode) matched(f *simNode, index uint64) {
	if index <= n.match[f.id] {
		return
	}
	n.match[f.id] = index
	quorum := slices.Sorted(slices.Values(n.match))[(len(n.match)-1)/2]
	if quorum <= n.commit || quorum < n.begin {
		return
	}
	n.commit = quorum
	if n.quorumSync {
		n.safe = append(n.safe, place{quorum, n.term})
	}
	n.certain()
	last := uint64(0)
	for len(n.inflight) > 0 && n.inflight[0] <= quorum {
		last, n.inflight = n.inflight[0], n.inflight[1:]
	}
	n.passOn(last)
}

// passOn gives entries to the state machine.
func (n *simNode) passOn(to uint64) {
	for n.applied < to {
		e := new(hraft.Log)
		if err := n.logs.GetLog(n.applied+1, e); err != nil {
			n.fail("Raft panics on %s: entry %d: %v", n.name(), n.applied+1, err)
			return
		}
		if e.Type == hraft.LogCommand || e.Type == hraft.LogBarrier {
			n.queue = append(n.queue, simItem{log: e})
		}
		n.applied++
	}
}

// meets compares the terms of a leader and another node, and says whether it still leads.
func (n *simNode) meets(f *simNode) bool {
	if n.term < f.term {
		n.logf("leads no more: %s is in term %d", f.name(), f.term)
		n.setTerm(f.term)
		return false
	}
	if n.term > f.term {
		f.setTerm(n.term)
	}
	return true
}

// replicate sends some entries, or a snapshot.
func (n *simNode) replicate(f *simNode, most uint64) {
	if !n.up || !n.leader || n.blocked || !f.up || f.blocked || n == f {
		return
	}
	next, missing := n.next[f.id], false
	var prev place
	switch {
	case next == 1:
	case next-1 == n.snapshot.index:
		prev = n.snapshot
	default:
		var e hraft.Log
		missing = n.logs.GetLog(next-1, &e) != nil
		prev = placeOf(&e)
	}
	var entries []*hraft.Log
	to := min(next+most-1, n.last.index)
	for i := next; i <= to && !missing; i++ {
		e := new(hraft.Log)
		missing = n.logs.GetLog(i, e) != nil
		entries = append(entries, e)
	}
	if missing {
		all, err := n.offered.List()
		must(err)
		if len(all) == 0 {
			n.stats["no snapshot to send"]++
		} else if n.meets(f) {
			n.install(f, all[0], n)
		}
		return
	}
	if !n.meets(f) {
		return
	}
	if len(entries) > 0 && next > n.begin && n.rng.IntN(50) == 0 { // they came after Raft had looked how many there are
		entries, to = nil, next-1
	}
	req := n.fsm.history.corrects(&hraft.AppendEntriesRequest{Term: n.term, PrevLogEntry: prev.index, PrevLogTerm: prev.term, Entries: entries, LeaderCommitIndex: max(n.commit, 1)})
	if req.PrevLogTerm != prev.term {
		n.stats["the last snapshot of the leader has lost writes"]++
	}
	if req = n.gave.after(f.name(), req); req.PrevLogEntry != prev.index {
		n.stats["a follower gets only what its rows do not have"]++
	}
	if !f.takes(req) {
		n.gave.refused(f.name(), req)
		n.refused[f.id] = req.PrevLogEntry
		n.next[f.id] = max(min(next-1, f.end().index+1), 1)
		return
	}
	delete(n.refused, f.id)
	if to >= next {
		n.next[f.id] = to + 1
		n.matched(f, to)
	}
}

// takes is what a follower does with the entries of a leader.
func (f *simNode) takes(req *hraft.AppendEntriesRequest) bool {
	refuse := func(why string) bool {
		f.logf("refuses entries after {%d %d}: %s", req.PrevLogEntry, req.PrevLogTerm, why)
		return false
	}
	if req.PrevLogEntry > 0 {
		term := f.end().term
		if req.PrevLogEntry != f.end().index {
			var e hraft.Log
			if err := f.raftLogs.GetLog(req.PrevLogEntry, &e); err != nil {
				return refuse("not found")
			}
			term = e.Term
		}
		if term != req.PrevLogTerm {
			return refuse("another term")
		}
	}
	entries := req.Entries
	for len(entries) > 0 && entries[0].Index <= f.last.index {
		var own hraft.Log
		if err := f.raftLogs.GetLog(entries[0].Index, &own); err != nil {
			return refuse("it lacks them, but has later ones")
		}
		if own.Term != entries[0].Term {
			f.logf("cuts its log: %d..%d", own.Index, f.last.index)
			if f.fsm.strays() != nil {
				f.stats["goes on after the snapshot of the leader, without its log"]++
			}
			must(f.raftLogs.DeleteRange(own.Index, f.last.index))
			if own.Index <= f.members.index {
				f.members = f.committed
			}
			f.stats["cuts"]++
			break
		}
		entries = entries[1:]
	}
	if len(entries) > 0 {
		f.store(entries...)
		f.learns(entries...)
	}
	if req.LeaderCommitIndex > f.commit {
		f.commit = min(req.LeaderCommitIndex, f.end().index)
		f.certain()
		f.passOn(f.commit)
	}
	f.logf("has the log up to %v, commit %d, applied %d", f.end(), f.commit, f.applied)
	return true
}

// install sends a snapshot. raft is the leader if that is what its Raft does.
func (n *simNode) install(f *simNode, meta *hraft.SnapshotMeta, raft *simNode) bool {
	f.blocked = true // it takes nothing else meanwhile
	if _, err := f.offered.Create(meta.Version, meta.Index, meta.Term, meta.Configuration, 1, nil); err != nil {
		f.blocked = false
		f.logf("refuses the snapshot {%d %d} of %s: %v", meta.Index, meta.Term, n.name(), err)
		f.stats["a follower refuses a snapshot"]++
		return false
	}
	f.logf("gets the snapshot {%d %d} of %s", meta.Index, meta.Term, n.name())
	id := f.keepSnapshot(place{meta.Index, meta.Term}, members{meta.Configuration, meta.ConfigurationIndex}, n.snaps.raw[meta.ID]).ID
	f.queue = append(f.queue, simItem{restore: id, from: raft, term: n.term})
	f.stats["installed snapshots"]++
	return true
}

func (n *simNode) keepSnapshot(label place, members members, raw []byte) *hraft.SnapshotMeta {
	n.simulation.snapshots++
	meta := &hraft.SnapshotMeta{Version: hraft.SnapshotVersionMax, ID: fmt.Sprintf("%08d-%08d-%08d", label.term, label.index, n.simulation.snapshots),
		Index: label.index, Term: label.term, Configuration: members.Configuration, ConfigurationIndex: members.index, Size: int64(len(raw))}
	n.snaps.raw[meta.ID] = raw
	all := append([]*hraft.SnapshotMeta{meta}, n.snaps.metas...)
	slices.SortFunc(all, func(a, b *hraft.SnapshotMeta) int { return strings.Compare(b.ID, a.ID) })
	n.snaps.metas = all[:min(3, len(all))]
	return meta
}

// step does what the goroutine of the state machine does with the next entry or snapshot.
func (n *simNode) step() bool {
	if !n.up || len(n.queue) == 0 {
		return false
	}
	item := n.queue[0]
	n.queue = n.queue[1:]
	if item.log == nil {
		meta, source, err := n.offered.Open(item.restore)
		if err != nil {
			if n.stats["a follower drops the snapshot of the leader"]++; item.from == nil {
				n.fail("%s drops the rows that it asked for: %v", n.name(), err)
			}
		}
		if err == nil && len(n.nodes) > 1 && n.rng.IntN(20) == 0 {
			source = openSnapshot{io.NopCloser(io.LimitReader(source, n.rng.Int64N(meta.Size+100))), meta}
			n.stats["broken snapshots"]++
		}
		if err == nil {
			err = n.fsm.Restore(source)
		}
		if n.fsm.strays() != nil {
			n.stats["the log strays after a snapshot"]++
		}
		n.blocked = false
		if err != nil {
			n.logf("does not get the snapshot: %v", err)
			return true
		}
		n.label = place{meta.Index, meta.Term}
		n.applied, n.snapshot = meta.Index, n.label
		n.members = members{meta.Configuration, meta.ConfigurationIndex}
		n.committed = n.members
		n.check("after a snapshot")
		n.compact(meta.Index)
		if l := item.from; l != nil && l.up && l.leader && l.term == item.term {
			l.next[n.id] = meta.Index + 1
			l.matched(n, meta.Index)
		}
		return true
	}
	e := placeOf(item.log)
	if n.label = e; item.log.Type != hraft.LogCommand {
		return true
	}
	err, _ := n.fsm.Apply(item.log).(error)
	if err != nil && !errors.Is(err, ErrTermChanged) {
		n.logf("does not apply %v: %v", e, err)
		n.stats["entries refused"]++
	}
	n.check(fmt.Sprintf("after entry %v", e))
	if n.leader && e.term == n.term && len(item.log.Data) == 0 && err == nil && !n.over() {
		// A client waits for this, and reads or writes next.
		last := e
		for p := range n.kept {
			if p.term == e.term && p.after(last) {
				last = p // the leader has kept its rows while this waited
			}
		}
		if rows, want := simContents(n.data.db), n.state(last); n.loading || !maps.Equal(rows, want) {
			n.fail("%s leads, and has %v (loading %v) after its barrier %v, want %v", n.name(), rows, n.loading, e, want)
		}
		n.stats["barriers"]++
	}
	return true
}

// loop does one step of DB.settleLoop.
func (n *simNode) loop() {
	if !n.up {
		return
	}
	if !n.settles {
		select {
		case <-n.fsm.doubt:
			n.settles = true
		default:
		}
		return
	}
	if !n.hasRead {
		if n.settles = n.fsm.inDoubt() || n.fsm.misled.Load() && n.leader; n.settles {
			n.raftHas, n.hasRead = max(n.commit, n.applied), true
		}
		return
	}
	n.hasRead = false
	err := n.fsm.settleNow(n.raftHas)
	if n.fsm.mustNotLead() && n.leader && !n.blocked {
		err = n.giveUpLead()
	}
	if err != nil {
		n.logf("settles: %v", err)
	}
	n.check(fmt.Sprintf("after settleNow(%d)", n.raftHas))
}

// noteNeed counts how often a store begins to need the rows of another node.
func (n *simNode) noteNeed() {
	needs := n.fsm.needsRows()
	if needs && !n.needed {
		n.stats["stores that need rows"]++
	}
	n.needed = needs
}

// giveUpLead does what DB.giveUpLead does.
func (n *simNode) giveUpLead() error {
	node := func(id hraft.ServerID) *simNode {
		return n.nodes[slices.IndexFunc(n.nodes, func(v *simNode) bool { return v.name() == id })]
	}
	better, needy, silent, err := n.fsm.history.nextLeaders(n.configuration().Servers, n.name(), n.term, func(id hraft.ServerID) heard { return n.lastHeard(node(id)) })
	must(err)
	if len(better)+len(needy)+len(silent)+1 < len(n.nodes) {
		n.stats["a node with a new disk is no better"]++
	}
	if len(better) > 0 {
		to := better[max(0, slices.IndexFunc(better, func(v hraft.Server) bool { return n.match[node(v.ID).id] >= n.begin }))]
		n.stats["gives up the lead"]++
		n.transfer(node(to.ID))
		return nil
	}
	if !n.fsm.needsRows() {
		return errMisled
	}
	if len(silent) > 0 {
		return fmt.Errorf("%v do not answer", silent)
	}
	to := n.commit
	err = n.fsm.keepRows(n.term, to)
	if errors.Is(err, errHalf) && len(needy) > 0 {
		n.stats["gives the lead to a node that needs rows"]++
		n.transfer(node(needy[0].ID))
		return nil
	}
	if err == nil {
		n.logf("keeps its rows at %d", to)
		n.keep(place{to, n.term}, simContents(n.data.db))
	}
	return err
}

func (n *simNode) lastHeard(f *simNode) heard {
	said := n.heard[f.id]
	said.refused = n.refused[f.id]
	return said
}

func (n *simNode) transfer(to *simNode) {
	for range 100 {
		if !n.leader || !to.up || to.blocked || n.match[to.id] >= n.last.index {
			break
		}
		n.replicate(to, 4)
	}
	if n.leader && n.next[to.id] <= n.last.index {
		n.logf("cannot give the lead to %s", to.name())
		return
	}
	to.elect(func(*simNode) bool { return true })
}

// beat sends a heartbeat, and answers a follower that needs rows.
func (n *simNode) beat(f *simNode) {
	if !n.up || !n.leader || n == f || !f.up || !n.meets(f) {
		return
	}
	before, now := n.heard[f.id], heard{term: n.term, needsRows: f.fsm.asksForRows(), lastLog: f.end().index}
	if n.heard[f.id] = now; now.needsRows && before.needsRows && n.helps == nil {
		n.helps = &simHelp{to: f}
	}
}

// help does one step of DB.sendRows.
func (n *simNode) help() {
	h, last := n.helps, n.last.index
	switch {
	case h == nil:
	case !n.up || !n.leader || n.blocked:
		n.helps = nil
	case h.barrier == 0:
		if n.barrier(); n.last.index == last {
			n.helps = nil // it leads no more, as far as the barrier knows
			return
		}
		h.barrier = n.last.index
	case n.label.index < h.barrier:
	case n.fsm.inDoubt():
		n.helps = nil // the barrier failed
	case h.to.end().index > n.end().index: // its log is longer
		for range 3 {
			n.append(hraft.LogCommand, nil, nil, 0)
		}
		n.helps = nil
	case h.snapshot == nil:
		rows, err := n.fsm.Snapshot()
		if err != nil {
			n.helps = nil
			return
		}
		if h.snapshot = n.persist(&simSnapshot{rows, n.label}); h.snapshot == nil {
			n.helps = nil
		}
	default:
		if n.helps = nil; !n.heard[h.to.id].needsRows {
			n.stats["no rows are needed any more"]++
		} else if h.to.up && !h.to.blocked && n.meets(h.to) && n.install(h.to, h.snapshot, nil) {
			n.gave.note(h.to.name(), rowsAt{n.term, place{h.snapshot.Index, h.snapshot.Term}})
			n.stats["sends rows"]++
		}
	}
}

// snap does one step of a snapshot.
func (n *simNode) snap() {
	switch p := n.pending; {
	case !n.up:
	case p == nil:
		if n.label.index == 0 {
			return
		}
		rows, err := n.fsm.Snapshot()
		if err != nil {
			n.stats["no snapshot now"]++
			return
		}
		n.pending = &simSnapshot{rows, n.label}
		n.stats["snapshots"]++
	default:
		n.pending = nil
		n.persist(p)
	}
}

// snapshotNow takes a whole snapshot of all that the leader has.
func (n *simNode) snapshotNow(leader *simNode) {
	for range 3 {
		if leader != nil {
			leader.replicate(n, 4)
		}
		for n.step() {
		}
	}
	for range 4 {
		n.snap()
	}
}

func (n *simNode) persist(p *simSnapshot) *hraft.SnapshotMeta {
	sink := &simSink{node: n, label: p.label, members: n.committed}
	defer p.rows.Release()
	if n.committed.index > p.label.index {
		n.stats["a snapshot must wait for the members"]++
		return nil
	}
	if _, err := n.offered.Create(1, p.label.index, p.label.term, hraft.Configuration{}, 0, nil); err != nil {
		n.logf("does not write the snapshot %v: %v", p.label, err)
		n.stats["outdated snapshots"]++
		return nil
	}
	if err := p.rows.Persist(endingSink{sink, p.label, sink.members}); errors.Is(err, errOutdated) || errors.Is(err, errMisled) {
		n.logf("does not keep the snapshot %v: %v", p.label, err)
		n.stats[err.Error()]++
		return nil
	} else if err != nil {
		panic(err)
	}
	n.logf("keeps the snapshot %v", p.label)
	n.snapshot = p.label
	n.compact(p.label.index)
	return sink.meta
}

// base does one step of DB.newBase.
func (n *simNode) base() {
	if !n.up || n.blocked {
		return
	}
	h := n.fsm.history
	complete, err1 := h.complete()
	newest, err2 := h.newest()
	offered, err3 := h.offered()
	must(err1, err2, err3)
	switch {
	case complete:
		n.ends = 0
	case len(offered) > 0:
		n.trim()
	case n.pending != nil:
		n.snap()
	case n.leader && n.fsm.inDoubt():
		n.barrier()
	case n.leader && n.ends == 0:
		n.append(hraft.LogCommand, nil, nil, 0)
		n.ends = n.last.index // this is where the snapshot can end
	case n.label.index < n.ends:
	default:
		if n.ends = 0; n.fsm.isAfter(newest) {
			n.snap()
			n.stats["steps to a new base"]++
		}
	}
}

func (n *simNode) trim() {
	h := n.fsm.history
	if offered, err := h.offered(); err == nil && len(offered) > 0 {
		_ = h.trim()
	}
}

func newSimulation(seed uint64, voters int, trailing uint64) *simulation {
	s := &simulation{rng: rand.New(rand.NewPCG(seed, 7)), trailing: trailing, quorumSync: seed%4 == 0, tree: map[place]simEntry{}, byN: map[uint64]place{},
		states: map[place]map[string]uint64{}, alias: map[place]place{}, kept: map[place]place{}, stats: map[string]int{}}
	for i := range voters {
		s.nodes = append(s.nodes, &simNode{simulation: s, id: i, snaps: &testSnapshots{raw: map[string][]byte{}}})
	}
	for _, n := range s.nodes {
		n.bootstrap()
		n.start()
	}
	return s
}

// run lets some things happen. Then the nodes heal.
func (s *simulation) run(events int, upgrade bool) {
	defer func() {
		if r := recover(); r != nil {
			s.fail("panic: %v\n%s", r, debug.Stack())
		}
	}()
	defer func() {
		for _, n := range s.nodes {
			if n.up {
				n.stop()
			}
		}
	}()
	s.nodes[s.rng.IntN(len(s.nodes))].elect(func(*simNode) bool { return true })
	// Some runs crash a lot, others let the group work for a while in between.
	crashes, writes := 1+s.rng.IntN(6), 4+s.rng.IntN(20)
	for e := 0; e < events && !s.over(); e++ {
		if upgrade && e == events/3 {
			s.heal("before an upgrade")
			if s.over() {
				return
			}
			for _, n := range s.nodes {
				n.stop()
				n.oldest = true
			}
			s.logf("---- the upgrade")
		}
		n, l := s.nodes[s.rng.IntN(len(s.nodes))], s.someLeader()
		switch r := s.rng.IntN(75 + writes); {
		case r < crashes:
			which := s.rng.IntN(5) // all, all but one, or one
			store, log := byChance, byChance
			if s.rng.IntN(3) == 0 {
				store, log = keepsAll, keepsDurable
			}
			if which > 0 && s.rng.IntN(2) == 0 {
				n.snapshotNow(l) // so it has what the others lose, or loses less than its log
			}
			for _, x := range s.nodes {
				if x.up && (which == 0 || which < 3 && len(s.nodes) > 2 && x != n || which >= 3 && x == n) {
					x.crash(store, log)
				}
			}
			if which > 0 && which < 3 && n.up && len(s.nodes) > 2 && s.rng.IntN(2) == 0 {
				s.goOnWithout(n)
			}
			if len(s.nodes) > 1 && !s.quorumSync && s.rng.IntN(4) == 0 && !slices.ContainsFunc(s.nodes, func(x *simNode) bool { return x.up == (x == n) }) {
				n.replaceDisk() // the others still run
			}
		case r < 10:
			for _, n := range s.nodes {
				if !n.up && s.rng.IntN(2) == 0 && !s.over() {
					n.start()
				}
			}
		case r < 14:
			if l == nil || s.rng.IntN(6) == 0 {
				n.elect(func(*simNode) bool { return s.rng.IntN(4) != 0 })
			}
		case r < 17:
			for range 1 + s.rng.IntN(3) {
				n.snap()
			}
		case r < 25:
			n.loop()
		case r < 40:
			for range 1 + s.rng.IntN(4) {
				n.step()
			}
		case r < 60:
			if l != nil {
				l.replicate(n, 1+s.rng.Uint64N(4))
			}
		case r < 65:
			if l != nil {
				l.beat(n)
			}
		case r < 71:
			n.help()
		case r < 75:
			n.base()
		case l == nil:
		case s.rng.IntN(3) == 0:
			l.write()
		default: // the group works for a while
			for range 1 + s.rng.IntN(6) {
				if l.up && l.leader && !l.blocked {
					l.write()
				}
				for _, n := range s.nodes {
					l.replicate(n, 4)
					if s.rng.IntN(4) > 0 {
						n.step()
					}
				}
			}
		}
	}
	if s.over() {
		return
	}
	s.heal("in the end")
	if s.over() {
		return
	}
	// A restart of all changes nothing, nor does an upgrade.
	for _, n := range s.nodes {
		n.stop()
		n.oldest = s.rng.IntN(3) == 0 && len(s.nodes) > 1 // the log does not have what only one voter keeps
	}
	s.restarted = true
	s.heal("after a restart")
}

// goOnWithout lets the other nodes work for a while. Before that, a crash took from them what
// only this one still has.
func (s *simulation) goOnWithout(n *simNode) {
	n.crash(keepsAll, keepsAll)
	for _, x := range s.nodes {
		if x != n && !x.up && !s.over() {
			x.start()
		}
	}
	for range 1 + s.rng.IntN(12) {
		l := s.someLeader()
		if l == nil {
			if x := s.nodes[s.rng.IntN(len(s.nodes))]; x != n {
				x.elect(func(*simNode) bool { return true })
			}
			continue
		}
		l.write()
		for _, x := range s.nodes {
			l.replicate(x, 4)
			for s.rng.IntN(3) > 0 && x.step() {
			}
			x.loop()
			if s.rng.IntN(8) == 0 {
				x.snap()
			}
		}
	}
	s.stats["two go on without the third"]++
}

// heal starts all nodes, and lets them work until nothing changes any more. Then all must have
// the same rows, before and after more writes.
func (s *simulation) heal(when string) {
	s.logf("---- %s", when)
	s.inHook = true // nothing else happens
	defer func() { s.inHook = false }()
	for _, n := range s.nodes {
		if !n.up {
			n.start()
		}
		if s.over() {
			return
		}
	}
	var leader *simNode
	work := func() {
		for i := 0; leader == nil || !leader.up || !leader.leader; i++ {
			leader = slices.MaxFunc(s.nodes, func(a, b *simNode) int {
				if a.end().after(b.end()) {
					return 1
				}
				return -1
			})
			for _, n := range s.nodes {
				for n.blocked {
					n.step()
				}
				if n.term > leader.term {
					leader.setTerm(n.term)
				}
				n.leader = false
			}
			if leader.elect(func(*simNode) bool { return true }); i > 100 {
				s.fail("no leader")
				return
			}
		}
		for _, n := range s.nodes {
			leader.replicate(n, 4)
			for n.step() {
			}
			leader.beat(n)
			n.loop()
			n.loop()
			n.base()
			for _, n := range s.nodes {
				if n.leader {
					leader = n // after a transfer
				}
			}
			for range 4 {
				leader.help()
				leader.step()
			}
		}
	}
	// A log can end before a snapshot: that of the leader, or one with writes that are lost.
	same := func(n *simNode) bool { return n.last == leader.end() || n.snapshot == leader.end() }
	calm := func(writes bool) bool {
		for _, n := range s.nodes {
			complete, err := n.fsm.history.complete()
			must(err)
			if (writes || n == leader) && !complete || n.fsm.asksForRows() || n.loading || n.blocked || len(n.queue) > 0 || !same(n) || n.commit < leader.end().index || n.settles && n.last.index >= n.raftHas || n.helps != nil || n.pending != nil {
				return false
			}
		}
		return true
	}
	settle := func(when string, writes bool) {
		for round, still := 0, 0; still < 4 && round < 400 && !s.over(); round++ {
			work()
			if still++; !calm(writes) {
				still = 0
			}
		}
		switch {
		case s.hopeless(leader):
			s.limit = "nobody has all rows"
			return
		case leader.commit < leader.begin && !slices.ContainsFunc(s.nodes, leader.joins):
			s.limit = "the leader has nothing in common with the others"
			return
		}
		for _, n := range s.nodes {
			if s.over() {
				return
			}
			state := fmt.Sprintf("%s: %s: loading %v, needs rows %v, in doubt %v, last %+v, has %v, log ..%v, commit %d, applied %d, least %d, snapshots %s", when, n.name(),
				n.loading, n.fsm.needsRows(), n.fsm.inDoubt(), n.fsm.last, n.fsm.has, n.last, n.commit, n.applied, n.fsm.history.least.Load(), n.snapshots_())
			if all, mine := s.changesUpTo(leader.end()), changeOf(n.members.Configuration); len(all) > 0 && mine != all[0] {
				if n.restarted || slices.Contains(all, mine) {
					s.fail("%s: Raft knows the members %q of entry %d, want %q", state, mine, n.members.index, all[0])
				}
				s.stats["Raft goes by a change of the members that is lost"]++
			}
			if m, err := readMark(n.data.db); err != nil || m.lacks || n.loading || !same(n) || n.fsm.inDoubt() && n.last.index >= max(n.commit, n.applied) {
				s.fail("it does not settle: %s (%+v, %v)", state, m, err)
			} else if got, want := simContents(n.data.db), s.state(s.at(leader.end())); !maps.Equal(got, want) {
				s.fail("%s: it has %v, want %v", state, got, want)
			} else if complete, err := n.fsm.history.complete(); err != nil || (writes || n == leader) && !complete {
				s.fail("nobody could begin with what it has: %s (%v)", state, err)
			}
		}
	}
	settle(when+", without a write", false)
	for i, more := 0, 3; i < 1000 && more > 0 && !s.over(); i++ {
		if !slices.ContainsFunc(s.nodes, func(n *simNode) bool {
			return n.fsm.inDoubt() || n.fsm.asksForRows() || n.last.index < max(n.commit, n.applied, n.committed.index)
		}) {
			more-- // the log is as long as it ever was, also when it had a change of the members
		}
		leader.write()
		work()
	}
	if !s.over() { // a follower needs a command after the last change of the members to take a snapshot
		leader.append(hraft.LogCommand, nil, nil, 0)
	}
	settle(when+", with writes", true)
	if !s.over() {
		s.monotonic(leader.end())
	}
}

// hopeless says whether no node has the rows, nor all that leads to them. That takes a new disk,
// or an earlier version that has cut the beginning of a log although the snapshot after it had
// writes that are lost.
func (s *simulation) hopeless(leader *simNode) bool {
	if s.stats["new disks"]+s.stats["upgrades"] == 0 {
		return false
	}
	for _, n := range s.nodes {
		if n.fsm.needsRows() {
			continue
		}
		if n == leader {
			return false
		}
		joins, err := leader.fsm.history.joins(leader.lastHeard(n))
		if must(err); joins {
			return false
		}
	}
	return true
}

// joins says whether Raft can make the log of a follower like that of the leader. It goes back to an
// entry that both have, or to the first one, and sends a snapshot if one is missing in the log of
// the leader. The follower must have no gap after that. It drops a snapshot if it has three with
// later terms. If no follower can go on, the leader never gets a majority. That takes the crash of a
// majority that loses more than Config.TrailingLogs, for each of them, or a new disk.
func (n *simNode) joins(f *simNode) bool {
	if n == f {
		return false
	}
	offered, err := n.offered.List()
	must(err)
	at := func(n *simNode, index uint64) (place, bool) {
		if n == f && index == n.end().index {
			return n.end(), true // Raft remembers that, and does not ask the log
		}
		if s := n.fsm.strays(); index == n.snapshot.index && (index > n.last.index || s != nil && index < n.last.index) {
			return n.snapshot, true
		}
		var e hraft.Log
		if n.logs.GetLog(index, &e) == nil {
			return placeOf(&e), true
		}
		return n.snapshot, n.snapshot.index == index
	}
	for next := min(n.end().index, f.end().index) + 1; next > 0; next-- { // the first entry that the leader sends
		if _, sends := at(n, next); !sends && next <= n.last.index {
			break
		}
		if next > 1 {
			before, sends := at(n, next-1)
			if !sends {
				break
			}
			if own, has := at(f, next-1); !has || own != before {
				continue
			}
		}
		_, has := at(f, next)
		return has || next > f.last.index
	}
	if len(offered) == 0 || offered[0].Index == f.last.index { // Raft goes by the end of the log then
		return false
	}
	if leads, err := f.fsm.history.leadsOn(offered[0].Index); err != nil || !leads {
		must(err)
		return false
	}
	later := 0
	for _, own := range f.snaps.metas {
		if (place{own.Index, own.Term}).after(place{offered[0].Index, offered[0].Term}) {
			later++
		}
	}
	return later < 3
}

// changesUpTo returns the changes of the members before an entry, the last one first. The only voter
// of a group can keep writes that its log lost, but not such a change, so it has none here.
func (s *simulation) changesUpTo(p place) (all []string) {
	for ; p != (place{}) && len(s.nodes) > 1; p = s.tree[p].parent {
		if members := s.tree[p].members; members != "" {
			all = append(all, members)
		}
	}
	return all
}

// monotonic checks that no reader missed an entry that a reader of the same node saw before,
// if the group still has it in the end.
func (s *simulation) monotonic(end place) {
	final := map[place]bool{{}: true}
	for p := s.at(end); p != (place{}); p = s.tree[p].parent {
		final[p] = true
	}
	for _, p := range s.safe {
		if !final[p] {
			s.fail("a majority had entry %v on the disk, but the group lost it", p)
			return
		}
	}
	leadsTo := func(e, p place) bool {
		for ; p != (place{}); p = s.tree[p].parent {
			if p == e {
				return true
			}
		}
		return e == place{}
	}
	for _, n := range s.nodes {
		for life, visible := range append(slices.Clone(n.earlier), n.visible) {
			var most []place
			for i, seen := range visible {
				for _, e := range most {
					if leadsTo(e, seen.place) {
						continue
					}
					if _, ok := s.tree[seen.claim]; ok && seen.claim.term > e.term && !leadsTo(e, seen.claim) {
						continue // the log had others instead then
					}
					s.fail("%s in life %d: a reader saw entry %v, and later %+v, which lacks it", n.name(), life, e, visible[max(0, i-1):i+1])
					return
				}
				e := seen.place
				if len(s.nodes) == 1 && i == 0 && life > 0 {
					for e != (place{}) && s.tree[e].n == 0 {
						e = s.tree[e].parent
					}
					if !final[e] {
						s.fail("%s in life %d: the disk had %v, which the store has lost since", n.name(), life, e)
						return
					}
				}
				for !final[e] || e != (place{}) && s.tree[e].n == 0 {
					e = s.tree[e].parent
				}
				if !slices.Contains(most, e) {
					most = append(most, e)
				}
			}
		}
	}
}

// TestSimulation runs the simulation for one voter and for three, with a long log and a short
// one, and with an upgrade from a version that knew no marks.
func TestSimulation(t *testing.T) {
	number := func(name string, usual int) int {
		if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
			return n
		}
		return usual
	}
	runs := random.Rounds(50)
	for _, voters := range []int{1, 3} {
		for _, trailing := range []uint64{4, 1000} {
			for _, upgrade := range []bool{false, true} {
				t.Run(fmt.Sprintf("%d voters, log of %d, upgrade %v", voters, trailing, upgrade), func(t *testing.T) {
					t.Parallel()
					stats, failures := map[string]int{}, 0
					first := uint64(number("CEFAS_SIM_SEED", int(random.Seed())*100_000))
					for seed := first; seed < first+uint64(runs) && failures < 3; seed++ {
						s := newSimulation(seed, voters, trailing)
						s.run(60+int(seed%5)*60, upgrade)
						for name, n := range s.stats {
							stats[name] += n
						}
						if s.limit != "" {
							stats[s.limit]++
							if s.quorumSync {
								t.Errorf("seed %d %d %d %v: with QuorumSync, but %s", seed, voters, trailing, upgrade, s.limit)
							}
						}
						if s.failed != "" {
							failures++
							trace := s.trace[max(0, len(s.trace)-number("CEFAS_SIM_TRACE", 60)):]
							t.Errorf("seed %d %d %d %v: %s\n%s", seed, voters, trailing, upgrade, s.failed, strings.Join(trace, "\n"))
						}
					}
					t.Log(stats)
				})
			}
		}
	}
}
