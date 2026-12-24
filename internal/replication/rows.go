package replication

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/storage"
)

// A store can be past the help of its own node: nothing there leads to what the log says. For
// instance the last snapshot has writes that a crash took from the two other voters, and the
// log before it is gone. Then the rows must come from another voter, and until then the store
// refuses reads. The log of the node is right, so it goes on to take entries, which counts for
// the majority.
//
// A follower says so when it answers a heartbeat, and the leader sends it a snapshot, as Raft
// does if the log of the leader does not have all that a follower lacks. A leader that needs
// rows itself gives the lead to a voter that has them. If all the voters need rows, then there
// are none better than those of the leader: it goes on with them, and the others get them. The log
// says so with an entry, which a store cannot pass without these rows.
//
// Raft on a follower can be past help, too: see need. It asks in the same way.

// need is what a node lacks to go on, or to lead. A new snapshot of the leader is the remedy for all of it. The
// order matters: nobody may give the lead to a node that lacks as much as itself.
type need uint8

const (
	noNeed need = iota
	// It goes by the wrong members of the group. But its rows are right.
	needMembers
	// Its store lacks rows. Or its log contradicts that of the leader, and then its rows do so, too.
	needRows
	// Its store lacked rows under an earlier leader. The log of this one can change that, but is not there yet.
	needLog
)

// helps says whether a snapshot of the leader is needed.
func (n need) helps() bool { return n == needMembers || n == needRows }

// rowsRequest is a heartbeat whose answer says that the follower needs rows.
type rowsRequest struct {
	from      hraft.ServerID
	addr      hraft.ServerAddress
	heartbeat *hraft.AppendEntriesRequest
	lastLog   uint64 // the last entry that the follower has
	sent      time.Time
}

// rowsSent says when a follower can get rows again. If it asks once more right after it got
// them, they are no help, and the next ones come later and later.
type rowsSent struct {
	mu sync.Mutex
	to map[hraft.ServerID]rowsPause
}

type rowsPause struct {
	sending bool
	until   time.Time
	next    time.Duration
	said    string // the last error, which is there only once in the output
}

const (
	rowsPauseMin = time.Second
	rowsPauseMax = 5 * time.Minute
	rowsFillUp   = 1000
)

// begin says whether to send rows now, for a request that came with a heartbeat.
func (s *rowsSent) begin(req rowsRequest) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.to[req.from]
	if p.sending || req.sent.Before(p.until) {
		return false
	}
	if p.next == 0 || time.Since(p.until) > rowsPauseMax {
		p.next = rowsPauseMin
	}
	p.sending = true
	if s.to == nil {
		s.to = make(map[hraft.ServerID]rowsPause)
	}
	s.to[req.from] = p
	return true
}

// end returns whether to say how it went.
func (s *rowsSent) end(to hraft.ServerID, err error) (news bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.to[to]
	next := rowsPause{until: time.Now().Add(p.next), next: min(2*p.next, rowsPauseMax)}
	if errors.Is(err, errLongerLog) || errors.Is(err, errNoNeed) { // it cost little
		next.next = p.next
	}
	if err != nil {
		next.said = err.Error()
	}
	s.to[to] = next
	return err == nil || next.said != p.said && !errors.Is(err, errNoNeed)
}

// rowsGiven knows which followers got rows. The leader's own Raft does not: it would go on to send
// the entries from before, and if a follower cannot take those, never come to the next ones.
type rowsGiven struct {
	mu sync.Mutex
	to map[hraft.ServerID]rowsAt
}

type rowsAt struct {
	term uint64 // of the leader
	last place  // the last entry that the rows have
}

func (g *rowsGiven) note(to hraft.ServerID, rows rowsAt) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.to == nil {
		g.to = make(map[hraft.ServerID]rowsAt)
	}
	g.to[to] = rows
}

// after returns what to send to a follower: of the entries only those that its rows lack. If it
// takes them, it has the others, too. If it refuses them, it does not have the rows any more.
func (g *rowsGiven) after(to hraft.ServerID, req *hraft.AppendEntriesRequest) *hraft.AppendEntriesRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	rows := g.to[to]
	if rows.term != req.Term || req.PrevLogEntry >= rows.last.index || isHeartbeat(req) {
		return req
	}
	next := *req
	next.PrevLogEntry, next.PrevLogTerm = rows.last.index, rows.last.term
	for len(next.Entries) > 0 && next.Entries[0].Index <= rows.last.index {
		next.Entries = next.Entries[1:]
	}
	return &next
}

// refused is called if a follower did not take what after has returned.
func (g *rowsGiven) refused(from hraft.ServerID, req *hraft.AppendEntriesRequest) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if rows := g.to[from]; rows.term == req.Term && rows.last.index == req.PrevLogEntry {
		delete(g.to, from)
	}
}

// askedForRows is called for each heartbeat whose answer asks for rows.
func (d *DB) askedForRows(req rowsRequest) {
	<-d.opened
	if !d.sent.begin(req) {
		return
	}
	go func() { // no longer than the snapshot takes, or than its deadline
		err := d.sendRows(req)
		switch news := d.sent.end(req.from, err); {
		case err == nil:
			d.fsm.say("%s has the rows of this node.", req.from)
		case news:
			d.fsm.say("%s needs rows, but did not get them: %v", req.from, err)
		}
	}()
}

var (
	errLongerLog = errors.New("raft: lost entries at the end of its log")
	errNoNeed    = errors.New("raft: it does not need them any more")
)

// sendRows sends a new snapshot to a follower.
func (d *DB) sendRows(to rowsRequest) error {
	// It ends with an entry of this term. So it is newer than any with writes that are lost.
	if err := d.Barrier(d.cfg.applyTimeout()); err != nil {
		return err
	}
	// Raft looks at the end of its log first, and at its snapshot only if that goes on further.
	if last := d.raft.LastIndex(); to.lastLog > last {
		more := min(to.lastLog-last, rowsFillUp)
		if err := d.fillUp(more); err != nil {
			return err
		}
		if to.lastLog > last+more {
			return fmt.Errorf("%w: it goes on up to entry %d. That of this node must get as long first", errLongerLog, to.lastLog)
		}
		if err := d.Barrier(d.cfg.applyTimeout()); err != nil {
			return err
		}
	}
	taken := d.raft.Snapshot()
	if err := taken.Error(); err != nil {
		return err
	}
	snapshot, rows, err := taken.Open()
	if err != nil {
		return err
	}
	defer rows.Close()
	// Until it has loaded them all, the follower answers no reads.
	if now := d.trans.lastHeard(to.from); now.term == to.heartbeat.Term && !now.needs.helps() {
		return errNoNeed
	}
	return d.send(to, snapshot, rows)
}

func (d *DB) send(to rowsRequest, snapshot *hraft.SnapshotMeta, rows io.Reader) error {
	var resp hraft.InstallSnapshotResponse
	if err := d.trans.InstallSnapshot(to.from, to.addr, &hraft.InstallSnapshotRequest{
		RPCHeader:          to.heartbeat.RPCHeader,
		SnapshotVersion:    snapshot.Version,
		Term:               to.heartbeat.Term,
		Leader:             to.heartbeat.Leader,
		LastLogIndex:       snapshot.Index,
		LastLogTerm:        snapshot.Term,
		Peers:              snapshot.Peers,
		Configuration:      hraft.EncodeConfiguration(snapshot.Configuration),
		ConfigurationIndex: snapshot.ConfigurationIndex,
		Size:               snapshot.Size,
	}, &resp, untilClosed{rows, d.stopCh}); err != nil {
		return err
	}
	if !resp.Success {
		return fmt.Errorf("it refuses them in term %d", resp.Term)
	}
	d.trans.gave.note(to.from, rowsAt{to.heartbeat.Term, place{snapshot.Index, snapshot.Term}})
	return nil
}

// fillUp makes the log longer by some entries without effect, so that a follower does not have to
// wait until the clients have written so much.
func (d *DB) fillUp(entries uint64) error {
	if err := d.canPropose(); err != nil {
		return err
	}
	var last hraft.ApplyFuture
	for range entries {
		last = d.raft.Apply(nil, d.cfg.applyTimeout())
	}
	return applyResult(asked{last, d})
}

// untilClosed is a source that fails once the node stops.
type untilClosed struct {
	io.Reader
	closed <-chan struct{}
}

func (r untilClosed) Read(p []byte) (int, error) {
	select {
	case <-r.closed:
		return 0, errClosing
	default:
		return r.Reader.Read(p)
	}
}

// is says whether Raft is in a state now.
func (d *DB) is(state hraft.RaftState) bool {
	select {
	case <-d.opened:
		return d.raft.State() == state
	default:
		return false
	}
}

// giveUpLead hands the lead to a voter that needs no rows, because this one does, or because it goes
// by the wrong members of the group. It is called again and again, until this node does not lead any
// more, or has its rows.
func (d *DB) giveUpLead() error {
	term := d.Term()
	better, needy, silent, err := d.fsm.history.nextLeaders(d.raft.GetConfiguration().Configuration().Servers, hraft.ServerID(d.cfg.SelfID), term, d.fsm.needs(), d.trans.lastHeard)
	if err != nil {
		return err
	}
	if len(better) > 0 {
		to := better[max(0, slices.IndexFunc(better, func(s hraft.Server) bool { return d.CanLead(string(s.ID)) == nil }))]
		err := d.TransferLeadership(string(to.ID), string(to.Address), d.cfg.election())
		if !errors.Is(err, ErrFollowerBehind) {
			return err
		}
		for _, s := range better { // for instance because they do not answer any more
			silent = append(silent, s.ID)
		}
	}
	if !d.fsm.needsRows() {
		if _, err := d.fsm.history.membersAt(d.raft.LastIndex()); errors.Is(err, errMisled) && len(silent) == 0 && len(needy) > 0 {
			return d.keepMembers()
		}
		return errMisled // the others get the rows of this node, and are better then
	}
	if len(silent) > 0 {
		return fmt.Errorf("raft: this node leads, but its rows are not right. "+
			"It waits for %v, which can have better ones. If they are gone for good, remove them from the group", silent)
	}
	err = d.keepRows(term)
	if errors.Is(err, errHalf) {
		// Another one can have more. But not all can take the entries of this leader.
		if i := slices.IndexFunc(needy, func(s hraft.Server) bool { return d.confirms(string(s.ID)) == nil }); i >= 0 {
			return d.ask(d.raft.LeadershipTransferToServer(needy[i].ID, needy[i].Address).Error)
		}
	}
	return err
}

// keepRows lets this leader keep its rows, because no other voter has better ones. Some can come from writes that the log
// lost. So the log says from which entry on they count. A node that begins with nothing, or with what a crash left of
// its store, would believe otherwise that the log leads to all rows. Its own would be others then, for good.
func (d *DB) keepRows(term uint64) error {
	if err := d.fsm.canKeepRows(term, d.raft.CommitIndex()); err != nil {
		return err
	}
	kept := d.raft.ApplyLog(hraft.Log{Extensions: keptRows(term)}, d.cfg.applyTimeout())
	if err := d.askWithin(d.cfg.applyTimeout(), kept.Error); err != nil {
		return mapApplyError(err)
	}
	return d.fsm.keepRows(term, kept.Index())
}

// keepMembers repeats the last change of the members of the group for all. A crash took it from the
// others, and they cannot lead without the rows of this node. But they cannot get these before the log or a
// snapshot says who the members are, and nothing here knows who they were before.
func (d *DB) keepMembers() error {
	d.fsm.say("the group gets the change of its members again that a crash took from the others.")
	servers := d.raft.GetConfiguration().Configuration().Servers
	own := slices.IndexFunc(servers, func(s hraft.Server) bool { return string(s.ID) == d.cfg.SelfID })
	if own < 0 {
		return errMisled
	}
	err := d.changeMembers(0, func() hraft.Future { return d.raft.AddVoter(servers[own].ID, servers[own].Address, 0, 0) })
	if err == nil {
		d.fsm.misled.Store(false)
	}
	return err
}

// nextLeaders returns which of the other voters can lead better than this node, which has a need itself, which of
// them have no less, and which have not said so yet in the term of this leader.
func (h *history) nextLeaders(servers []hraft.Server, self hraft.ServerID, term uint64, needs need, lastHeard func(hraft.ServerID) heard) (better, needy []hraft.Server, silent []hraft.ServerID, err error) {
	var almost []hraft.Server
	own := slices.IndexFunc(servers, func(s hraft.Server) bool { return s.ID == self })
	for i := range servers {
		s := servers[(own+1+i)%len(servers)] // so that each gets its turn if none is better
		if s.Suffrage != hraft.Voter || s.ID == self {
			continue
		}
		said := lastHeard(s.ID)
		if said.term != term {
			silent = append(silent, s.ID)
			continue
		}
		joins, err := h.joins(said)
		switch {
		case err != nil:
			return nil, nil, nil, err
		case !joins: // a new disk, for instance
		case said.needs == needLog:
			silent = append(silent, s.ID)
		case said.needs == noNeed:
			better = append(better, s)
		case said.needs < needs:
			almost = append(almost, s)
		default:
			needy = append(needy, s)
		}
	}
	return append(better, almost...), needy, silent, nil
}

// joins says whether a follower can get the entries that it lacks from this leader, as far as that
// knows by now. Raft begins at the end of the log, and goes back to an entry that both have. If the
// log does not go back so far, or has a gap, the follower needs a snapshot.
func (h *history) joins(said heard) (bool, error) {
	last, err1 := h.logs.LastIndex()
	offered, err2 := h.offered()
	if err := errors.Join(err1, err2); err != nil || len(offered) > 0 {
		return err == nil, err
	}
	from := min(last, said.lastLog)
	if said.refused > 0 {
		from = min(from, said.refused-1)
	}
	if latest := h.latest.Load(); from > 0 && (latest == nil || latest.index != from) {
		if has, err := h.logs.hasAll(from, from); err != nil || !has {
			return false, err
		}
	}
	return h.leadsOn(from)
}

var errHalf = errors.New("raft: this node has only a part of the rows")

// canKeepRows says whether the store has something to keep, and the group follows this leader up to an entry.
func (f *fsm) canKeepRows(term, certain uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err := f.beforeLog(); err != nil {
		return err
	}
	var entry hraft.Log
	found, err := f.history.get(certain, &entry)
	if err == nil && (!found || entry.Term != term) {
		err = errors.New("raft: this node leads, but nothing in its term is certain yet")
	}
	return err
}

// beforeLog returns the first entry of the log, or errHalf if the store does not have all that came before that,
// or has only a part of a snapshot.
func (f *fsm) beforeLog() (first uint64, err error) {
	first, err = f.history.logs.FirstIndex()
	if err == nil && (f.last.log != f.history.log || f.last.index+1 < first) {
		err = errHalf
	}
	return first, err
}

// keepRows makes the store what the log says up to the entry to, as far as the log knows, and
// keeps the other rows, although some come from writes that the log lost. This node leads in
// the given term, and has written the entry for that: see DB.keepRows.
func (f *fsm) keepRows(term, to uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.needsRows() {
		return nil
	}
	cuts := f.cuts.Load()
	first, err := f.beforeLog()
	if err != nil {
		return err
	}
	var last hraft.Log
	if found, err := f.history.get(to, &last); err != nil {
		return err
	} else if !found || last.Term != term || !keepsRows(&last) {
		return errors.New("raft: this node does not lead any more, so it does not keep its rows")
	}
	f.say("no voter has better rows than this node, so it keeps them. Some can be from writes that are lost.")
	if err := f.history.beginsAt(to); err != nil {
		return err
	}
	// The store has these already, or not, or it has others that took their place. What the
	// last of them says about a row is right. If a crash comes in between, the mark says that the store
	// can have been there: the log does not lead to its rows, also if it loses that entry.
	f.last.was, f.last.mixed = placeOf(&last), true
	for i := first; i <= to; i++ {
		var entry hraft.Log
		if found, err := f.getSince(cuts, i, &entry); err != nil {
			return err
		} else if found {
			f.apply(&entry)
		}
	}
	f.last = markOf(f.history.log, &last)
	f.last.lacks = true
	f.has = f.last.place
	// No other node has these rows yet, and the next entries are made for them. So a crash must not take them away.
	if err := f.pebble.Set(storage.AppliedKey, f.last.encode(), pebbledb.Sync); err != nil {
		return err
	}
	f.helpless.Store(0)
	return f.loaded()
}

// offeredSnapshots are the snapshots that Raft gets to see: to begin with, see history.begins.
// Once it runs, it lists them only to send the first to a follower. That must not have writes
// that are lost, nor lack any. And the log must go on from it, or else the follower needs the
// next one at once: the same again.
type offeredSnapshots struct {
	hraft.SnapshotStore
	fsm *fsm
}

func (s offeredSnapshots) List() ([]*hraft.SnapshotMeta, error) {
	if s.fsm.history.begun.Load() {
		// Raft did not find an entry that it wanted to send. If this node follows another one by now, that looked as if
		// it could not go on: see raftLogs.GetLog. But the request is for a lead that is over.
		s.fsm.isNotStuck()
		return s.fsm.history.offered()
	}
	return s.fsm.history.begin, nil
}

// Create lets the state machine know the last entry of the snapshot, which can be a barrier, and
// which members of the group Raft writes into it. If the leader sends one that is of no use, it must
// not even come into the store: that keeps only three.
func (s offeredSnapshots) Create(version hraft.SnapshotVersion, index, term uint64, group hraft.Configuration, groupIndex uint64, trans hraft.Transport) (hraft.SnapshotSink, error) {
	if err := s.fsm.history.takes(place{index, term}); err != nil {
		if errors.Is(err, errNoWayOn) {
			s.fsm.isStuck()
		}
		return nil, err
	}
	create := func(m members) (hraft.SnapshotSink, error) {
		return s.SnapshotStore.Create(version, index, term, m.Configuration, m.index, trans)
	}
	sink, err := create(members{group, groupIndex})
	if err != nil {
		return nil, err
	}
	return &endingSink{sink, place{index, term}, members{group, groupIndex}, create, s.fsm.history.sync}, nil
}

type endingSink struct {
	hraft.SnapshotSink
	end     place
	members members
	create  func(members) (hraft.SnapshotSink, error)
	sync    func() error // see history.sync
}

// Close lets the snapshot count. The log must be on the disk before that. Otherwise a crash could bring
// back other entries, which it had before those that lead to the snapshot.
func (s *endingSink) Close() error {
	if err := s.sync(); err != nil {
		return errors.Join(err, s.Cancel())
	}
	return s.SnapshotSink.Close()
}

// with lets the snapshot have these members of the group. It must be empty yet.
func (s *endingSink) with(m members) error {
	if m.index == s.members.index && m.are(s.members.Configuration) {
		return nil
	}
	if err := s.Cancel(); err != nil {
		return err
	}
	sink, err := s.create(m)
	if err == nil {
		s.SnapshotSink, s.members = sink, m
	}
	return err
}

func (s offeredSnapshots) Open(id string) (*hraft.SnapshotMeta, io.ReadCloser, error) {
	meta, source, err := s.SnapshotStore.Open(id)
	if err != nil && s.fsm.history.begun.Load() {
		s.fsm.isStuck()
	}
	return meta, source, err
}

// baseLoop takes a snapshot if the node has none that is of use, but needs one. That is so
// after a crash if the last one has writes that are lost, or if the log lacks writes that the
// store has. It is also so if an earlier version made the store, because nothing says then
// whether the log ever had all rows.
func (d *DB) baseLoop() {
	var again <-chan time.Time
	var pause time.Duration
	for {
		select {
		case <-d.stopCh:
			return
		case <-d.settled:
			pause = 100 * time.Millisecond
		case <-again:
			pause = min(2*pause, time.Minute)
		}
		again = nil
		if complete, err := d.fsm.history.complete(); err == nil && complete {
			continue
		}
		if err := d.newBase(); err != nil { // for instance because no command came yet
			again = time.After(pause)
		}
	}
}

// newBase makes the history complete. An error means that it cannot do so yet.
func (d *DB) newBase() error {
	command := func() error {
		if !d.IsLeader() {
			return nil // they come from the leader
		}
		if err := d.canPropose(); err != nil {
			return err
		}
		return applyResult(d.apply(nil, d.cfg.applyTimeout()))
	}
	return d.fsm.newBase(command, func() error { return d.raft.Snapshot().Error() })
}

func (f *fsm) newBase(command, snapshot func() error) error {
	offered, err := f.history.offered()
	if err != nil {
		return err
	}
	if len(offered) == 0 {
		// A snapshot ends with a command, and Raft wants that to come after the last change of the
		// members, too. So the leader writes one without effect: others may not come for long.
		if err := command(); err != nil {
			return err
		}
		if newest, err := f.history.newest(); err != nil {
			return err
		} else if !f.isAfter(newest) {
			return errors.New("raft: no command has come since the last snapshot")
		}
		if err := snapshot(); err != nil {
			return err
		}
	}
	return f.trim()
}

// trim takes entries from the log that do not lead to all rows, so that nobody begins with them. Raft
// must have passed them on. Otherwise it still needs them, also if there is a snapshot of the leader that
// has them all: that did not come into the store then.
func (f *fsm) trim() error {
	logs, least := f.history.logs, f.history.least.Load()
	first, err1 := logs.FirstIndex()
	last, err2 := logs.LastIndex()
	if err := errors.Join(err1, err2); err != nil || least == 0 || first > 1 {
		return err
	}
	if last <= least || f.applied() < least {
		return errors.New("raft: the log does not go on yet")
	}
	return logs.DeleteRange(first, least)
}

// isAfter says whether a snapshot would come after another one now, and have all rows.
func (f *fsm) isAfter(old hraft.SnapshotMeta) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inDoubt() || f.seen.index < max(f.last.index, f.history.least.Load()) || !f.seen.after(place{old.Index, old.Term}) {
		return false
	}
	fits, err := f.history.fits(hraft.SnapshotMeta{Index: f.seen.index, Term: f.seen.term})
	return err == nil && fits // otherwise Persist would refuse it
}

// waitForBase waits until a new member of the group gets all rows from this leader.
func (d *DB) waitForBase(timeout time.Duration) error {
	if timeout <= 0 {
		timeout = d.cfg.applyTimeout()
	}
	for until := time.Now().Add(timeout); ; time.Sleep(20 * time.Millisecond) {
		complete := false
		if err := d.whileOpen(func() (err error) {
			complete, err = d.fsm.history.complete()
			return err
		}); err != nil || complete {
			return err
		}
		if !d.IsLeader() {
			return ErrNotLeader
		}
		if time.Now().After(until) {
			return fmt.Errorf("raft: a new voter needs a snapshot, which this node did not finish in %s", timeout)
		}
		select {
		case d.settled <- struct{}{}: // so that the loop does not pause
		default:
		}
	}
}
