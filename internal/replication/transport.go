package replication

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	hraft "github.com/hashicorp/raft"
)

// transport is a network transport that remembers what the followers have, and whose
// pipelines do not get stuck. Followers can also tell the leader that they need rows.
type transport struct {
	*hraft.NetworkTransport
	logs          hraft.LogStore // of this node
	commitTimeout time.Duration
	begins        func()                 // runs when Raft has begun, but before it takes anything from the others
	needs         func(term uint64) need // see fsm.asks
	asked         func(rowsRequest)
	gave          rowsGiven
	corrects      func(*hraft.AppendEntriesRequest) *hraft.AppendEntriesRequest // see history.corrects
	overlooked    func() (*place, error)                                        // see history.overlooked
	term          func() uint64                                                 // that Raft is in

	mu        sync.Mutex
	followers map[hraft.ServerID]follower
	heard     map[hraft.ServerID]heard
	given     uint64 // the last term that this node was asked to lead

	handle     func(hraft.RPC) // see becomes
	switching  sync.Mutex
	follows    atomic.Bool  // written with switching
	heartbeats sync.RWMutex // held for reading by handle
	closed     bool         // guarded by heartbeats
}

// follower is what a follower last told the leader of a term.
type follower struct {
	term    uint64
	has     uint64 // the last log entry that it confirmed
	refused uint64 // the last one that it did not have, if it has taken nothing since
	fails   bool   // it did not answer, or refused, or needs a snapshot
	away    bool   // it did not answer at some time in this term
}

// heard is what a follower said in its last answer to a heartbeat.
type heard struct {
	term    uint64 // of the leader
	needs   need
	lastLog uint64 // the end of its log, or its last snapshot
	refused uint64 // see follower
}

// needShift is where a follower puts its need into LastLog when it answers a heartbeat. Raft does not look at
// that, in no version, and no log is so long.
const needShift = 62

func (t *transport) lastHeard(id hraft.ServerID) heard {
	t.mu.Lock()
	defer t.mu.Unlock()
	said := t.heard[id]
	if f := t.followers[id]; f.term == said.term {
		said.refused = f.refused
	}
	return said
}

func (t *transport) follower(id hraft.ServerID) follower {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.followers[id]
}

func (t *transport) setFollower(id hraft.ServerID, f follower) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.followers == nil {
		t.followers = make(map[hraft.ServerID]follower)
	}
	if old := t.followers[id]; old.term == f.term {
		f.away = f.away || old.away
		if f.fails && f.refused == 0 {
			f.refused = old.refused
		}
	}
	t.followers[id] = f
}

// gaveLead reports whether another node handed the lead of a term to this one, and a node
// has been there all the time since.
func (t *transport) gaveLead(id hraft.ServerID, term uint64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	f := t.followers[id]
	return t.given == term && !(f.term == term && f.away)
}

// answered notes what an answer to the leader says, or that there was none.
func (t *transport) answered(id hraft.ServerID, req *hraft.AppendEntriesRequest, resp *hraft.AppendEntriesResponse, err error) {
	ok := err == nil && resp.Success
	f := follower{term: req.Term, has: req.PrevLogEntry, fails: !ok, away: err != nil}
	if n := len(req.Entries); n > 0 {
		f.has = req.Entries[n-1].Index
	}
	if ok && f.has == 0 {
		return // a heartbeat: it does not say what the follower has
	}
	if err == nil && !ok {
		f.refused = req.PrevLogEntry
	}
	t.setFollower(id, f)
}

// SetHeartbeatHandler lets Close know which heartbeats Raft still handles. It does so on the
// goroutine of their connection, for which its shutdown does not wait. It begins with that only
// when this node follows: see becomes.
//
// If this node needs something, it says so in the answers: see need.
//
// NewRaft calls this after it has loaded a snapshot, and before it starts anything.
func (t *transport) SetHeartbeatHandler(handle func(hraft.RPC)) {
	if t.begins != nil {
		t.begins()
	}
	t.handle = func(rpc hraft.RPC) {
		t.heartbeats.RLock()
		defer t.heartbeats.RUnlock()
		if t.closed {
			return
		}
		if !t.follows.Load() {
			rpc.Respond(nil, errNoFollower) // the leader sends another one soon, which the main loop of Raft gets
			return
		}
		needs := noNeed
		if req, ok := rpc.Command.(*hraft.AppendEntriesRequest); ok && t.needs != nil {
			needs = t.needs(req.Term)
		}
		if needs == noNeed {
			handle(rpc)
			return
		}
		answer, given := rpc.RespChan, make(chan hraft.RPCResponse, 1)
		rpc.RespChan = given
		handle(rpc)
		select {
		case r := <-given:
			if resp, ok := r.Response.(*hraft.AppendEntriesResponse); ok && resp.Success {
				resp.LastLog |= uint64(needs) << needShift
			}
			answer <- r
		default: // Raft has shut down
		}
	}
}

var errNoFollower = errors.New("raft: this node has just begun to ask for votes")

// becomes is called with each new state of Raft, on the goroutine that has changed it. now returns the state
// as it is.
//
// A follower handles heartbeats while its main loop waits for the disk, so that it does not take its leader for
// dead. But a heartbeat can also change the term and the state, and the main loop of a leader or a candidate does not
// notice that at once. The leader would write its next command with the term of the leader that comes after it, and
// nobody could tell it from an entry of that one. The candidate would take a late vote for one in the
// new term, and lead in it together with the right leader. So their main loops get the heartbeats themselves.
func (t *transport) becomes(state hraft.RaftState, now func() hraft.RaftState) {
	if t.switches(now); state == hraft.Follower {
		return // this can be the goroutine of a heartbeat, which must not wait for itself
	}
	t.heartbeats.Lock() // waits for those that have begun before. One can have made this node a follower again
	defer t.heartbeats.Unlock()
	t.switches(now)
}

func (t *transport) switches(now func() hraft.RaftState) {
	t.switching.Lock()
	defer t.switching.Unlock()
	follows := now() == hraft.Follower
	if t.follows.Store(follows); follows {
		t.NetworkTransport.SetHeartbeatHandler(t.handle)
	} else {
		t.NetworkTransport.SetHeartbeatHandler(nil)
	}
}

// isHeartbeat says whether a request is only there to say that the leader still leads.
func isHeartbeat(req *hraft.AppendEntriesRequest) bool {
	return req.PrevLogEntry == 0 && req.LeaderCommitIndex == 0 && len(req.Entries) == 0
}

// Close comes after the shutdown of Raft, which takes no heartbeat any more. It waits for the
// last one: if that has a new term, Raft writes it to its store, which must still be open. The
// connections stay open, so more can come. They get no answer.
func (t *transport) Close() error {
	err := t.NetworkTransport.Close()
	t.heartbeats.Lock()
	defer t.heartbeats.Unlock()
	t.closed = true
	return err
}

var errLeadOver = errors.New("raft: this node does not lead any more")

// isOver says whether Raft makes a request for a lead that is over. That can be long after the end: if a follower does
// not answer, Raft waits for up to 10 seconds, and then reads the next entries for it, whatever has happened meanwhile. The
// log can have entries of the next leader by then, and a follower that has not heard of that one would mix them with its
// own.
func (t *transport) isOver(term uint64) bool { return t.term != nil && term < t.term() }

func (t *transport) AppendEntries(id hraft.ServerID, target hraft.ServerAddress, req *hraft.AppendEntriesRequest, resp *hraft.AppendEntriesResponse) error {
	if !isHeartbeat(req) && t.isOver(req.Term) {
		return errLeadOver
	}
	sent, after := time.Now(), t.gave.after(id, t.corrects(req))
	err := t.NetworkTransport.AppendEntries(id, target, after, resp)
	if err == nil && !resp.Success && resp.Term <= req.Term {
		t.gave.refused(id, after)
	}
	if err == nil && resp.Success && isHeartbeat(after) {
		now := heard{term: req.Term, needs: need(resp.LastLog >> needShift), lastLog: resp.LastLog & (1<<needShift - 1)}
		resp.LastLog = now.lastLog
		t.mu.Lock()
		if t.heard == nil {
			t.heard = make(map[hraft.ServerID]heard)
		}
		before := t.heard[id]
		t.heard[id] = now
		t.mu.Unlock()
		// A follower that asks only once has found a way on, for instance with the next entries.
		if now.needs.helps() && before.needs.helps() && before.term == now.term && t.asked != nil {
			t.asked(rowsRequest{id, target, req, now.lastLog, sent})
		}
	}
	t.answered(id, after, resp, err)
	return err
}

// RequestVote also notes the terms for which another node asks this one to take over: only
// then the request says that it is part of a transfer.
func (t *transport) RequestVote(id hraft.ServerID, target hraft.ServerAddress, req *hraft.RequestVoteRequest, resp *hraft.RequestVoteResponse) error {
	if req.LeadershipTransfer {
		t.mu.Lock()
		t.given = req.Term
		t.mu.Unlock()
	}
	right := *req
	if err := t.lastEntry(&right.LastLogIndex, &right.LastLogTerm); err != nil {
		return err
	}
	return t.NetworkTransport.RequestVote(id, target, &right, resp)
}

func (t *transport) RequestPreVote(id hraft.ServerID, target hraft.ServerAddress, req *hraft.RequestPreVoteRequest, resp *hraft.RequestPreVoteResponse) error {
	right := *req
	if err := t.lastEntry(&right.LastLogIndex, &right.LastLogTerm); err != nil {
		return err
	}
	return t.NetworkTransport.RequestPreVote(id, target, &right, resp)
}

// lastEntry corrects what this node says about its last entry when it asks for a vote.
func (t *transport) lastEntry(index, term *uint64) error {
	last, err := t.overlooked()
	if last != nil {
		*index, *term = last.index, last.term
	}
	return err
}

func (t *transport) InstallSnapshot(id hraft.ServerID, target hraft.ServerAddress, req *hraft.InstallSnapshotRequest, resp *hraft.InstallSnapshotResponse, data io.Reader) error {
	if t.isOver(req.Term) {
		return errLeadOver
	}
	t.setFollower(id, follower{term: req.Term, fails: true})
	return t.NetworkTransport.InstallSnapshot(id, target, req, resp, data)
}

func (t *transport) AppendEntriesPipeline(id hraft.ServerID, target hraft.ServerAddress) (hraft.AppendPipeline, error) {
	p, err := t.NetworkTransport.AppendEntriesPipeline(id, target)
	if err != nil {
		return nil, err
	}
	out := &pipeline{AppendPipeline: p, logs: t.logs, corrects: t.corrects, isOver: t.isOver, near: t.commitTimeout / 4, responses: make(chan hraft.AppendFuture), closed: make(chan struct{})}
	go out.pass(p.Consumer(), func(f hraft.AppendFuture) { t.answered(id, f.Request(), f.Response(), f.Error()) })
	return out, nil
}

// pipeline reads the responses of another one as soon as they are there, and keeps
// them until raft wants them.
//
// When a follower refuses entries, or knows a newer term, raft stops reading the
// responses, even while it sends more entries. A netPipeline of hashicorp/raft (1.7.3,
// 1.8.0) then waits for somebody to read a response, and the sender waits for the
// netPipeline. If the node still leads, that follower gets nothing any more, and in
// any case Raft.Shutdown never ends.
//
// It also makes raft leave the pipeline if a follower would get its entries faster without
// one: see AppendEntries.
type pipeline struct {
	hraft.AppendPipeline
	logs      hraft.LogStore
	corrects  func(*hraft.AppendEntriesRequest) *hraft.AppendEntriesRequest
	isOver    func(term uint64) bool
	near      time.Duration // a follower that takes no longer than this to answer is near
	responses chan hraft.AppendFuture
	closed    chan struct{}
	close     sync.Once

	sent     uint64
	answered atomic.Uint64
	took     atomic.Int64 // how long the last answer took
	last     atomic.Pointer[hraft.AppendEntriesRequest]
}

func (p *pipeline) Consumer() <-chan hraft.AppendFuture { return p.responses }

// raft sends at most fullRequest log entries at a time: Config.MaxAppendEntries. A follower
// that lacks more than farBehind of them is not just a moment behind.
const (
	fullRequest = 64
	farBehind   = 4 * fullRequest
)

// AppendEntries sends a request. In a pipeline raft does not wait for the answer before it
// sends the next one, but for a new entry, or else for Config.CommitMS. So when the clients
// stop to write, a follower that is far behind gets the rest in small pieces, however fast it
// is: 15,000 entries take half a minute. Without a pipeline the next request follows each
// answer. That is faster as soon as all requests are answered before raft sends another one,
// so then this one is the last. But the follower must be near: the clients can write again,
// and to one that is far away a pipeline can send twice as much.
func (p *pipeline) AppendEntries(req *hraft.AppendEntriesRequest, resp *hraft.AppendEntriesResponse) (hraft.AppendFuture, error) {
	if p.isOver(req.Term) {
		return nil, errLeadOver
	}
	req = p.corrects(req)
	if n := len(req.Entries); n >= fullRequest && p.sent > 0 && p.answered.Load() == p.sent && time.Duration(p.took.Load()) <= p.near {
		if last, err := p.logs.LastIndex(); err == nil && last > req.Entries[n-1].Index+farBehind {
			p.last.Store(req)
		}
	}
	p.sent++
	return p.AppendPipeline.AppendEntries(req, resp)
}

// refused is an answer that makes raft leave the pipeline. It sends the entries again.
type refused struct{ hraft.AppendFuture }

func (r refused) Response() *hraft.AppendEntriesResponse {
	resp := *r.AppendFuture.Response()
	resp.Success = false
	return &resp
}

func (p *pipeline) Close() error {
	p.close.Do(func() { close(p.closed) })
	return p.AppendPipeline.Close()
}

func (p *pipeline) pass(in <-chan hraft.AppendFuture, note func(hraft.AppendFuture)) {
	var waiting []hraft.AppendFuture
	for {
		var out chan hraft.AppendFuture // nil: nothing to pass on
		var first hraft.AppendFuture
		if len(waiting) > 0 {
			out, first = p.responses, waiting[0]
		}
		select {
		case response := <-in:
			note(response)
			if response.Request() == p.last.Load() {
				response = refused{response}
			}
			p.took.Store(int64(time.Since(response.Start())))
			p.answered.Add(1)
			waiting = append(waiting, response)
		case out <- first:
			waiting = waiting[1:]
		case <-p.closed:
			return
		}
	}
}
