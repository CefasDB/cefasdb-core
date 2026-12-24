package replication

import (
	"io"
	"sync"
	"sync/atomic"
	"time"

	hraft "github.com/hashicorp/raft"
)

// transport is a network transport that remembers what the followers have, and whose
// pipelines do not get stuck.
type transport struct {
	*hraft.NetworkTransport
	logs          hraft.LogStore // of this node
	commitTimeout time.Duration

	mu        sync.Mutex
	followers map[hraft.ServerID]follower
	given     uint64 // the last term that this node was asked to lead

	heartbeats sync.RWMutex // held for reading while Raft handles one
}

// follower is what a follower last told the leader of a term.
type follower struct {
	term  uint64
	has   uint64 // the last log entry that it confirmed
	fails bool   // it did not answer, or refused, or needs a snapshot
	away  bool   // it did not answer at some time in this term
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
	if old := t.followers[id]; old.away && old.term == f.term {
		f.away = true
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
	t.setFollower(id, f)
}

// SetHeartbeatHandler lets Close know which heartbeats Raft still handles. It does so on the
// goroutine of their connection, for which its shutdown does not wait.
func (t *transport) SetHeartbeatHandler(handle func(hraft.RPC)) {
	t.NetworkTransport.SetHeartbeatHandler(func(rpc hraft.RPC) {
		t.heartbeats.RLock()
		defer t.heartbeats.RUnlock()
		handle(rpc)
	})
}

// Close comes after the shutdown of Raft, which takes no heartbeat any more. It waits for the
// last one: if that has a new term, Raft writes it to its store, which must still be open.
func (t *transport) Close() error {
	err := t.NetworkTransport.Close()
	t.heartbeats.Lock()
	defer t.heartbeats.Unlock()
	return err
}

func (t *transport) AppendEntries(id hraft.ServerID, target hraft.ServerAddress, req *hraft.AppendEntriesRequest, resp *hraft.AppendEntriesResponse) error {
	err := t.NetworkTransport.AppendEntries(id, target, req, resp)
	t.answered(id, req, resp, err)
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
	return t.NetworkTransport.RequestVote(id, target, req, resp)
}

func (t *transport) InstallSnapshot(id hraft.ServerID, target hraft.ServerAddress, req *hraft.InstallSnapshotRequest, resp *hraft.InstallSnapshotResponse, data io.Reader) error {
	t.setFollower(id, follower{term: req.Term, fails: true})
	return t.NetworkTransport.InstallSnapshot(id, target, req, resp, data)
}

func (t *transport) AppendEntriesPipeline(id hraft.ServerID, target hraft.ServerAddress) (hraft.AppendPipeline, error) {
	p, err := t.NetworkTransport.AppendEntriesPipeline(id, target)
	if err != nil {
		return nil, err
	}
	out := &pipeline{AppendPipeline: p, logs: t.logs, near: t.commitTimeout / 4, responses: make(chan hraft.AppendFuture), closed: make(chan struct{})}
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
