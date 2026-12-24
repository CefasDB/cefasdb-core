package replication

import (
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// A puppet is a voter without Raft. The test says what it answers.
type puppet struct {
	*hraft.NetworkTransport
	header hraft.RPCHeader
	votes  func(term uint64) bool // whether it wants the node to lead
}

// openPuppets returns a server that has not started yet, and two voters, which let it lead and take its entries.
func openPuppets(t *testing.T) (node *testServer, others [2]*puppet) {
	t.Helper()
	addrs := freeAddrs(t, 3)
	node = &testServer{t: t, id: "n0", dir: t.TempDir(), addrs: addrs}
	for i, id := range []string{"n1", "n2"} {
		tcp, err := hraft.NewTCPTransport(addrs[id], nil, 3, 5*time.Second, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tcp.Close() })
		others[i] = &puppet{tcp, hraft.RPCHeader{ProtocolVersion: hraft.ProtocolVersionMax, ID: []byte(id), Addr: []byte(addrs[id])}, func(uint64) bool { return true }}
	}
	return node, others
}

func (p *puppet) answers() {
	for rpc := range p.Consumer() {
		switch req := rpc.Command.(type) {
		case *hraft.RequestPreVoteRequest:
			rpc.Respond(&hraft.RequestPreVoteResponse{RPCHeader: p.header, Term: req.Term, Granted: true}, nil)
		case *hraft.RequestVoteRequest:
			rpc.Respond(&hraft.RequestVoteResponse{RPCHeader: p.header, Term: req.Term, Granted: p.votes(req.Term)}, nil)
		case *hraft.AppendEntriesRequest:
			resp := &hraft.AppendEntriesResponse{RPCHeader: p.header, Term: req.Term, LastLog: req.PrevLogEntry, Success: true}
			if n := len(req.Entries); n > 0 {
				resp.LastLog = req.Entries[n-1].Index
			}
			rpc.Respond(resp, nil)
		}
	}
}

// leads sends the node a request of the leader of a term, and returns how to wait for the answer.
func (p *puppet) leads(node *testServer, req hraft.AppendEntriesRequest) (answer func(within time.Duration) *hraft.AppendEntriesResponse) {
	req.RPCHeader = p.header
	answered := make(chan *hraft.AppendEntriesResponse, 1)
	go func() {
		resp := new(hraft.AppendEntriesResponse)
		if err := p.AppendEntries("n0", hraft.ServerAddress(node.addrs["n0"]), &req, resp); err != nil {
			node.t.Logf("the leader of term %d gets the error %v", req.Term, err)
			resp = nil
		}
		answered <- resp
	}()
	return func(within time.Duration) *hraft.AppendEntriesResponse {
		select {
		case resp := <-answered:
			answered <- resp
			return resp
		case <-time.After(within):
			return nil
		}
	}
}

// noEntryOf fails if the node has written something as if it led in a term of another leader.
func (s *testServer) noEntryOf(term uint64) {
	s.t.Helper()
	logs := s.raft.trans.logs
	last, err := logs.LastIndex()
	if err != nil {
		s.t.Fatal(err)
	}
	var entry hraft.Log
	if err := logs.GetLog(last, &entry); err != nil {
		s.t.Fatal(err)
	}
	if entry.Term >= term {
		s.t.Errorf("%s has written entry %v, but another node leads in term %d", s.id, placeOf(&entry), term)
	}
}

func (s *testServer) waitForLead(after uint64) (term uint64) {
	s.t.Helper()
	if err := waitUntil(func() error {
		if term = s.raft.Term(); !s.raft.IsLeader() || term <= after {
			return ErrNotLeader
		}
		return nil
	}); err != nil {
		s.t.Fatal(err)
	}
	return term
}

// TestHeartbeatOfTheNextLeader: the first heartbeat of another leader comes to one that does not know of it yet, because it
// waits for a command, or for its disk. What it writes after that must not look like an entry of the other one.
func TestHeartbeatOfTheNextLeader(t *testing.T) {
	t.Parallel()
	node, others := openPuppets(t)
	for _, other := range others {
		go other.answers()
	}
	node.start(nil)
	defer node.stop()
	next, disk := others[1], &node.raft.trans.logs.(*logStore).mu

	term := node.waitForLead(0)
	if resp := next.leads(node, hraft.AppendEntriesRequest{Term: term + 1})(5 * time.Second); resp == nil || !resp.Success {
		t.Fatalf("the next leader hears %+v", resp)
	}
	if err := node.raft.raft.Barrier(5 * time.Second).Error(); err == nil {
		t.Error("a former leader takes a command")
	}
	node.noEntryOf(term + 1)

	term = node.waitForLead(term + 1)
	disk.Lock()
	command := node.raft.raft.Barrier(5 * time.Second) // now the main loop of Raft has it
	answer := next.leads(node, hraft.AppendEntriesRequest{Term: term + 1})
	if resp := answer(100 * time.Millisecond); resp != nil || node.raft.Term() != term {
		t.Errorf("the leader of term %d is in term %d while it writes, and answers %+v", term, node.raft.Term(), resp)
	}
	disk.Unlock()
	if resp := answer(5 * time.Second); resp == nil || !resp.Success {
		t.Fatalf("the next leader hears %+v", resp)
	}
	_ = command.Error() // it can be certain, or not
	node.noEntryOf(term + 1)

	node.followsWhileItWrites(next, term+1)
}

// TestHeartbeatWhileAFollowerWrites: a follower that waits for its disk still handles the heartbeats of its leader, from
// the start.
func TestHeartbeatWhileAFollowerWrites(t *testing.T) {
	t.Parallel()
	node, others := openPuppets(t)
	node.start(nil)
	defer node.stop()
	node.followsWhileItWrites(others[0], 2)
}

func (s *testServer) followsWhileItWrites(leader *puppet, term uint64) {
	s.t.Helper()
	disk := &s.raft.trans.logs.(*logStore).mu
	last := s.raft.raft.LastIndex()
	var end hraft.Log
	if err := s.raft.trans.logs.GetLog(last, &end); err != nil {
		s.t.Fatal(err)
	}
	disk.Lock()
	entry := &hraft.Log{Index: last + 1, Term: term, Type: hraft.LogNoop}
	takes := leader.leads(s, hraft.AppendEntriesRequest{Term: term, PrevLogEntry: last, PrevLogTerm: end.Term, Entries: []*hraft.Log{entry}, LeaderCommitIndex: 1})
	if resp := takes(50 * time.Millisecond); resp != nil {
		s.t.Errorf("the follower answers before the entry is in its log: %+v", resp)
	}
	resp := leader.leads(s, hraft.AppendEntriesRequest{Term: term})(5 * time.Second)
	disk.Unlock()
	if resp == nil || !resp.Success {
		s.t.Errorf("a follower that waits for its disk answers a heartbeat with %+v", resp)
	}
	if resp := takes(5 * time.Second); resp == nil || !resp.Success {
		s.t.Errorf("the follower does not take an entry: %+v", resp)
	}
}

// TestLateVote: a node wants to lead. Before it has the vote of one of the others, that one votes for the third in the
// next term, and the first heartbeat of the third comes. Then the late vote comes. It counts only for the term it was for,
// or else two nodes would lead in the same one.
func TestLateVote(t *testing.T) {
	t.Parallel()
	node, others := openPuppets(t)
	wants, votes := make(chan uint64, 1), make(chan struct{})
	others[0].votes = func(term uint64) bool {
		select {
		case wants <- term:
			<-votes
			return true
		default:
			return false
		}
	}
	others[1].votes = func(uint64) bool { return false }
	for _, other := range others {
		go other.answers()
	}
	node.start(nil)
	defer node.stop()
	next := <-wants + 1
	if resp := others[1].leads(node, hraft.AppendEntriesRequest{Term: next})(5 * time.Second); resp == nil || !resp.Success || resp.Term != next {
		t.Errorf("the leader of term %d hears %+v", next, resp)
	}
	wants <- 0 // no more votes
	close(votes)
	for until := time.Now().Add(150 * time.Millisecond); time.Now().Before(until); time.Sleep(time.Millisecond) {
		if node.raft.raft.State() == hraft.Leader && node.raft.Term() == next {
			t.Fatalf("two nodes lead in term %d", next)
		}
	}
}

// TestFollowsAgain: a node wants to lead while it still handles a heartbeat, which makes it a follower again. It must wait for
// that one before it goes on, but not the other way round. After that, it must handle heartbeats as before. Raft does not
// always say that the state has changed, because it has looked at the old one before.
func TestFollowsAgain(t *testing.T) {
	for _, says := range []bool{false, true} {
		t.Run(fmt.Sprintf("Raft says so %v", says), func(t *testing.T) {
			t.Parallel()
			var state atomic.Uint32
			now := func() hraft.RaftState { return hraft.RaftState(state.Load()) }
			leader, node := openTCP(t), &transport{NetworkTransport: openTCP(t)}
			begun, wants := make(chan struct{}), make(chan struct{})
			var handled atomic.Int32
			node.SetHeartbeatHandler(func(rpc hraft.RPC) {
				if handled.Load() == 0 {
					close(begun)
					<-wants
					time.Sleep(50 * time.Millisecond)
					if state.Store(uint32(hraft.Follower)); says {
						node.becomes(hraft.Follower, now)
					}
				}
				handled.Add(1)
				rpc.Respond(&hraft.AppendEntriesResponse{Success: true}, nil)
			})
			beat := func() (resp hraft.AppendEntriesResponse, err error) {
				heartbeat := &hraft.AppendEntriesRequest{RPCHeader: hraft.RPCHeader{Addr: []byte("leader")}, Term: 1}
				err = leader.AppendEntries("node", node.LocalAddr(), heartbeat, &resp)
				return resp, err
			}
			node.becomes(hraft.Follower, now)
			answered := make(chan error, 1)
			go func() {
				_, err := beat()
				answered <- err
			}()
			select {
			case <-begun:
			case <-time.After(5 * time.Second):
				t.Fatal("a follower does not handle a heartbeat")
			}
			state.Store(uint32(hraft.Candidate))
			close(wants)
			waited := make(chan int32, 1)
			go func() {
				node.becomes(hraft.Candidate, now)
				waited <- handled.Load()
			}()
			for range 2 {
				select {
				case err := <-answered:
					if err != nil {
						t.Error(err)
					}
				case n := <-waited:
					if n != 1 {
						t.Error("the node goes on as a candidate before it has handled the heartbeat")
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the heartbeat and the node wait for each other")
				}
			}
			if resp, err := beat(); err != nil || !resp.Success || handled.Load() != 2 {
				t.Errorf("the node follows, but does not handle a heartbeat: %+v, %v", resp, err)
			}

			state.Store(uint32(hraft.Candidate))
			node.becomes(hraft.Candidate, now)
			late := make(chan hraft.RPCResponse, 1) // for a heartbeat that has come just before that
			node.handle(hraft.RPC{Command: new(hraft.AppendEntriesRequest), RespChan: late})
			if resp := <-late; resp.Error == nil || handled.Load() != 2 {
				t.Errorf("a candidate handles a heartbeat outside of the main loop of Raft: %+v", resp)
			}
		})
	}
}
