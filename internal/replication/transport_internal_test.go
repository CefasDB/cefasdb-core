package replication

import (
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// asItIs is for a node whose last snapshot is right.
func asItIs(req *hraft.AppendEntriesRequest) *hraft.AppendEntriesRequest { return req }

func openTCP(t *testing.T) *hraft.NetworkTransport {
	t.Helper()
	tcp, err := hraft.NewTCPTransport("127.0.0.1:0", nil, 3, 5*time.Second, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tcp.Close() })
	return tcp
}

// followsWith lets a transport without Raft handle heartbeats, as a follower does.
func (t *transport) followsWith(handle func(hraft.RPC)) {
	t.SetHeartbeatHandler(handle)
	t.becomes(hraft.Follower, func() hraft.RaftState { return hraft.Follower })
}

// TestCloseWaitsForAHeartbeat closes a node while Raft handles a heartbeat. The stores of the
// node are closed right after that, and Raft may still want to write a new term to one.
func TestCloseWaitsForAHeartbeat(t *testing.T) {
	leader, follower := openTCP(t), &transport{NetworkTransport: openTCP(t)}
	begun := make(chan struct{})
	var handled atomic.Bool
	follower.followsWith(func(rpc hraft.RPC) {
		close(begun)
		time.Sleep(100 * time.Millisecond)
		handled.Store(true)
		rpc.Respond(new(hraft.AppendEntriesResponse), nil)
	})
	go func() {
		heartbeat := &hraft.AppendEntriesRequest{RPCHeader: hraft.RPCHeader{Addr: []byte("leader")}, Term: 1}
		_ = leader.AppendEntries("follower", follower.LocalAddr(), heartbeat, new(hraft.AppendEntriesResponse))
	}()
	<-begun
	if err := follower.Close(); err != nil || !handled.Load() {
		t.Errorf("the transport is closed, with the error %v, but Raft has handled the heartbeat: %v", err, handled.Load())
	}
}

// TestHeartbeatAfterClose: the connections of a closed transport stay open, so another heartbeat can come. The stores of the
// node are closed by then, so nobody may look into them any more.
func TestHeartbeatAfterClose(t *testing.T) {
	var asked, handled atomic.Int32
	leader, follower := openTCP(t), &transport{NetworkTransport: openTCP(t), needs: func(uint64) need {
		asked.Add(1)
		return noNeed
	}}
	follower.followsWith(func(rpc hraft.RPC) {
		handled.Add(1)
		rpc.Respond(new(hraft.AppendEntriesResponse), nil)
	})
	addr := follower.LocalAddr()
	beat := func() error {
		heartbeat := &hraft.AppendEntriesRequest{RPCHeader: hraft.RPCHeader{Addr: []byte("leader")}, Term: 1}
		return leader.AppendEntries("follower", addr, heartbeat, new(hraft.AppendEntriesResponse))
	}
	if err := beat(); err != nil {
		t.Fatal(err)
	}
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	if err := beat(); err == nil {
		t.Error("a node answers after it has closed")
	}
	if asked.Load() != 1 || handled.Load() != 1 {
		t.Errorf("the node has looked at %d heartbeats, and handled %d, want 1", asked.Load(), handled.Load())
	}
}

// TestFollowerAsksForRows: the answer to a heartbeat says that a follower needs rows, and Raft on
// neither side sees that.
func TestFollowerAsksForRows(t *testing.T) {
	needs := noNeed
	answers := hraft.AppendEntriesResponse{Term: 3, LastLog: 20, Success: true}
	events := make(chan string, 20)
	var terms, sent []uint64
	follower := &transport{NetworkTransport: openTCP(t), needs: func(term uint64) need { terms = append(terms, term); return needs }, begins: func() { events <- "begins" }}
	follower.followsWith(func(rpc hraft.RPC) {
		defer func() { events <- "heartbeat" }()
		if answers.Term == 0 { // Raft has shut down
			return
		}
		resp := answers
		rpc.Respond(&resp, nil)
	})
	var asked []rowsRequest
	tcp, err := hraft.NewTCPTransport("127.0.0.1:0", nil, 3, 300*time.Millisecond, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	leader := &transport{NetworkTransport: tcp, corrects: asItIs, asked: func(r rowsRequest) { asked = append(asked, r) }}
	send := func(req hraft.AppendEntriesRequest) (hraft.AppendEntriesResponse, error) {
		var resp hraft.AppendEntriesResponse
		req.RPCHeader = hraft.RPCHeader{Addr: []byte("leader")}
		if req.PrevLogEntry == 0 {
			sent = append(sent, req.Term)
		}
		err := leader.AppendEntries("n2", follower.LocalAddr(), &req, &resp)
		return resp, err
	}
	// The leader acts on the second request in a row: the first can be about to settle.
	for i, step := range []struct {
		needs need
		asks  bool
	}{{noNeed, false}, {needRows, false}, {needRows, true}, {needMembers, true}, {needMembers, true}, {noNeed, false}, {needMembers, false}, {needLog, false}, {needRows, false}, {needRows, true}, {noNeed, false}} {
		needs, asked = step.needs, nil
		before := time.Now()
		if resp, err := send(hraft.AppendEntriesRequest{Term: 3}); err != nil || !reflect.DeepEqual(resp, answers) {
			t.Errorf("answer %d: Raft gets %+v (%v), want %+v", i, resp, err, answers)
		}
		if got := leader.lastHeard("n2"); got != (heard{term: 3, needs: needs, lastLog: 20}) {
			t.Errorf("answer %d: the leader heard %+v", i, got)
		}
		switch {
		case !step.asks && len(asked) > 0:
			t.Errorf("answer %d: the leader is asked for rows: %+v", i, asked)
		case step.asks && (len(asked) != 1 || asked[0].from != "n2" || asked[0].addr != follower.LocalAddr() || asked[0].lastLog != 20 ||
			asked[0].heartbeat.Term != 3 || asked[0].sent.Before(before)):
			t.Errorf("answer %d: the leader is asked for rows: %+v", i, asked)
		}
	}
	needs, asked = needRows, nil
	for _, term := range []uint64{3, 4, 4} { // the first one was for another leader
		answers.Term = term
		if _, err := send(hraft.AppendEntriesRequest{Term: term}); err != nil {
			t.Fatal(err)
		}
	}
	if len(asked) != 1 || asked[0].heartbeat.Term != 4 {
		t.Errorf("a new leader is asked for rows: %+v", asked)
	}
	if got := leader.lastHeard("n3"); got != (heard{}) {
		t.Errorf("the leader heard %+v from a node that said nothing", got)
	}

	asked = nil
	answers = hraft.AppendEntriesResponse{Term: 5, LastLog: 20} // it knows a newer leader
	if resp, err := send(hraft.AppendEntriesRequest{Term: 4}); err != nil || !reflect.DeepEqual(resp, answers) || len(asked) > 0 {
		t.Errorf("Raft gets the answer %+v (%v), and the leader is asked for rows: %v", resp, err, asked)
	}
	answers = hraft.AppendEntriesResponse{}
	if _, err := send(hraft.AppendEntriesRequest{Term: 4}); err == nil || len(asked) > 0 {
		t.Errorf("a node that has shut down answers (%v), and asks for rows: %v", err, asked)
	}
	if got := <-events; got != "begins" {
		t.Errorf("the first event is %q", got)
	}
	for range sent {
		<-events // of the last heartbeat there is no answer that says when it is over
	}
	if !slices.Equal(terms, sent) {
		t.Errorf("the follower has looked at its needs for the terms %v, want %v", terms, sent)
	}

	// With entries, the same answer means something else.
	go func() {
		for rpc := range follower.Consumer() {
			rpc.Respond(&hraft.AppendEntriesResponse{Term: 3, NoRetryBackoff: true, LastLog: 7}, nil)
		}
	}()
	leader.gave.note("n2", rowsAt{3, place{5, 3}})
	for i, prev := range []uint64{4, 3} {
		resp, err := send(hraft.AppendEntriesRequest{Term: 3, PrevLogEntry: prev, PrevLogTerm: 2, LeaderCommitIndex: 9})
		if err != nil || !resp.NoRetryBackoff || len(asked) > 0 {
			t.Errorf("Raft gets the answer %+v (%v), and the leader is asked for rows: %v", resp, err, asked)
		}
		if got, want := leader.follower("n2").refused, []uint64{5, 3}[i]; got != want {
			t.Errorf("the follower refused entry %d, want %d: it was asked for the one where its rows end first", got, want)
		}
	}
	if len(leader.gave.to) > 0 {
		t.Error("the follower refused what comes after its rows, and the leader still relies on them")
	}
	if f := leader.follower("n2"); !f.fails || f.has != 3 {
		t.Errorf("the leader takes the follower for %+v", f)
	}
}

// TestRefusedEntries: a leader remembers how far it has gone back in its log for a follower, until that
// takes some entries.
func TestRefusedEntries(t *testing.T) {
	follower := openTCP(t)
	leader := &transport{NetworkTransport: openTCP(t), corrects: asItIs}
	var answer error
	resp := hraft.AppendEntriesResponse{Term: 3, LastLog: 20}
	follower.SetHeartbeatHandler(func(rpc hraft.RPC) {
		rpc.Respond(&hraft.AppendEntriesResponse{Term: 3, LastLog: 20, Success: true}, nil)
	})
	go func() {
		for rpc := range follower.Consumer() {
			given := resp
			rpc.Respond(&given, answer)
		}
	}()
	for i, step := range []struct {
		term, prev uint64
		takes      bool
		fails      error
		want       uint64
	}{
		{3, 0, true, nil, 0}, // a heartbeat
		{3, 9, false, nil, 9},
		{3, 8, false, nil, 8},
		{3, 0, true, nil, 8},
		{3, 7, false, errors.New("no answer"), 8},
		{3, 7, true, nil, 0},
		{3, 6, false, errors.New("no answer"), 0},
		{4, 5, false, nil, 0}, // it has not heard of this follower in the new term
		{4, 0, true, nil, 5},
		{5, 0, true, nil, 0},
	} {
		resp.Success, answer = step.takes, step.fails
		req := hraft.AppendEntriesRequest{RPCHeader: hraft.RPCHeader{Addr: []byte("leader")}, Term: step.term, PrevLogEntry: step.prev}
		if step.prev > 0 {
			req.LeaderCommitIndex = 1
		}
		if err := leader.AppendEntries("n2", follower.LocalAddr(), &req, new(hraft.AppendEntriesResponse)); (err != nil) != (step.fails != nil) {
			t.Fatalf("step %d: %v", i, err)
		}
		if got := leader.lastHeard("n2").refused; got != step.want {
			t.Errorf("step %d: the follower has refused entry %d, want %d", i, got, step.want)
		}
	}
}

// TestRequestsOfAFormerLead: Raft can still make requests for a lead that is over, from a log that has changed since. Nobody
// gets them.
func TestRequestsOfAFormerLead(t *testing.T) {
	follower, term := openTCP(t), uint64(3)
	var got atomic.Int64
	follower.SetHeartbeatHandler(func(rpc hraft.RPC) { rpc.Respond(&hraft.AppendEntriesResponse{Term: 3, Success: true}, nil) })
	go func() {
		for rpc := range follower.Consumer() {
			got.Add(1)
			if _, ok := rpc.Command.(*hraft.InstallSnapshotRequest); ok {
				_, err := io.Copy(io.Discard, rpc.Reader)
				rpc.Respond(&hraft.InstallSnapshotResponse{Term: 3, Success: true}, err)
			} else {
				rpc.Respond(&hraft.AppendEntriesResponse{Term: 3, Success: true}, nil)
			}
		}
	}()
	leader := &transport{NetworkTransport: openTCP(t), logs: hraft.NewInmemStore(), corrects: asItIs, term: func() uint64 { return term }}
	p, err := leader.AppendEntriesPipeline("n2", follower.LocalAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	header := hraft.RPCHeader{Addr: []byte("leader")}
	entries := &hraft.AppendEntriesRequest{RPCHeader: header, Term: 3, PrevLogEntry: 5, PrevLogTerm: 3, Entries: []*hraft.Log{{Index: 6, Term: 3}}}
	requests := map[string]func() error{
		"entries": func() error {
			return leader.AppendEntries("n2", follower.LocalAddr(), entries, new(hraft.AppendEntriesResponse))
		},
		"entries in a pipeline": func() error {
			_, err := p.AppendEntries(entries, new(hraft.AppendEntriesResponse))
			if err == nil {
				<-p.Consumer()
			}
			return err
		},
		"a snapshot": func() error {
			return leader.InstallSnapshot("n2", follower.LocalAddr(), &hraft.InstallSnapshotRequest{RPCHeader: header, Term: 3, Size: 4}, new(hraft.InstallSnapshotResponse), strings.NewReader("rows"))
		},
	}
	heartbeat := func() {
		t.Helper()
		if err := leader.AppendEntries("n2", follower.LocalAddr(), &hraft.AppendEntriesRequest{RPCHeader: header, Term: 3}, new(hraft.AppendEntriesResponse)); err != nil {
			t.Errorf("a heartbeat: %v", err) // has nothing from the log
		}
	}
	for what, send := range requests {
		term = 3
		got.Store(0)
		if err := send(); err != nil || got.Load() != 1 {
			t.Errorf("%s: %v, the follower gets %d", what, err, got.Load())
		}
		heartbeat()
		term = 4
		was := leader.follower("n2")
		if err := send(); !errors.Is(err, errLeadOver) || got.Load() != 1 {
			t.Errorf("%s after the lead: %v, the follower gets %d", what, err, got.Load()-1)
		}
		if is := leader.follower("n2"); is != was {
			t.Errorf("%s after the lead: the follower is %+v, and was %+v", what, is, was)
		}
		heartbeat()
	}
}

// TestPipelineWithoutAReader sends on after raft stopped reading the responses, as
// happens when a follower refuses entries.
func TestPipelineWithoutAReader(t *testing.T) {
	leader, follower := openTCP(t), openTCP(t)
	go func() {
		for rpc := range follower.Consumer() {
			rpc.Respond(&hraft.AppendEntriesResponse{Success: false}, nil)
		}
	}()
	var p hraft.AppendPipeline
	if err := waitUntil(func() (err error) { // the system can lack a free port for a moment
		p, err = (&transport{NetworkTransport: leader, corrects: asItIs}).AppendEntriesPipeline("follower", follower.LocalAddr())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	const n = 20
	sent := make(chan error, n)
	go func() {
		for i := range n {
			_, err := p.AppendEntries(&hraft.AppendEntriesRequest{Term: uint64(i)}, new(hraft.AppendEntriesResponse))
			sent <- err
		}
	}()
	deadline := time.After(10 * time.Second)
	for i := range n {
		select {
		case err := <-sent:
			if err != nil {
				t.Fatal(err)
			}
		case <-deadline:
			t.Fatalf("the sender is stuck after %d of %d requests", i, n)
		}
	}
	for i := range n {
		select {
		case response := <-p.Consumer():
			if got := response.Request().Term; got != uint64(i) {
				t.Fatalf("response %d is that of request %d", i, got)
			}
		case <-deadline:
			t.Fatalf("%d of %d responses", i, n)
		}
	}
	for range 2 {
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p.AppendEntries(new(hraft.AppendEntriesRequest), new(hraft.AppendEntriesResponse)); err == nil {
		t.Error("a closed pipeline takes a request")
	}
}

// fakePipeline takes every request, and answers when the test does.
type fakePipeline struct{ answers chan hraft.AppendFuture }

func (p fakePipeline) AppendEntries(req *hraft.AppendEntriesRequest, _ *hraft.AppendEntriesResponse) (hraft.AppendFuture, error) {
	return fakeAnswer{req: req}, nil
}
func (p fakePipeline) Consumer() <-chan hraft.AppendFuture { return p.answers }
func (fakePipeline) Close() error                          { return nil }

type fakeAnswer struct {
	hraft.AppendFuture
	req  *hraft.AppendEntriesRequest
	took time.Duration
}

func (a fakeAnswer) Start() time.Time                     { return time.Now().Add(-a.took) }
func (a fakeAnswer) Request() *hraft.AppendEntriesRequest { return a.req }
func (fakeAnswer) Response() *hraft.AppendEntriesResponse {
	return &hraft.AppendEntriesResponse{Term: 1, Success: true}
}

// TestFollowersGetTheRightTerm: Raft may take the term of the entry before a request from a snapshot
// with lost writes. See history.corrects.
func TestFollowersGetTheRightTerm(t *testing.T) {
	follower, got := openTCP(t), make(chan uint64, 1)
	go func() {
		for rpc := range follower.Consumer() {
			got <- rpc.Command.(*hraft.AppendEntriesRequest).PrevLogTerm
			rpc.Respond(&hraft.AppendEntriesResponse{Term: 9, Success: true}, nil)
		}
	}()
	leader := &transport{NetworkTransport: openTCP(t), logs: hraft.NewInmemStore(), corrects: func(req *hraft.AppendEntriesRequest) *hraft.AppendEntriesRequest {
		right := *req
		right.PrevLogTerm = 8
		return &right
	}}
	req := &hraft.AppendEntriesRequest{RPCHeader: hraft.RPCHeader{Addr: []byte("leader")}, Term: 9, PrevLogEntry: 5, PrevLogTerm: 3, Entries: []*hraft.Log{{Index: 6, Term: 9}}}
	if err := leader.AppendEntries("n2", follower.LocalAddr(), req, new(hraft.AppendEntriesResponse)); err != nil {
		t.Fatal(err)
	}
	if term := <-got; term != 8 {
		t.Errorf("the follower gets term %d", term)
	}
	p, err := leader.AppendEntriesPipeline("n2", follower.LocalAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.AppendEntries(req, new(hraft.AppendEntriesResponse)); err != nil {
		t.Fatal(err)
	}
	if term := <-got; term != 8 {
		t.Errorf("the follower gets term %d in a pipeline", term)
	}
}

// TestPipelineThatIsTooSlow: raft leaves a pipeline after an answer without success. It gets
// one for the first request that the follower would have got earlier without the pipeline.
func TestPipelineThatIsTooSlow(t *testing.T) {
	logs := hraft.NewInmemStore()
	const last = 10_000
	if err := logs.StoreLog(&hraft.Log{Index: last}); err != nil {
		t.Fatal(err)
	}
	inner, took := fakePipeline{make(chan hraft.AppendFuture)}, time.Duration(0)
	p := &pipeline{AppendPipeline: inner, logs: logs, corrects: asItIs, isOver: func(uint64) bool { return false }, near: time.Minute, responses: make(chan hraft.AppendFuture), closed: make(chan struct{})}
	defer p.Close()
	noted := 0
	go p.pass(inner.answers, func(f hraft.AppendFuture) {
		if f.Response().Success { // what the follower really said
			noted++
		}
	})
	var open []hraft.AppendFuture
	send := func(entries int, lacks uint64) { // which the follower lacks after them
		t.Helper()
		req := &hraft.AppendEntriesRequest{Term: 1}
		for i := range entries {
			req.Entries = append(req.Entries, &hraft.Log{Index: last - lacks - uint64(entries-1-i)})
		}
		future, err := p.AppendEntries(req, new(hraft.AppendEntriesResponse))
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, future)
	}
	answered := 0
	answer := func(what string, stays bool) {
		t.Helper()
		inner.answers <- fakeAnswer{req: open[0].Request(), took: took}
		got := <-p.Consumer()
		if resp := got.Response(); resp.Success != stays || resp.Term != 1 || got.Request() != open[0].Request() {
			t.Errorf("%s: the answer is %+v, want success %v", what, resp, stays)
		}
		if answered++; noted != answered {
			t.Errorf("%s: %d of %d answers noted", what, noted, answered)
		}
		open = open[1:]
	}
	send(fullRequest, 5000)
	answer("the first request", true)
	send(fullRequest, 5000)
	answer("a request after all answers", false)
	send(fullRequest, farBehind+1)
	answer("one that leaves out many entries", false)
	send(fullRequest, farBehind)
	answer("one that leaves out fewer", true)
	send(fullRequest-1, 5000)
	answer("one that has room for more", true)
	send(1, 0)
	send(fullRequest, 5000)
	answer("a small one", true)
	answer("one before the last answer", true)
	took = 2 * time.Minute
	send(fullRequest, 5000)
	answer("a request after all answers again", false)
	send(fullRequest, 5000)
	answer("one to a follower that is far away", true)
	took = 0
	send(fullRequest, 5000)
	answer("one more", true)
	send(fullRequest, 5000)
	answer("one to a follower that is near again", false)
}
