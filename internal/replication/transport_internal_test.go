package replication

import (
	"io"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

func openTCP(t *testing.T) *hraft.NetworkTransport {
	t.Helper()
	tcp, err := hraft.NewTCPTransport("127.0.0.1:0", nil, 3, 5*time.Second, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tcp.Close() })
	return tcp
}

// TestCloseWaitsForAHeartbeat closes a node while Raft handles a heartbeat. The stores of the
// node are closed right after that, and Raft may still want to write a new term to one.
func TestCloseWaitsForAHeartbeat(t *testing.T) {
	leader, follower := openTCP(t), &transport{NetworkTransport: openTCP(t)}
	begun := make(chan struct{})
	var handled atomic.Bool
	follower.SetHeartbeatHandler(func(rpc hraft.RPC) {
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

// TestPipelineWithoutAReader sends on after raft stopped reading the responses, as
// happens when a follower refuses entries.
func TestPipelineWithoutAReader(t *testing.T) {
	leader, follower := openTCP(t), openTCP(t)
	go func() {
		for rpc := range follower.Consumer() {
			rpc.Respond(&hraft.AppendEntriesResponse{Success: false}, nil)
		}
	}()
	p, err := (&transport{NetworkTransport: leader}).AppendEntriesPipeline("follower", follower.LocalAddr())
	if err != nil {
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

// TestPipelineThatIsTooSlow: raft leaves a pipeline after an answer without success. It gets
// one for the first request that the follower would have got earlier without the pipeline.
func TestPipelineThatIsTooSlow(t *testing.T) {
	logs := hraft.NewInmemStore()
	const last = 10_000
	if err := logs.StoreLog(&hraft.Log{Index: last}); err != nil {
		t.Fatal(err)
	}
	inner, took := fakePipeline{make(chan hraft.AppendFuture)}, time.Duration(0)
	p := &pipeline{AppendPipeline: inner, logs: logs, near: time.Minute, responses: make(chan hraft.AppendFuture), closed: make(chan struct{})}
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
