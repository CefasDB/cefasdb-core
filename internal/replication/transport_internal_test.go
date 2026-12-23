package replication

import (
	"io"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
)

// TestPipelineWithoutAReader sends on after raft stopped reading the responses, as
// happens when a follower refuses entries.
func TestPipelineWithoutAReader(t *testing.T) {
	open := func() *hraft.NetworkTransport {
		tcp, err := hraft.NewTCPTransport("127.0.0.1:0", nil, 3, 5*time.Second, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tcp.Close() })
		return tcp
	}
	leader, follower := open(), open()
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
