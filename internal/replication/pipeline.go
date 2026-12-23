package replication

import (
	"sync"

	hraft "github.com/hashicorp/raft"
)

// transport is a network transport whose pipelines do not get stuck.
//
// When a follower refuses entries, or knows a newer term, raft stops reading the
// responses of the pipeline to it, even while it sends more entries. A netPipeline of
// hashicorp/raft (1.7.3, 1.8.0) then waits for somebody to read a response, and the
// sender waits for the netPipeline. If the node still leads, that follower gets
// nothing any more, and in any case Raft.Shutdown never ends.
type transport struct{ *hraft.NetworkTransport }

func (t transport) AppendEntriesPipeline(id hraft.ServerID, target hraft.ServerAddress) (hraft.AppendPipeline, error) {
	p, err := t.NetworkTransport.AppendEntriesPipeline(id, target)
	if err != nil {
		return nil, err
	}
	out := &pipeline{AppendPipeline: p, responses: make(chan hraft.AppendFuture), closed: make(chan struct{})}
	go out.pass(p.Consumer())
	return out, nil
}

// pipeline reads the responses of another one as soon as they are there, and keeps
// them until raft wants them.
type pipeline struct {
	hraft.AppendPipeline
	responses chan hraft.AppendFuture
	closed    chan struct{}
	close     sync.Once
}

func (p *pipeline) Consumer() <-chan hraft.AppendFuture { return p.responses }

func (p *pipeline) Close() error {
	p.close.Do(func() { close(p.closed) })
	return p.AppendPipeline.Close()
}

func (p *pipeline) pass(in <-chan hraft.AppendFuture) {
	var waiting []hraft.AppendFuture
	for {
		var out chan hraft.AppendFuture // nil: nothing to pass on
		var first hraft.AppendFuture
		if len(waiting) > 0 {
			out, first = p.responses, waiting[0]
		}
		select {
		case response := <-in:
			waiting = append(waiting, response)
		case out <- first:
			waiting = waiting[1:]
		case <-p.closed:
			return
		}
	}
}
