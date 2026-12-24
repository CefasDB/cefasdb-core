package replication

import (
	"fmt"

	hraft "github.com/hashicorp/raft"
)

// MaxApplyWindow bounds retained merged proposals per Raft group.
const MaxApplyWindow = 4

type pendingApply struct {
	future hraft.ApplyFuture
	reqs   []*applyReq
	done   func() // called if it had no error, if not nil
}

func (p pendingApply) finish() {
	err := applyResult(p.future)
	if err == nil && p.done != nil {
		p.done()
	}
	for _, r := range p.reqs {
		r.done <- err
	}
}

// applyWindow has one producer (applyLoop) and one FIFO resolver.
// The nil window keeps synchronous completion without another goroutine.
type applyWindow struct {
	pending chan pendingApply
	stopped chan struct{}
}

func newApplyWindow(width int) *applyWindow {
	if width <= 1 {
		return nil
	}
	// At most one future in the resolver, width-2 in the queue and one
	// with the producer blocked in track. Backpressure precedes the next
	// drain, so an occupied window still allows incoming writes to coalesce.
	w := &applyWindow{pending: make(chan pendingApply, width-2), stopped: make(chan struct{})}
	go func() { // Exits after close drains every submitted future.
		defer close(w.stopped)
		for p := range w.pending {
			p.finish()
		}
	}()
	return w
}

func (w *applyWindow) track(p pendingApply) {
	if w == nil {
		p.finish()
		return
	}
	w.pending <- p
}

func (w *applyWindow) close() {
	if w != nil {
		close(w.pending)
		<-w.stopped
	}
}

func applyResult(f hraft.ApplyFuture) error {
	if err := mapApplyError(f.Error()); err != nil {
		return fmt.Errorf("raft apply: %w", err)
	}
	if err, ok := f.Response().(error); ok {
		return err
	}
	return nil
}
