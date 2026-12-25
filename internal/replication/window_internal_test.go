package replication

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	hraft "github.com/hashicorp/raft"
)

type gatedFuture struct {
	release chan struct{}
	failure error
	result  any
}

func (f gatedFuture) Error() error {
	<-f.release
	return f.failure
}

func (f gatedFuture) Index() uint64 { return 1 }
func (f gatedFuture) Response() any { return f.result }

func TestApplyWindowRequiresQuorumSync(t *testing.T) {
	t.Parallel()
	for _, cfg := range []Config{
		{ApplyWindow: -1},
		{ApplyWindow: MaxApplyWindow + 1, QuorumSync: true},
		{ApplyWindow: 2},
	} {
		if _, err := Open(t.Context(), cfg, nil); err == nil || !strings.Contains(err.Error(), "apply window") {
			t.Fatalf("expected window validation error, got %v", err)
		}
	}
}

func TestApplyWindowOrderAndBound(t *testing.T) {
	t.Parallel()
	for _, width := range []int{1, 2, 4} {
		synctest.Test(t, func(t *testing.T) {
			checkApplyOrder(t, width)
		})
	}
}

func checkApplyOrder(t *testing.T, width int) {
	t.Helper()
	w := newApplyWindow(width)
	futures := make([]gatedFuture, width+1)
	requests := make([]*applyReq, len(futures))
	for i := range futures {
		futures[i].release = make(chan struct{})
		requests[i] = &applyReq{done: make(chan error, 1)}
	}
	applyErr := errors.New("apply failed")
	merged := &applyReq{done: make(chan error, 1)}
	futures[0].failure = hraft.ErrLeadershipLost
	futures[1].result = applyErr
	submitted, drained := submitFutures(w, futures, requests, merged)
	synctest.Wait()
	if len(submitted) != width {
		t.Fatalf("window %d allowed %d submissions", width, len(submitted))
	}
	for i := width - 1; i > 0; i-- {
		close(futures[i].release)
	}
	synctest.Wait()
	for _, r := range requests {
		if len(r.done) != 0 {
			t.Fatal("acknowledged before the oldest future completed")
		}
	}
	close(futures[0].release)
	synctest.Wait()
	select {
	case <-drained:
		t.Fatal("close returned while the last future was unresolved")
	default:
	}
	close(futures[width].release)
	<-drained
	checkApplyResults(t, requests, merged, applyErr)
}

func submitFutures(w *applyWindow, futures []gatedFuture, requests []*applyReq, merged *applyReq) (
	<-chan int, <-chan struct{},
) {
	submitted := make(chan int, len(futures))
	drained := make(chan struct{})
	go func() { // All futures are released below, then close joins the resolver.
		for i, f := range futures {
			submitted <- i
			group := []*applyReq{requests[i]}
			if i == 1 {
				group = append(group, merged)
			}
			w.track(pendingApply{future: f, reqs: group})
		}
		w.close()
		close(drained)
	}()
	return submitted, drained
}

func checkApplyResults(t *testing.T, requests []*applyReq, merged *applyReq, applyErr error) {
	t.Helper()
	if err := <-merged.done; !errors.Is(err, applyErr) {
		t.Fatalf("lost merged write result: %v", err)
	}
	for i, r := range requests {
		var want error
		switch i {
		case 0:
			want = ErrNotLeader
		case 1:
			want = applyErr
		}
		if err := <-r.done; !errors.Is(err, want) {
			t.Fatalf("request %d got %v, want %v", i, err, want)
		}
	}
}

// TestDoneOnlyIfConfirmed: what hangs on a command happens only if the group has the command.
func TestDoneOnlyIfConfirmed(t *testing.T) {
	t.Parallel()
	over := make(chan struct{})
	close(over)
	for i, f := range []gatedFuture{
		{release: over},
		{release: over, failure: hraft.ErrEnqueueTimeout}, // it never came into the log
		{release: over, failure: hraft.ErrLeadershipLost},
		{release: over, result: errors.New("apply failed")},
	} {
		done := 0
		pendingApply{future: f, done: func() { done++ }}.finish()
		if want := i == 0; (done == 1) != want || done > 1 {
			t.Errorf("command %d, with the error %v and the result %v: done %d times", i, f.failure, f.result, done)
		}
	}
}
