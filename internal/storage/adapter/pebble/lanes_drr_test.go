package pebble

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestLaneExecutor_DRRSharesRatio is the foundation acceptance test
// for #498: two service levels saturate the executor simultaneously
// and the served ratio must match the shares (oltp=80 / olap=20).
//
// The harness keeps both queues saturated for a fixed duration —
// submitters loop until a stop signal fires so neither side drains
// early and the cumulative counters reflect the steady-state DRR
// ratio rather than a tail with one SL running solo.
func TestLaneExecutor_DRRSharesRatio(t *testing.T) {
	const (
		oltpShares      = 80
		olapShares      = 20
		submittersPerSL = 32
		duration        = 600 * time.Millisecond
		tolerance       = 0.08
	)
	l := newLaneExecutor("test", 4, 64)
	defer l.Close()

	var olapServed, oltpServed atomic.Uint64
	var wg sync.WaitGroup
	stop := make(chan struct{})

	work := func(slShares int, slName string, counter *atomic.Uint64) {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			err := l.submitSL(slName, slShares, func() error {
				counter.Add(1)
				time.Sleep(200 * time.Microsecond)
				return nil
			})
			if err != nil {
				return
			}
		}
	}

	for i := 0; i < submittersPerSL; i++ {
		wg.Add(2)
		go work(olapShares, "olap", &olapServed)
		go work(oltpShares, "oltp", &oltpServed)
	}
	time.Sleep(duration)
	close(stop)
	wg.Wait()

	total := float64(olapServed.Load() + oltpServed.Load())
	if total == 0 {
		t.Fatal("no jobs served")
	}
	olapRatio := float64(olapServed.Load()) / total
	oltpRatio := float64(oltpServed.Load()) / total
	wantOlap := float64(olapShares) / float64(olapShares+oltpShares)
	wantOltp := float64(oltpShares) / float64(olapShares+oltpShares)

	if math.Abs(olapRatio-wantOlap) > tolerance {
		t.Errorf("olap ratio %.3f off target %.3f (±%.3f)", olapRatio, wantOlap, tolerance)
	}
	if math.Abs(oltpRatio-wantOltp) > tolerance {
		t.Errorf("oltp ratio %.3f off target %.3f (±%.3f)", oltpRatio, wantOltp, tolerance)
	}
}

// TestLaneExecutor_FastPathOnly proves the implicit default SL path
// stays single-queue / no-DRR — the snapshot shows zero per-SL
// queues when only the fast path is exercised, guarding the
// "no regression for un-tagged callers" claim.
func TestLaneExecutor_FastPathOnly(t *testing.T) {
	l := newLaneExecutor("test", 2, 16)
	defer l.Close()
	for i := 0; i < 64; i++ {
		if err := l.submit(func() error { return nil }); err != nil {
			t.Fatalf("submit: %v", err)
		}
	}
	snap := l.snapshot()
	if len(snap.ServiceLevels) != 0 {
		t.Errorf("ServiceLevels = %v, want empty for fast-path-only traffic", snap.ServiceLevels)
	}
	if snap.Ops != 64 {
		t.Errorf("Ops = %d, want 64", snap.Ops)
	}
}

// TestLaneExecutor_NoLevelStarves keeps the default level and a named one busy. The
// default level has one share: that is what it must get, and all that it may get.
func TestLaneExecutor_NoLevelStarves(t *testing.T) {
	for _, shares := range []int{1, 4} {
		l := newLaneExecutor("test", 2, 64)
		served := map[string]*atomic.Int64{types.DefaultServiceLevelName: {}, "named": {}}
		const turns = 2000 // the last jobs run when nobody else waits any more, so they do not count
		var turn atomic.Int64
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for name, n := range served {
			for range 32 {
				wg.Go(func() {
					for {
						select {
						case <-stop:
							return
						default:
						}
						if err := l.submitSL(name, shares, func() error {
							switch i := turn.Add(1); {
							case i < turns:
								n.Add(1)
							case i == turns:
								close(stop)
							}
							time.Sleep(100 * time.Microsecond)
							return nil
						}); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
		}
		wg.Wait()
		l.Close()
		byDefault, named := float64(served[types.DefaultServiceLevelName].Load()), float64(served["named"].Load())
		if got := named / (named + byDefault); math.Abs(got-float64(shares)/float64(shares+1)) > 0.08 {
			t.Errorf("with %d shares the named level got %.2f of the turns: %v of %v", shares, got, named, named+byDefault)
		}
	}
}

// TestLaneExecutor_CloseAnswersEveryJob closes an executor that many goroutines use.
// Each job must run or fail, and none may wait forever.
func TestLaneExecutor_CloseAnswersEveryJob(t *testing.T) {
	for round := range 200 {
		l := newLaneExecutor("test", 2, 4)
		var ran, done atomic.Int64
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() {
				for {
					err := l.submitSL([]string{"", "a", "b"}[i%3], 2, func() error {
						ran.Add(1)
						return nil
					})
					if errors.Is(err, ErrClosed) {
						return
					}
					if err != nil {
						t.Error(err)
						return
					}
					done.Add(1)
				}
			})
		}
		time.Sleep(time.Duration(round) * time.Microsecond)
		l.Close()
		wg.Wait()
		if ran.Load() != done.Load() {
			t.Fatalf("%d jobs ran, %d callers know", ran.Load(), done.Load())
		}
		if n := l.snapshot().QueueDepth; n != 0 {
			t.Fatalf("%d jobs left in the queue", n)
		}
	}
}

// TestLaneExecutor_SnapshotIncludesPerSL verifies the per-SL view
// surfaces once a non-default SL has been used.
func TestLaneExecutor_SnapshotIncludesPerSL(t *testing.T) {
	l := newLaneExecutor("test", 1, 16)
	defer l.Close()
	for i := 0; i < 5; i++ {
		if err := l.submitSL("batch", 3, func() error { return nil }); err != nil {
			t.Fatalf("submitSL: %v", err)
		}
	}
	snap := l.snapshot()
	if len(snap.ServiceLevels) != 1 {
		t.Fatalf("ServiceLevels len = %d, want 1", len(snap.ServiceLevels))
	}
	sl := snap.ServiceLevels[0]
	if sl.Name != "batch" || sl.Shares != 3 {
		t.Errorf("SL = %+v", sl)
	}
	if sl.Served < 5 {
		t.Errorf("Served = %d, want >= 5", sl.Served)
	}
}
