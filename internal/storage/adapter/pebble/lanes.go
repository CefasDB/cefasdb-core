package pebble

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/CefasDb/cefasdb/pkg/types"
)

const (
	defaultLaneWriteWorkers = 8
	defaultLaneWriteQueue   = 2048

	// Read lane floors. The actual defaults scale with GOMAXPROCS via
	// defaultLaneReadWorkers / defaultLaneReadQueue below — the prior
	// hardcoded 8 capped a 24-shard / 512-reader bench at 192 in-flight
	// reads and starved mixed-read.
	minLaneReadWorkers = 16
	minLaneReadQueue   = 4096

	// perSLQueueSize bounds how many jobs may park behind a single
	// service level before submit blocks. Set generously so that the
	// dispatcher, not the submit channel, is the throttle point.
	perSLQueueSize = 1024
)

func defaultLaneReadWorkers() int {
	n := runtime.GOMAXPROCS(0) * 2
	if n < minLaneReadWorkers {
		return minLaneReadWorkers
	}
	return n
}

func defaultLaneReadQueue() int {
	n := runtime.GOMAXPROCS(0) * 256
	if n < minLaneReadQueue {
		return minLaneReadQueue
	}
	return n
}

type laneJob struct {
	enqueued time.Time
	run      func() error
	done     chan error
}

// slQueue has the jobs of a service level, in order. shares is how many of them
// the dispatcher takes in each round; ensureQueue may change it at any time.
type slQueue struct {
	name   string
	shares atomic.Int32
	jobs   chan laneJob

	queued atomic.Int64
	served atomic.Uint64
}

type laneExecutor struct {
	name        string
	workers     int
	fastDefault *slQueue // the default service level, with one share

	mu     sync.Mutex                 // to add a level
	levels atomic.Pointer[[]*slQueue] // the other ones, by name

	dispatch  chan laneJob  // dispatcher → workers
	refreshCh chan struct{} // there is a job in one of levels
	closeCh   chan struct{}

	closed atomic.Bool
	wg     sync.WaitGroup

	queued      atomic.Int64
	active      atomic.Int64
	ops         atomic.Uint64
	queueWaitNs atomic.Uint64
}

type dbLanes struct {
	read  *laneExecutor
	write *laneExecutor
}

// LaneSnapshot is a point-in-time view of one DB lane. QueueWaitNs is
// cumulative so Prometheus can sample it as a monotonic counter-like
// gauge. ServiceLevels lists the per-SL queue state when DRR is
// active; it is empty when the fast path is in use.
type LaneSnapshot struct {
	Lane          string
	Workers       int
	QueueDepth    int64
	Active        int64
	Ops           uint64
	QueueWaitNs   uint64
	ServiceLevels []SLLaneSnapshot
}

// SLLaneSnapshot is the per-SL view inside a LaneSnapshot.
type SLLaneSnapshot struct {
	Name       string
	Shares     int
	QueueDepth int64
	Served     uint64
}

func newDBLanes(opts LaneOptions) *dbLanes {
	if NormalizeLaneMode(opts.Mode) != LaneModeOn {
		return nil
	}
	readWorkers := opts.ReadWorkers
	if readWorkers <= 0 {
		readWorkers = defaultLaneReadWorkers()
	}
	writeWorkers := opts.WriteWorkers
	if writeWorkers <= 0 {
		writeWorkers = defaultLaneWriteWorkers
	}
	readQueue := opts.ReadQueue
	if readQueue <= 0 {
		readQueue = defaultLaneReadQueue()
	}
	writeQueue := opts.WriteQueue
	if writeQueue <= 0 {
		writeQueue = defaultLaneWriteQueue
	}
	return &dbLanes{
		read:  newLaneExecutor("read", readWorkers, readQueue),
		write: newLaneExecutor("write", writeWorkers, writeQueue),
	}
}

func newLaneExecutor(name string, workers, fastQueue int) *laneExecutor {
	l := &laneExecutor{
		name:        name,
		workers:     workers,
		fastDefault: newSLQueue(types.DefaultServiceLevelName, 1, fastQueue),
		dispatch:    make(chan laneJob, workers*2),
		refreshCh:   make(chan struct{}, 1),
		closeCh:     make(chan struct{}),
	}
	l.levels.Store(new([]*slQueue))
	l.wg.Add(workers + 1)
	go l.dispatcher()
	for i := 0; i < workers; i++ {
		go l.worker()
	}
	return l
}

func newSLQueue(name string, shares, size int) *slQueue {
	q := &slQueue{name: name, jobs: make(chan laneJob, size)}
	q.shares.Store(int32(shares))
	return q
}

// dispatcher passes the jobs on to the workers, round after round. In each round it
// takes as many jobs of a service level as that has shares, so no level waits for
// longer than a round, however many jobs the others have. All jobs cost the same
// here: that is deficit round-robin without a deficit to keep.
func (l *laneExecutor) dispatcher() {
	defer l.wg.Done()
	defer close(l.dispatch) // the workers end once they have done the jobs in it
	for !l.closed.Load() {
		served := l.serve(l.fastDefault)
		for _, q := range *l.levels.Load() {
			served = l.serve(q) || served
		}
		if served {
			continue
		}
		select {
		case job := <-l.fastDefault.jobs:
			l.pass(l.fastDefault, job)
		case <-l.refreshCh:
		case <-l.closeCh:
		}
	}
	l.failQueued()
}

// serve gives q its turns in a round, and reports whether it had a job.
func (l *laneExecutor) serve(q *slQueue) bool {
	for n := range q.shares.Load() {
		select {
		case job := <-q.jobs:
			l.pass(q, job)
		default:
			return n > 0
		}
	}
	return true
}

func (l *laneExecutor) pass(q *slQueue, job laneJob) {
	q.queued.Add(-1)
	q.served.Add(1)
	l.dispatch <- job
}

func (l *laneExecutor) worker() {
	defer l.wg.Done()
	for job := range l.dispatch {
		l.queued.Add(-1)
		l.active.Add(1)
		l.queueWaitNs.Add(uint64(time.Since(job.enqueued).Nanoseconds()))
		err := job.run()
		l.ops.Add(1)
		l.active.Add(-1)
		job.done <- err
	}
}

// submit enqueues fn under the implicit default service level with
// shares=1. Equivalent to the historical submit(fn) entry point.
func (l *laneExecutor) submit(fn func() error) error {
	return l.submitSL(types.DefaultServiceLevelName, 1, fn)
}

// submitSL runs fn under the named service level and returns its error, or
// ErrClosed if the executor closes before it gets to fn. shares is the weight of
// the level, except for the default one. The first call for another level allocates
// its queue.
func (l *laneExecutor) submitSL(slName string, shares int, fn func() error) error {
	if l == nil {
		return fn()
	}
	if l.closed.Load() {
		return l.closedErr()
	}
	q := l.fastDefault
	if slName != "" && slName != types.DefaultServiceLevelName {
		q = l.ensureQueue(slName, shares)
	}
	job := laneJob{
		enqueued: time.Now(),
		run:      fn,
		done:     make(chan error, 1),
	}
	l.queued.Add(1)
	q.queued.Add(1)
	select {
	case q.jobs <- job:
	case <-l.closeCh:
		l.queued.Add(-1)
		q.queued.Add(-1)
		return l.closedErr()
	}
	if q != l.fastDefault {
		// Wake up the dispatcher if it is waiting for work.
		select {
		case l.refreshCh <- struct{}{}:
		default:
		}
	}
	if l.closed.Load() {
		// The dispatcher may have ended before the job was in the queue.
		l.failQueued()
	}
	return <-job.done
}

func (l *laneExecutor) closedErr() error { return fmt.Errorf("db lane %s: %w", l.name, ErrClosed) }

// failQueued answers the jobs that nobody is going to run.
func (l *laneExecutor) failQueued() {
	for _, q := range append([]*slQueue{l.fastDefault}, *l.levels.Load()...) {
		for empty := false; !empty; {
			select {
			case job := <-q.jobs:
				l.queued.Add(-1)
				q.queued.Add(-1)
				job.done <- l.closedErr()
			default:
				empty = true
			}
		}
	}
}

func (l *laneExecutor) ensureQueue(slName string, shares int) *slQueue {
	if shares <= 0 {
		shares = 1
	}
	find := func() *slQueue {
		for _, q := range *l.levels.Load() {
			if q.name == slName {
				q.shares.Store(int32(shares))
				return q
			}
		}
		return nil
	}
	if q := find(); q != nil {
		return q
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if q := find(); q != nil {
		return q
	}
	q := newSLQueue(slName, shares, perSLQueueSize)
	levels := append(slices.Clone(*l.levels.Load()), q)
	slices.SortFunc(levels, func(a, b *slQueue) int { return strings.Compare(a.name, b.name) })
	l.levels.Store(&levels)
	return q
}

// Close waits for the jobs that a worker has, and makes the others fail.
func (l *laneExecutor) Close() {
	if l == nil {
		return
	}
	if !l.closed.CompareAndSwap(false, true) {
		return
	}
	close(l.closeCh)
	l.wg.Wait()
}

func (l *laneExecutor) snapshot() LaneSnapshot {
	if l == nil {
		return LaneSnapshot{}
	}
	out := LaneSnapshot{
		Lane:        l.name,
		Workers:     l.workers,
		QueueDepth:  l.queued.Load(),
		Active:      l.active.Load(),
		Ops:         l.ops.Load(),
		QueueWaitNs: l.queueWaitNs.Load(),
	}
	for _, q := range *l.levels.Load() {
		out.ServiceLevels = append(out.ServiceLevels, SLLaneSnapshot{
			Name:       q.name,
			Shares:     int(q.shares.Load()),
			QueueDepth: q.queued.Load(),
			Served:     q.served.Load(),
		})
	}
	return out
}

func (l *dbLanes) Close() {
	if l == nil {
		return
	}
	l.read.Close()
	l.write.Close()
}

func (d *DB) runRead(fn func() error) error {
	return d.runReadSL(types.DefaultServiceLevelName, 1, fn)
}

func (d *DB) runWrite(fn func() error) error {
	return d.runWriteSL(types.DefaultServiceLevelName, 1, fn)
}

// runReadSL submits fn under the named service level. Callers with
// a request context should resolve the SL via auth.ServiceLevelFromContext
// and the shares via the catalog before calling.
func (d *DB) runReadSL(sl string, shares int, fn func() error) error {
	if d == nil || d.lanes == nil || d.lanes.read == nil {
		return fn()
	}
	return d.lanes.read.submitSL(sl, shares, fn)
}

// runWriteSL mirrors runReadSL for the write lane.
func (d *DB) runWriteSL(sl string, shares int, fn func() error) error {
	if d == nil || d.lanes == nil || d.lanes.write == nil {
		return fn()
	}
	return d.lanes.write.submitSL(sl, shares, fn)
}

func (d *DB) LaneStats() []LaneSnapshot {
	if d == nil || d.lanes == nil {
		return nil
	}
	return []LaneSnapshot{
		d.lanes.read.snapshot(),
		d.lanes.write.snapshot(),
	}
}
