package pebble

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/CefasDb/cefasdb/internal/storage"
	"github.com/CefasDb/cefasdb/internal/writestats"

	pebbledb "github.com/cockroachdb/pebble"
)

// Replicator is satisfied by anything that knows how to ship a
// pebble.Batch.Repr through Raft and wait for it to apply locally.
// AttachReplicator routes every Set / Delete / CommitBatch through
// Replicate instead of committing locally — same contract as codeq.
//
// In Phase 1 nothing implements this; in Phase 4 the raft.DB wires in.
type Replicator interface {
	IsLeader() bool
	Replicate(repr []byte) error
	LeaderHTTPAddr() string
}

// Compile-time assertion: *DB satisfies the engine boundary
// declared in internal/storage. Keeping the assertion local to the
// adapter means a future change to the Reader / Writer interfaces
// surfaces here at build time, not at the consumer site.
var _ storage.Engine = (*DB)(nil)

// ErrNotLeader is returned by write APIs when a replicator is attached
// and this node is not the leader. The concrete value is *NotLeaderError
// carrying the leader's HTTP URL when known.
var ErrNotLeader = errors.New("cefas/storage: not leader")

// ErrClosed is returned for work that a store can no longer do because it closes.
var ErrClosed = errors.New("cefas/storage: closed")

// ErrDraining is returned by caller-facing write APIs after the
// process has entered shutdown drain. Raft FSM apply paths bypass this
// gate so already-committed entries can still flush cleanly.
var ErrDraining = errors.New("cefas/storage: writes disabled")

// ErrNotFound is the sentinel for missing keys — re-exported from Pebble.
var ErrNotFound = pebbledb.ErrNotFound

type NotLeaderError struct {
	LeaderURL string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderURL != "" {
		return "cefas/storage: not leader (try " + e.LeaderURL + ")"
	}
	return "cefas/storage: not leader"
}

func (e *NotLeaderError) LeaderHTTPAddr() string { return e.LeaderURL }
func (e *NotLeaderError) Is(target error) bool   { return target == ErrNotLeader }

type DrainingError struct {
	Reason string
}

func (e *DrainingError) Error() string {
	if e.Reason == "" {
		return ErrDraining.Error()
	}
	return ErrDraining.Error() + ": " + e.Reason
}

func (e *DrainingError) Is(target error) bool { return target == ErrDraining }

// Options configures the engine. Mirrors codeq's Options for parity.
type Options struct {
	Path string
	// FsyncOnCommit forces fsync on every batch commit. Defaults to
	// false (NoSync) for max throughput. Production deployments that
	// need crash durability flip this on.
	FsyncOnCommit bool
	// Profile selects a named Pebble performance profile. Supported
	// values: default, balanced, write-heavy, raft.
	Profile string
	// Tuning overrides individual Pebble profile values. Zero values
	// inherit the selected profile/default.
	Tuning PebbleTuning
	// Backpressure slows or rejects caller-facing writes when Pebble
	// LSM pressure crosses configured thresholds.
	Backpressure BackpressureOptions
	// StreamRetention bounds the DynamoDB Streams / CDC retention window.
	// Expired changelog records are physically removed by the bounded cleanup
	// loop; PITR and FAST materialized views depend on the retained window.
	StreamRetention StreamRetentionOptions
	// ChangeLogMode controls physical changelog writes. "always" writes
	// retention-bound PITR/backup records for every write; "streams-only" only
	// writes records for stream-enabled tables; "off" disables changelog writes.
	ChangeLogMode string
	// Lanes configures the read/write worker lanes above this Pebble handle.
	Lanes LaneOptions
	// AdaptiveMode enables the workload-mode observer/tuner. When true, a
	// background goroutine samples read/write ops per second and adjusts
	// commitLoop's mergeLimit and the retention loop's interval to fit
	// the observed mode (idle / read-heavy / write-heavy / mixed). Off
	// by default; counter increments and the goroutine are skipped when
	// disabled, so the hot path pays nothing.
	AdaptiveMode bool
	// KeyLocks enables a per-DB registry of active primary keys. The
	// default keeps the process-wide striped locks. Fixed at Open.
	KeyLocks   bool
	WriteStats *writestats.Recorder
}

// DB wraps a *pebble.DB with cefas-specific helpers: a group-commit
// coalescer (collapses N concurrent CommitBatch calls into one Pebble
// Commit to amortize the commitPipeline mutex), and a replicator hook
// for Raft mode. Same architecture as codeq.
type DB struct {
	db       *pebbledb.DB
	path     string
	commitCh chan *commitReq
	stopCh   chan struct{}
	stopped  chan struct{}

	syncOpt    *pebbledb.WriteOptions
	repl       Replicator
	bp         backpressureController
	lanes      *dbLanes
	background background
	reads      sync.RWMutex // held shared by iterate, so Close waits for its iterators
	keyLocks   *primaryLocks
	derive     deriving
	writeStats *writestats.Recorder

	writeDraining       atomic.Bool
	writeDrainingReason atomic.Value // string

	slSharesMu       sync.RWMutex
	slSharesResolver ServiceLevelSharesResolver
	slSharesCache    sync.Map

	backupMu             sync.Mutex
	activeBackupRestores map[string]int

	gate    writeGate
	owned   atomic.Pointer[owned]
	watched atomic.Pointer[[]keyWatch]
	// readTerm is the last term in which this leader has applied every entry of
	// the terms before it.
	readTerm atomic.Uint64

	memMu     sync.RWMutex
	memTables map[string]map[string][]byte
	memLoads  map[string]*memLoad
	memQueue  memQueue

	indexes rowIndexes

	atomicDedupMu  sync.Mutex
	atomicDedupLRU *list.List
	atomicDedup    map[string]*list.Element

	// changeIndex is monotonically advanced by appendChangeRecord via
	// atomic.Add. Seeded in Open from max(persisted ChangeCounterKey,
	// MAX(KeyChangeLog)) so a stale counter from a crash never overlaps
	// existing keys. Access on the hot path is lock-free.
	changeIndex atomic.Uint64
	// changeAllocMu orders sequence allocation with its timestamp so change
	// timestamps never decrease in sequence order (allocateChangeSequence).
	changeAllocMu      sync.Mutex
	lastChangeUnixNano int64
	// changeClock, when set (tests only, before any write), replaces
	// time.Now for change timestamps taken at sequence allocation.
	changeClock func() int64
	// streamFence tracks native-stream sequences that are allocated but
	// not yet committed; readers bound cursors at its watermark.
	streamFence streamFence
	// events counts Pebble write stalls and slow-disk events.
	events *engineEvents

	// batchSeqCounter is the monotonic per-process source of
	// idempotency markers (#524). Combined with a nanosecond
	// timestamp so the value remains unique across restarts.
	batchSeqCounter atomic.Uint64

	streamRetention         StreamRetentionOptions
	streamRetentionResolver func(table string) int64
	changeLogMode           string

	// streamTables remembers which tables have produced at least one
	// stream-enabled change record. The background retention loop reads
	// this set to know which tables to trim. Populated by
	// appendChangeRecord whenever rec.StreamRecord is true.
	streamTablesMu sync.RWMutex
	streamTables   map[string]struct{}
	ttlMu          sync.RWMutex
	ttlStatus      TTLStatus
	ttlResolver    TTLDescriptorResolver

	// retentionStopCh signals the background retention loop to exit;
	// retentionStopped is closed by the loop when it has finished.
	// Both are nil when the loop is disabled (Interval < 0).
	retentionStopCh  chan struct{}
	retentionStopped chan struct{}

	// workload runs the adaptive observer/tuner when Options.AdaptiveMode
	// is set. Nil otherwise — callers must check before recording or
	// reading tuning values.
	workload *workloadMode
}

type commitReq struct {
	batch *pebbledb.Batch
	sync  bool
	done  chan error
}

type keyWatch struct {
	prefixes [][]byte
	changed  func([]KeyChange)
}

func (w keyWatch) has(key []byte) bool {
	return slices.ContainsFunc(w.prefixes, func(prefix []byte) bool { return bytes.HasPrefix(key, prefix) })
}

const (
	// Static defaults / bounds for the commit-loop merge cap. With
	// AdaptiveMode off, commitLoop uses defaultMergeBatch as a constant.
	// With AdaptiveMode on, workloadMode picks values in
	// [minMergeBatch, maxMergeBatchCap] per observed mode.
	defaultMergeBatch = 64
	minMergeBatch     = 16
	maxMergeBatchCap  = 256
	commitChanBuf     = 1024
)

// Open creates or opens the Pebble database at opts.Path. Pebble takes
// an exclusive file lock on the directory — one process per path.
func Open(opts Options) (*DB, error) {
	pOpts := newPebbleOptions(opts)
	events := &engineEvents{}
	pOpts.AddEventListener(events.listener())
	d, err := pebbledb.Open(opts.Path, pOpts)
	if err != nil {
		return nil, fmt.Errorf("pebble open %s: %w", opts.Path, err)
	}

	syncOpt := pebbledb.NoSync
	if opts.FsyncOnCommit {
		syncOpt = pebbledb.Sync
	}

	wrapper := &DB{
		db:                   d,
		path:                 opts.Path,
		commitCh:             make(chan *commitReq, commitChanBuf),
		stopCh:               make(chan struct{}),
		stopped:              make(chan struct{}),
		syncOpt:              syncOpt,
		writeStats:           opts.WriteStats,
		bp:                   newBackpressureController(opts.Backpressure),
		lanes:                newDBLanes(opts.Lanes),
		streamRetention:      normalizeStreamRetentionOptions(opts.StreamRetention),
		changeLogMode:        normalizeChangeLogMode(opts.ChangeLogMode),
		activeBackupRestores: make(map[string]int),
		memTables:            make(map[string]map[string][]byte),
		memLoads:             make(map[string]*memLoad),
		atomicDedupLRU:       list.New(),
		atomicDedup:          make(map[string]*list.Element),
		streamTables:         make(map[string]struct{}),
		events:               events,
	}
	wrapper.background.ctx, wrapper.background.end = context.WithCancel(context.Background())
	if opts.KeyLocks {
		wrapper.keyLocks = new(primaryLocks)
	}
	if opts.AdaptiveMode {
		wrapper.workload = newWorkloadMode(wrapper.streamRetention.Interval)
		wrapper.workload.start()
	}
	go wrapper.commitLoop()
	wrapper.startRetentionLoop()
	if err := wrapper.seedChangeIndex(); err != nil {
		_ = wrapper.Close()
		return nil, fmt.Errorf("seed change index: %w", err)
	}
	if err := wrapper.loadRecord(); err != nil {
		_ = wrapper.Close()
		return nil, err
	}
	return wrapper, nil
}

// AttachStreamRetentionResolver registers a per-table retention
// resolver consulted by the retention loop (#521). When non-nil, a
// positive return value overrides the cluster-default retention for
// that table; zero means "no override, use the default". Catalog
// integrations register this so StreamSpecification.RetentionSeconds
// flows into the loop without the pebble layer importing catalog.
func (d *DB) AttachStreamRetentionResolver(fn func(table string) int64) {
	d.streamRetentionResolver = fn
}

// AttachReplicator hooks a replication delegate (typically *raft.DB)
// onto this DB. After this call every Set / Delete / CommitBatch flows
// through r.Replicate instead of the local coalescer. Reads stay local.
// Must be called before any concurrent writes are in flight.
func (d *DB) AttachReplicator(r Replicator) {
	d.stopRetentionLoop() // it runs since Open, and asks r who leads
	d.repl = r
	d.startRetentionLoop()
}

// RejectWrites flips this handle into drain mode. New caller-facing
// writes fail fast, while ApplyCommittedBatch continues to accept
// already-committed Raft entries during shutdown.
func (d *DB) RejectWrites(reason string) {
	if d == nil {
		return
	}
	if reason == "" {
		reason = "draining"
	}
	d.writeDrainingReason.Store(reason)
	d.writeDraining.Store(true)
}

// AllowWrites clears drain mode. Tests use it to prove the gate is
// reversible; production normally only calls RejectWrites during exit.
func (d *DB) AllowWrites() {
	if d == nil {
		return
	}
	d.writeDraining.Store(false)
	d.writeDrainingReason.Store("")
}

func (d *DB) rejectWriteErr() error {
	if d == nil || !d.writeDraining.Load() {
		return nil
	}
	reason, _ := d.writeDrainingReason.Load().(string)
	return &DrainingError{Reason: reason}
}

// background is the work that runs on the store without a request.
type background struct {
	mu      sync.Mutex // nothing starts while Close waits
	ctx     context.Context
	end     context.CancelFunc
	running sync.WaitGroup
}

// Go runs work that uses the store without a request, such as a periodic refresh.
// Close ends its context and waits for it, so the work never meets a closed store.
// The channel that Go returns closes when the work ends. Once the store closes, Go
// runs nothing.
func (d *DB) Go(work func(ctx context.Context)) (ended <-chan struct{}) {
	done := make(chan struct{})
	d.background.mu.Lock()
	defer d.background.mu.Unlock()
	if d.background.ctx.Err() != nil {
		close(done)
		return done
	}
	d.background.running.Go(func() {
		defer close(done)
		work(d.background.ctx)
	})
	return done
}

// EndBackground ends the work of Go, as Close does. Work that also uses other stores
// must end before any of those closes.
func (d *DB) EndBackground() {
	d.background.mu.Lock()
	d.background.end()
	d.background.mu.Unlock()
	d.background.running.Wait()
}

func (d *DB) Close() error {
	if d == nil || d.db == nil {
		return nil
	}
	d.EndBackground()
	close(d.stopCh)
	<-d.stopped
	d.stopRetentionLoop()
	if d.workload != nil {
		d.workload.stop()
	}
	d.reads.Lock()
	defer d.reads.Unlock()
	if d.lanes != nil {
		d.lanes.Close()
	}
	return d.db.Close()
}

// WorkloadSnapshot returns the adaptive workload mode observer's current
// state, or the zero value when adaptive mode is off.
func (d *DB) WorkloadSnapshot() WorkloadModeSnapshot {
	if d == nil {
		return WorkloadModeSnapshot{}
	}
	return d.workload.Snapshot()
}

// Raw exposes the underlying pebble.DB. Reserved for tests, migrations
// and the future Raft snapshot path (pebble.NewSnapshot over the cefas/
// range). Production code should go through the typed helpers.
func (d *DB) Raw() *pebbledb.DB { return d.db }

// Metrics returns Pebble's point-in-time engine metrics. The values are
// intended for observability collectors and diagnostics.
func (d *DB) Metrics() pebbledb.Metrics {
	if d == nil || d.db == nil {
		return pebbledb.Metrics{}
	}
	m := d.db.Metrics()
	if m == nil {
		return pebbledb.Metrics{}
	}
	return *m
}

// Get returns the value at key. Returns (nil, ErrNotFound) on miss. Like Has, HasValue and
// Iter, it fails with ErrLoading if the store does not have all its rows.
//
// Point reads bypass the read lane: the lane round-trip (~500 ns
// channel send + worker pickup + done signal) costs more than the
// Pebble Get itself, and Pebble's block-cache is already concurrent-
// safe. The lane stays in place for Iter/Scan/Query — long-running
// work where serialization keeps tail latency bounded.
func (d *DB) Get(key []byte) ([]byte, error) {
	before := d.own()
	value, err := d.getNoLane(key)
	if d.own().loadedSince(before) {
		return nil, ErrLoading
	}
	return value, err
}

func (d *DB) getNoLane(key []byte) ([]byte, error) { return d.getFrom(d.db, key) }

// getFrom is Get on the store or on a snapshot of it.
func (d *DB) getFrom(r pebbledb.Reader, key []byte) ([]byte, error) {
	if d.workload != nil {
		d.workload.recordRead()
	}
	v, closer, err := r.Get(key)
	if err == pebbledb.ErrNotFound {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	out := make([]byte, len(v))
	copy(out, v)
	closer.Close()
	return out, nil
}

// Has reports membership without copying the value. Bypasses the read
// lane for the same reason as Get; see the Get docstring.
func (d *DB) Has(key []byte) (bool, error) {
	before := d.own()
	found, err := d.hasNoLane(key)
	if d.own().loadedSince(before) {
		return false, ErrLoading
	}
	return found, err
}

// HasValue reports whether key has this value, without copying it. Bypasses
// the read lane for the same reason as Get; see the Get docstring.
func (d *DB) HasValue(key, value []byte) (bool, error) {
	before := d.own()
	v, closer, err := d.db.Get(key)
	if d.own().loadedSince(before) {
		if err == nil {
			_ = closer.Close()
		}
		return false, ErrLoading
	}
	if err == pebbledb.ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer closer.Close()
	return bytes.Equal(v, value), nil
}

func (d *DB) hasNoLane(key []byte) (bool, error) {
	_, closer, err := d.db.Get(key)
	if err == pebbledb.ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	closer.Close()
	return true, nil
}

// Set writes a single key/value. With a replicator attached, it flows
// through Replicate as a 1-op batch.
func (d *DB) Set(key, value []byte) error {
	if err := d.rejectWriteErr(); err != nil {
		return err
	}
	if d.repl != nil {
		b := d.db.NewBatch()
		defer b.Close()
		if err := b.Set(key, value, nil); err != nil {
			return err
		}
		return d.replicate(d.repl, b.Repr(), true)
	}
	return d.runWrite(func() error {
		return d.db.Set(key, value, d.syncOpt)
	})
}

// Delete removes a key.
func (d *DB) Delete(key []byte) error {
	if err := d.rejectWriteErr(); err != nil {
		return err
	}
	if d.repl != nil {
		b := d.db.NewBatch()
		defer b.Close()
		if err := b.Delete(key, nil); err != nil {
			return err
		}
		return d.replicate(d.repl, b.Repr(), true)
	}
	return d.runWrite(func() error {
		return d.db.Delete(key, d.syncOpt)
	})
}

// Batch returns a fresh Pebble batch. Caller MUST Close it after either
// committing via CommitBatch or discarding.
func (d *DB) Batch() *pebbledb.Batch { return d.db.NewBatch() }

// CommitBatch atomically applies the batch. Without a replicator the
// batch goes through the group-commit coalescer; with a replicator it
// flows through Replicate (the FSM applies it on every node, including
// this one). Caller still owns b and must Close it after this returns.
//
// Submission bypasses the write lane: the lane was designed to throttle
// small independent ops (Set/Delete/Get/Has), and routing CommitBatch
// through it caps in-flight requests at lane.write.workers and starves
// commitLoop's maxMergeBatch coalescer. Callers pay only the cheap
// goroutine park on <-req.done, which scales freely.
//
// It refuses the rows of a partition that is on another shard, or on its way
// there: see ErrNotOwner and ErrRangeBusy.
func (d *DB) CommitBatch(b *pebbledb.Batch) error {
	repr := b.Repr()
	err := d.commit(b, true)
	if err == nil {
		d.waitForIndexes(repr)
	}
	return err
}

// commitMoved is CommitBatch for the rows that a split or a range move writes
// before the store owns them, and deletes after it did.
func (d *DB) commitMoved(b *pebbledb.Batch) error { return d.commit(b, false) }

func (d *DB) commit(b *pebbledb.Batch, owned bool) error {
	return d.admit(b, owned, func() error {
		if d.repl == nil {
			return d.commitLocal(b, d.syncOpt)
		}
		return d.replicate(d.repl, b.Repr(), owned)
	})
}

// admit runs write if the store takes writes now, and, if owned is set, those to the rows
// of the batch.
func (d *DB) admit(b *pebbledb.Batch, owned bool, write func() error) error {
	if err := d.rejectWriteErr(); err != nil {
		return err
	}
	if d.workload != nil {
		d.workload.recordWrite()
	}
	d.gate.RLock()
	defer d.gate.RUnlock()
	if owned {
		if err := d.checkWrite(b.Repr()); err != nil {
			return err
		}
	}
	return write()
}

func (d *DB) replicate(repl Replicator, repr []byte, owned bool) error {
	if !repl.IsLeader() {
		return &NotLeaderError{LeaderURL: repl.LeaderHTTPAddr()}
	}
	err := repl.Replicate(repr)
	var moved *NotOwnerError
	if errors.As(err, &moved) && (!owned || moved.Ownership.ownsBatch(repr)) {
		return nil // the partition that moved is of another write in the same log entry
	}
	return err
}

func (d *DB) commitLocal(b *pebbledb.Batch, opts *pebbledb.WriteOptions) error {
	req := &commitReq{batch: b, sync: opts.Sync, done: make(chan error, 1)}
	select {
	case d.commitCh <- req:
	case <-d.stopCh:
		return fmt.Errorf("db closed")
	}
	return <-req.done
}

// A KeyChange is a new value of a key, or nil if the key is deleted.
type KeyChange struct{ Key, Value []byte }

// OnApply runs changed after each log entry that sets or deletes keys with one of
// the prefixes, with those keys, and without any after something else replaces the
// store (see StoreReplaced). It runs in the replication's apply path, so it must not
// block. The changes are valid only during the call. Nobody can watch the keys of table
// rows.
func (d *DB) OnApply(changed func([]KeyChange), prefixes ...[]byte) {
	for {
		old := d.watched.Load()
		all := []keyWatch{{prefixes, changed}}
		if old != nil {
			all = slices.Concat(*old, all)
		}
		if d.watched.CompareAndSwap(old, &all) {
			return
		}
	}
}

func (d *DB) watches() []keyWatch {
	if all := d.watched.Load(); all != nil {
		return *all
	}
	return nil
}

// ApplyCommittedBatch applies a batch that has already been committed through
// the replication layer. It intentionally bypasses CommitBatch so followers and
// the leader FSM do not feed an already-committed Raft entry back into Raft.
//
// Every replica applies every entry, whatever it owns, so that they stay the
// same. A NotOwnerError says that the batch had rows of a partition that was
// already on another shard: nobody reads them here.
//
// applied is the new value of storage.AppliedKey, or nil.
func (d *DB) ApplyCommittedBatch(repr, applied []byte) error {
	if len(repr) == 0 {
		return nil
	}
	return d.runWrite(func() error {
		batch := d.db.NewBatch()
		defer batch.Close()
		if err := batch.SetRepr(append([]byte(nil), repr...)); err != nil {
			return fmt.Errorf("fsm apply: SetRepr: %w", err)
		}
		var appliedIndex uint64
		var next *Ownership
		own, moved := d.Ownership(), false
		watches := d.watches()
		var changed [][]KeyChange // for each watch
		reader := batch.Reader()
		logPrefix, _ := storage.PrefixChangeLog()
		rows, _ := storage.PrefixTables()
		for {
			kind, key, value, ok, err := reader.Next()
			if err != nil {
				return fmt.Errorf("fsm apply: batch reader: %w", err)
			}
			if !ok {
				break
			}
			isRow := bytes.HasPrefix(key, rows)
			if own != nil && !moved && kind != pebbledb.InternalKeyKindRangeDelete {
				for token := range recordTokens(key, value) {
					moved = moved || !own.Owns(token)
				}
			}
			for i, w := range watches {
				if !isRow && w.has(key) {
					if changed == nil {
						changed = make([][]KeyChange, len(watches))
					}
					changed[i] = append(changed[i], KeyChange{key, value})
				}
			}
			if kind != pebbledb.InternalKeyKindSet {
				continue
			}
			if bytes.Equal(key, storage.OwnershipKey) {
				if next, err = decodeOwnership(value); err != nil {
					return fmt.Errorf("fsm apply: %w", err)
				}
			}
			var index uint64
			if bytes.Equal(key, storage.ChangeCounterKey) {
				if len(value) != 8 {
					return fmt.Errorf("fsm apply: invalid change counter")
				}
				index = binary.BigEndian.Uint64(value)
			} else if bytes.HasPrefix(key, logPrefix) {
				var err error
				index, err = storage.ChangeLogIndexFromKey(key)
				if err != nil {
					return fmt.Errorf("fsm apply: invalid change index: %w", err)
				}
			}
			if index > appliedIndex {
				appliedIndex = index
			}
		}
		if applied != nil {
			if err := batch.Set(storage.AppliedKey, applied, nil); err != nil {
				return fmt.Errorf("fsm apply: %w", err)
			}
		}
		indexed := d.indexes.begin(repr)
		err := batch.Commit(pebbledb.NoSync)
		d.indexes.end(indexed, repr)
		if err != nil {
			return fmt.Errorf("fsm apply: commit: %w", err)
		}
		d.memoryCommitted(repr)
		if next != nil {
			d.setRecord(next)
		}
		for i, some := range changed {
			if len(some) > 0 && !d.own().loading { // else StoreReplaced says it
				watches[i].changed(some)
			}
		}
		// A promoted follower must allocate after every sequence it applied,
		// even when it has not restarted since receiving those records.
		for prior := d.changeIndex.Load(); appliedIndex > prior; prior = d.changeIndex.Load() {
			if d.changeIndex.CompareAndSwap(prior, appliedIndex) {
				break
			}
		}
		if moved {
			return &NotOwnerError{own}
		}
		return nil
	})
}

// commitLoop is the single goroutine that owns the Pebble write side. It
// merges up to maxMergeBatch concurrent requests into one Pebble Commit
// to collapse commitPipeline mutex contention. Same pattern as codeq.
func (d *DB) commitLoop() {
	defer close(d.stopped)
	for {
		var first *commitReq
		select {
		case <-d.stopCh:
			for {
				select {
				case req := <-d.commitCh:
					req.done <- fmt.Errorf("db closed")
				default:
					return
				}
			}
		case first = <-d.commitCh:
		}

		merged := d.db.NewBatch()
		if err := merged.Apply(first.batch, nil); err != nil {
			first.done <- err
			_ = merged.Close()
			continue
		}
		reqs, opts := []*commitReq{first}, &pebbledb.WriteOptions{Sync: first.sync}

		// MergeLimit() returns defaultMergeBatch when adaptive mode is off
		// and the per-mode cap when on (workloadMode keeps it in
		// [minMergeBatch, maxMergeBatchCap]).
		limit := d.workload.MergeLimit()
	drain:
		for len(reqs) < limit {
			select {
			case more := <-d.commitCh:
				if err := merged.Apply(more.batch, nil); err != nil {
					more.done <- err
					break drain
				}
				reqs, opts.Sync = append(reqs, more), opts.Sync || more.sync
			default:
				break drain
			}
		}

		repr := merged.Repr() // Commit empties a large batch
		indexed := d.indexes.begin(repr)
		err := merged.Commit(opts)
		d.indexes.end(indexed, repr)
		if err == nil {
			d.memoryCommitted(repr)
		}
		_ = merged.Close()
		for _, r := range reqs {
			r.done <- err
		}
	}
}

// Iter returns a new iterator scoped to [lower, upper). Caller MUST Close.
func (d *DB) Iter(lower, upper []byte) (*pebbledb.Iterator, error) {
	return d.IterCtx(context.Background(), lower, upper)
}

// IterCtx returns a new iterator after admitting the request to the
// service level read lane. Caller MUST Close.
func (d *DB) IterCtx(ctx context.Context, lower, upper []byte) (*pebbledb.Iterator, error) {
	var it *pebbledb.Iterator
	before := d.own()
	err := d.runReadCtx(ctx, func() error {
		var err error
		it, err = d.iterNoLane(lower, upper)
		return err
	})
	if err == nil && d.own().loadedSince(before) {
		_ = it.Close()
		return nil, ErrLoading
	}
	return it, err
}

func (d *DB) iterNoLane(lower, upper []byte) (*pebbledb.Iterator, error) {
	return d.db.NewIter(&pebbledb.IterOptions{LowerBound: lower, UpperBound: upper})
}

// Health is a cheap liveness probe.
func (d *DB) Health(ctx context.Context) error {
	if d == nil || d.db == nil {
		return fmt.Errorf("db not open")
	}
	_, _, err := d.db.Get([]byte(storage.Namespace + "__health__"))
	if err != nil && err != pebbledb.ErrNotFound {
		return err
	}
	_ = ctx
	return nil
}
