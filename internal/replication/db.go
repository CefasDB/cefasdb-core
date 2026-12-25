package replication

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"os"
	"slices"
	"sync"
	"time"

	pebbledb "github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	hraft "github.com/hashicorp/raft"

	"github.com/CefasDb/cefasdb/internal/writestats"
)

// Config configures a raft.DB.
//
// SelfID + BindAddr are required. PeerAddrs lists every voter in the
// cluster (including SelfID); only the first-started node should set
// Bootstrap=true. After bootstrap subsequent nodes join via AddVoter
// from the current leader.
type Config struct {
	// QuorumSync waits for the WAL on each voter before acknowledging a
	// log entry. Zero preserves the existing storage profile: only votes, and
	// what other shards rely on, wait for it.
	QuorumSync bool
	// WriteStats enables optional timers shared by the server's groups.
	WriteStats *writestats.Recorder
	// ApplyWindow above one requires synchronous Raft writes. Zero and one
	// wait for local apply before submitting another merged proposal.
	ApplyWindow int

	// Path is the parent directory for raft state. Snapshots live
	// under Path/snapshots; the Pebble DB itself is supplied via
	// AttachPebble below — the storage layer owns it.
	Path string

	// Group is what messages for the operator call this group, if the node has several.
	Group     string
	SelfID    string
	BindAddr  string
	Bootstrap bool

	// PeerAddrs maps raft ServerID → raft bind address. Used for
	// initial bootstrap configuration.
	PeerAddrs map[string]string

	// PeerHTTPAddrs maps raft ServerID → HTTP base URL ("http://host:port").
	// When set, LeaderHTTPAddr returns the leader's HTTP URL so HTTP
	// middleware can redirect writes with 307.
	PeerHTTPAddrs map[string]string

	// Tunable raft timeouts. Zero values fall back to documented
	// defaults below.
	HeartbeatMS                   int
	ElectionMS                    int
	LeaderLeaseMS                 int
	CommitMS                      int
	SnapshotEntries               uint64
	LogCompression                string
	LogCompressionMinBytes        int
	LogCompressionMinSavingsRatio float64
	LogCompressionSkipCooldown    time.Duration

	// ApplyTimeout bounds enqueueing a proposal into Raft. Once submitted,
	// completion still waits for the Raft future, including local apply.
	ApplyTimeout time.Duration

	// LogOutput is the destination for raft's internal logs. Defaults
	// to os.Stderr; tests pass io.Discard to keep output quiet.
	LogOutput interface {
		Write(p []byte) (n int, err error)
	}

	// StreamLayer, when non-nil, is used instead of the default
	// TCP transport. Multi-Raft mode passes a per-shard
	// hraft.StreamLayer routed by a shared MuxAcceptor so every
	// shard shares one OS-level port. Single-Raft mode leaves this
	// nil and Open builds its own NewTCPTransport on BindAddr.
	StreamLayer hraft.StreamLayer

	// CommittedApplier applies an already-committed raft log payload into the
	// data store. When nil, the FSM applies directly to the raw Pebble handle.
	CommittedApplier CommittedBatchApplier
}

type CommittedBatchApplier interface {
	// ApplyCommittedBatch applies a batch, and sets storage.AppliedKey to applied with it.
	ApplyCommittedBatch(repr, applied []byte) error
}

func (c Config) heartbeat() time.Duration {
	if c.HeartbeatMS > 0 {
		return time.Duration(c.HeartbeatMS) * time.Millisecond
	}
	return 1000 * time.Millisecond
}

func (c Config) election() time.Duration {
	if c.ElectionMS > 0 {
		return time.Duration(c.ElectionMS) * time.Millisecond
	}
	return 1000 * time.Millisecond
}

func (c Config) leaderLease() time.Duration {
	if c.LeaderLeaseMS > 0 {
		return time.Duration(c.LeaderLeaseMS) * time.Millisecond
	}
	return 500 * time.Millisecond
}

func (c Config) commitTimeout() time.Duration {
	if c.CommitMS > 0 {
		return time.Duration(c.CommitMS) * time.Millisecond
	}
	return 50 * time.Millisecond
}

func (c Config) snapshotInterval() time.Duration { return 120 * time.Second }

func (c Config) snapshotThreshold() uint64 {
	if c.SnapshotEntries > 0 {
		return c.SnapshotEntries
	}
	return 65536
}

func (c Config) applyTimeout() time.Duration {
	if c.ApplyTimeout > 0 {
		return c.ApplyTimeout
	}
	return 10 * time.Second
}

// ErrNotLeader is returned by writes when this node is not the
// current raft leader.
var ErrNotLeader = errors.New("cefas/raft: not leader")

// ErrTermChanged is the ErrNotLeader of ReplicateInTerm when the leader may have changed
// since the term. The batch had no effect.
var ErrTermChanged = fmt.Errorf("%w in this term", ErrNotLeader)

// ErrNotFound mirrors pebble.ErrNotFound so callers don't need to
// import pebble.
var ErrNotFound = pebbledb.ErrNotFound

// DB attaches raft replication onto a *pebble.DB the storage layer
// owns. The storage.DB.AttachReplicator wiring forwards CommitBatch
// to DB.Replicate so writes flow through the raft log. Raft log/stable
// metadata may use a separate Pebble instance to avoid competing with
// user data compaction.
type DB struct {
	pebble         *pebbledb.DB
	raftPebble     *pebbledb.DB
	logs           *logStore
	raft           *hraft.Raft
	fsm            *fsm
	trans          *transport
	cfg            Config
	publisher      *Publisher
	snapshotStore  hraft.SnapshotStore
	payloadEncoder *raftPayloadEncoder

	leaderCh chan bool
	opened   chan struct{} // closed once raft is there
	stopCh   chan struct{}
	stopped  chan struct{} // closed once Raft has stopped, with merging
	reads    sync.RWMutex  // see whileOpen

	loops   sync.WaitGroup // settleLoop and baseLoop
	settled chan struct{}  // see baseLoop
	sent    rowsSent

	// Apply coalescer: Replicate submits to applyCh; one loop pops
	// requests, merges concurrent ones into a single pebble.Batch,
	// and submits a single raft.Apply with the merged Repr. Collapses
	// N small log entries and N FSM commits into one.
	applyCh chan *applyReq
	merging sync.Mutex // held while the loop uses what the requests have, which is only before Raft stops
}

type applyReq struct {
	queued time.Time
	repr   []byte
	done   chan error
}

const (
	// raftMergeBatch caps how many concurrent Replicate calls merge
	// into one raft.Apply. 128 keeps tail-latency bounded while
	// amortising AE round-trip + FSM Apply + Pebble commit overhead
	// over many submitters.
	raftMergeBatch   = 128
	raftApplyChanBuf = 1024
)

// Open wires raft on top of the caller's data Pebble store. When
// raftStores is supplied, raft log/stable metadata use raftStores[0];
// otherwise they fall back to pdb for legacy shared-store deployments.
// Close does not close either Pebble store; callers retain ownership.
func Open(ctx context.Context, cfg Config, pdb *pebbledb.DB, raftStores ...*pebbledb.DB) (*DB, error) {
	if cfg.ApplyWindow < 0 || cfg.ApplyWindow > MaxApplyWindow || (cfg.ApplyWindow > 1 && !cfg.QuorumSync) {
		return nil, fmt.Errorf("raft: apply window must be 0..%d and requires quorum sync above 1", MaxApplyWindow)
	}
	if pdb == nil {
		return nil, fmt.Errorf("raft: pdb is required")
	}
	if cfg.SelfID == "" {
		return nil, fmt.Errorf("raft: SelfID is required")
	}
	if cfg.BindAddr == "" {
		return nil, fmt.Errorf("raft: BindAddr is required")
	}
	if cfg.Path == "" {
		return nil, fmt.Errorf("raft: Path is required (for snapshot dir)")
	}
	payloadEncoder, err := newRaftPayloadEncoder(cfg)
	if err != nil {
		return nil, err
	}
	cfg.LogCompression = payloadEncoder.mode
	cfg.LogCompressionMinBytes = payloadEncoder.minBytes
	cfg.LogCompressionMinSavingsRatio = payloadEncoder.minSavingsRatio
	cfg.LogCompressionSkipCooldown = payloadEncoder.skipCooldown
	raftPDB := pdb
	if len(raftStores) > 0 && raftStores[0] != nil {
		raftPDB = raftStores[0]
	}

	logOutput := cfg.LogOutput
	if logOutput == nil {
		logOutput = os.Stderr
	}

	d := &DB{
		pebble:         pdb,
		raftPebble:     raftPDB,
		cfg:            cfg,
		payloadEncoder: payloadEncoder,
		leaderCh:       make(chan bool, 8),
		opened:         make(chan struct{}),
		stopCh:         make(chan struct{}),
		stopped:        make(chan struct{}),
		settled:        make(chan struct{}, 1),
		applyCh:        make(chan *applyReq, raftApplyChanBuf),
	}

	logs, stable := newRaftStores(raftPDB, cfg.QuorumSync)
	d.logs = logs
	logs.stats = cfg.WriteStats
	snaps, err := newSnapshotStore(cfg.Path + "/snapshots")
	if err != nil {
		return nil, fmt.Errorf("snapshot store: %w", err)
	}
	// HashiCorp creates snapshots/snapshots under the group root.
	// Publish newly created stores before any voter can reply.
	for _, path := range []string{cfg.Path + "/snapshots", cfg.Path} {
		if err := syncStoreDir(vfs.Default, path); err != nil {
			return nil, fmt.Errorf("sync store directory %s: %w", path, err)
		}
	}
	d.fsm = newFSM(pdb, cfg.CommittedApplier)
	d.fsm.out = asWriter(logOutput)
	if cfg.Group != "" {
		d.fsm.group = cfg.Group + ": "
	}
	d.snapshotStore = snaps
	if d.fsm.history, err = openHistory(logs, stable, snaps, pdb); err != nil {
		return nil, fmt.Errorf("raft log: %w", err)
	}
	logs.begins = d.fsm.history.losesBeginning
	asksRaft := func(what func(*hraft.Raft) uint64) func() uint64 {
		return func() uint64 {
			<-d.opened
			return what(d.raft)
		}
	}
	d.fsm.committed, d.fsm.applied, d.fsm.term = asksRaft((*hraft.Raft).CommitIndex), asksRaft((*hraft.Raft).AppliedIndex), asksRaft((*hraft.Raft).CurrentTerm)
	d.fsm.members = func() hraft.Configuration {
		<-d.opened
		return d.raft.GetConfiguration().Configuration()
	}
	logs.cut = func() { d.fsm.lost(d.fsm.applied()) } // on the goroutine that passes on the entries

	t := &transport{logs: logs, commitTimeout: cfg.commitTimeout(), needs: d.fsm.asks, asked: d.askedForRows, corrects: d.fsm.history.corrects, overlooked: d.fsm.history.overlooked,
		begins: func() { d.fsm.history.begun.Store(true) }, term: d.fsm.term}
	if cfg.StreamLayer != nil {
		// Multi-Raft: a shared MuxAcceptor provided this shard's
		// StreamLayer. NewNetworkTransport drives raft's wire
		// protocol on top.
		t.NetworkTransport = hraft.NewNetworkTransport(cfg.StreamLayer, 3, 10*time.Second, asWriter(logOutput))
	} else {
		tcp, err := hraft.NewTCPTransport(cfg.BindAddr, nil, 3, 10*time.Second, asWriter(logOutput))
		if err != nil {
			return nil, fmt.Errorf("tcp transport: %w", err)
		}
		t.NetworkTransport = tcp
	}
	d.trans = t

	rcfg := hraft.DefaultConfig()
	rcfg.LocalID = hraft.ServerID(cfg.SelfID)
	rcfg.HeartbeatTimeout = cfg.heartbeat()
	rcfg.ElectionTimeout = cfg.election()
	rcfg.LeaderLeaseTimeout = cfg.leaderLease()
	rcfg.CommitTimeout = cfg.commitTimeout()
	rcfg.SnapshotInterval = cfg.snapshotInterval()
	rcfg.SnapshotThreshold = cfg.snapshotThreshold()
	rcfg.ShutdownOnRemove = false // a leader that leaves the group goes on as a follower: only Close stops Raft
	rcfg.LogOutput = asWriter(logOutput)

	if cfg.Bootstrap {
		begun := firstTerm{stable}
		hasState, err := hraft.HasExistingState(logs, begun, snaps)
		if err != nil {
			return nil, fmt.Errorf("HasExistingState: %w", err)
		}
		if !hasState {
			peers := cfg.PeerAddrs
			if len(peers) == 0 {
				peers = map[string]string{cfg.SelfID: cfg.BindAddr}
			}
			var configuration hraft.Configuration
			for id, addr := range peers {
				configuration.Servers = append(configuration.Servers, hraft.Server{
					Suffrage: hraft.Voter,
					ID:       hraft.ServerID(id),
					Address:  hraft.ServerAddress(addr),
				})
			}
			if err := hraft.BootstrapCluster(rcfg, logs, begun, snaps, t, configuration); err != nil {
				return nil, fmt.Errorf("BootstrapCluster: %w", err)
			}
		}
	}

	if rcfg.NoSnapshotRestoreOnStart, err = d.fsm.resume(rcfg.LocalID); err != nil {
		return nil, fmt.Errorf("resume the store: %w", err)
	}
	votes := &raftVotes{stableStore: stable, overlooked: d.fsm.history.overlooked}
	r, err := hraft.NewRaft(rcfg, d.fsm, raftLogs{logs, d.fsm, d.is}, votes, offeredSnapshots{snaps, d.fsm}, t)
	if err != nil {
		return nil, fmt.Errorf("NewRaft: %w", err)
	}
	r.RegisterObserver(hraft.NewObserver(nil, false, func(o *hraft.Observation) bool {
		if state, ok := o.Data.(hraft.RaftState); ok {
			t.becomes(state, r.State)
		}
		return votes.hears(o)
	}))
	t.becomes(hraft.Candidate, r.State) // it can be one since NewRaft
	d.raft = r
	close(d.opened)

	go d.forwardLeaderChanges()
	go d.applyLoop()
	d.loops.Go(d.settleLoop)
	d.loops.Go(d.baseLoop)

	_ = ctx
	return d, nil
}

// firstTerm lets Raft create a group although the node is in term 1. hraft.BootstrapCluster writes this term, and then who the
// members are. If a crash comes in between, Raft would take the group for one that is there, and wait for a leader who
// knows the members.
type firstTerm struct{ *stableStore }

func (s firstTerm) GetUint64(key []byte) (uint64, error) {
	term, err := s.stableStore.GetUint64(key)
	if term == 1 {
		term = 0
	}
	return term, err
}

func asWriter(w interface{ Write(p []byte) (int, error) }) *osFileLike {
	return &osFileLike{w: w}
}

// osFileLike adapts an io.Writer to the *os.File parameter hashicorp/raft
// historically expected. raft only calls Write on it.
type osFileLike struct {
	w interface{ Write(p []byte) (int, error) }
}

func (f *osFileLike) Write(p []byte) (int, error) { return f.w.Write(p) }

func (d *DB) forwardLeaderChanges() {
	src := d.raft.LeaderCh()
	for {
		select {
		case <-d.stopCh:
			return
		case isLeader, ok := <-src:
			if !ok {
				return
			}
			d.fsm.wake() // it can be that this node must not lead: see giveUpLead
			select {
			case d.leaderCh <- isLeader:
			default:
				// Buffer full; drop. Consumers only need to know the
				// current state, not full history.
			}
		}
	}
}

// settleLoop ends the doubt of the store after the log has lost its end. The next command
// ends it too, but there may be none for long, and until then this node answers with writes
// that the others do not have.
func (d *DB) settleLoop() {
	said := ""
	for {
		for wait := 25 * time.Millisecond; d.fsm.inDoubt() || d.fsm.misled.Load() && d.IsLeader(); wait = min(2*wait, time.Second) {
			err := d.fsm.settleNow()
			if d.fsm.mustNotLead() && d.IsLeader() {
				err = d.giveUpLead()
			}
			if err != nil && err.Error() != said {
				said = err.Error()
				d.fsm.say("compare the store with the log: %v", err)
			}
			select {
			case <-d.stopCh:
				return
			case <-time.After(wait):
			}
		}
		select {
		case d.settled <- struct{}{}:
		default:
		}
		select {
		case <-d.stopCh:
			return
		case <-d.fsm.doubt:
		}
	}
}

// Close stops raft and the transport. Does NOT close the Pebble store
// — the storage layer keeps ownership.
func (d *DB) Close() error {
	if d == nil {
		return nil
	}
	select {
	case <-d.stopCh:
	default:
		close(d.stopCh)
	}
	if d.raft != nil {
		if err := d.raft.Shutdown().Error(); err != nil {
			return fmt.Errorf("raft shutdown: %w", err)
		}
	}
	d.merging.Lock()
	select {
	case <-d.stopped:
	default:
		close(d.stopped)
	}
	d.merging.Unlock()
	d.loops.Wait()
	if closer := d.trans; closer != nil {
		_ = closer.Close()
	}
	d.reads.Lock()
	defer d.reads.Unlock()
	if d.logs != nil {
		d.logs.closing() // a goroutine of Raft can still come: see logStore.open
	}
	return nil
}

var errClosing = errors.New("raft: db closing")

// whileOpen lets a caller look into the log or the snapshots. Close waits for that, because the stores are closed right
// after it, and nobody gets to them any more.
func (d *DB) whileOpen(look func() error) error {
	d.reads.RLock()
	defer d.reads.RUnlock()
	select {
	case <-d.stopped:
		return errClosing
	default:
		return look()
	}
}

// ask waits for an answer of Raft, but not longer than Raft runs. When that stops, it leaves some
// requests without one, such as those for entries that the state machine has not got yet. Nobody knows
// then whether the group has the entry.
func (d *DB) ask(answer func() error) error {
	answered := make(chan error, 1)
	go func() { answered <- answer() }()
	select {
	case err := <-answered:
		return err
	case <-d.stopped:
		return errClosing
	}
}

// askWithin does not wait for ever for a group that answers heartbeats, but takes no entries.
func (d *DB) askWithin(limit time.Duration, answer func() error) error {
	answered := make(chan error, 1)
	go func() { answered <- d.ask(answer) }()
	select {
	case err := <-answered:
		return err
	case <-time.After(limit):
		return fmt.Errorf("raft: the group has not answered in %s", limit)
	}
}

// asked is an ApplyFuture that ends when Raft stops: see ask.
type asked struct {
	hraft.ApplyFuture
	d *DB
}

func (a asked) Error() error { return a.d.ask(a.ApplyFuture.Error) }

func (d *DB) apply(data []byte, timeout time.Duration) hraft.ApplyFuture {
	return asked{d.raft.Apply(data, timeout), d}
}

// LocalAddr returns the bound address of the raft transport (useful in
// tests that pass "127.0.0.1:0" to grab an ephemeral port).
func (d *DB) LocalAddr() net.Addr {
	if d.trans == nil {
		return nil
	}
	return netAddrFromString(string(d.trans.LocalAddr()))
}

// IsLeader reports whether this node is the current raft leader.
// Safe on a nil receiver — the single-node server path wraps a
// (*DB)(nil) in a LeaderGate interface, so without this guard the
// metrics collector segfaults seconds after the server binds.
func (d *DB) IsLeader() bool {
	if d == nil || d.raft == nil {
		return false
	}
	return d.raft.State() == hraft.Leader
}

// leads returns the term in which this node leads.
func (d *DB) leads() (term uint64, ok bool) {
	term = d.Term()
	return term, d.IsLeader() && d.Term() == term // it never goes down, so it was this one all the time
}

// LogCompressionStats returns cumulative raft log compression counters.
func (d *DB) LogCompressionStats() LogCompressionStats {
	if d == nil || d.payloadEncoder == nil {
		return LogCompressionStats{}
	}
	return d.payloadEncoder.Stats()
}

// LeaderObservation returns a channel that receives true on becoming
// leader, false on losing leadership.
func (d *DB) LeaderObservation() <-chan bool { return d.leaderCh }

// LeaderInfo returns the current leader's id and bind address according
// to local state. Empty strings mean no leader is known yet.
func (d *DB) LeaderInfo() (id, addr string) {
	if d.raft == nil {
		return "", ""
	}
	rawAddr, rawID := d.raft.LeaderWithID()
	return string(rawID), string(rawAddr)
}

// Removed reports whether the leader took this node out of the group, so that it
// gets no more writes. The node still knows its last leader for a short while.
func (d *DB) Removed() bool {
	if d == nil || d.raft == nil {
		return false
	}
	if id, _ := d.LeaderInfo(); id != "" {
		return false
	}
	servers := d.raft.GetConfiguration().Configuration().Servers
	return len(servers) > 0 && !slices.ContainsFunc(servers, func(s hraft.Server) bool { return string(s.ID) == d.cfg.SelfID })
}

// AttachPublisher wires a CDC Publisher onto the FSM. After this
// call every committed batch emits ChangeEvents the publisher fans
// out to its subscribers.
func (d *DB) AttachPublisher(p *Publisher) {
	d.publisher = p
	if d.fsm != nil {
		d.fsm.AttachPublisher(p)
	}
}

// Publisher returns the attached publisher (nil if none).
func (d *DB) Publisher() *Publisher { return d.publisher }

// SnapshotMetadata mirrors hraft.SnapshotMeta with cefas-friendly
// names so the API layer can re-encode it without importing the
// hashicorp/raft package.
type SnapshotMetadata struct {
	ID          string
	Index       uint64
	Term        uint64
	UnixSeconds int64
	SizeBytes   int64
}

// ListSnapshots returns metadata for every retained raft snapshot.
// Used by the admin PITR surface.
func (d *DB) ListSnapshots() ([]SnapshotMetadata, error) {
	if d.snapshotStore == nil {
		return nil, nil
	}
	metas, err := d.snapshotStore.List()
	if err != nil {
		return nil, err
	}
	out := make([]SnapshotMetadata, 0, len(metas))
	for _, m := range metas {
		out = append(out, SnapshotMetadata{
			ID:        m.ID,
			Index:     m.Index,
			Term:      m.Term,
			SizeBytes: m.Size,
		})
	}
	return out, nil
}

// LeaderHTTPAddr returns the leader's HTTP base URL when known, or "".
// Satisfies storage.Replicator.LeaderHTTPAddr.
func (d *DB) LeaderHTTPAddr() string {
	id, _ := d.LeaderInfo()
	if id == "" || len(d.cfg.PeerHTTPAddrs) == 0 {
		return ""
	}
	return d.cfg.PeerHTTPAddrs[id]
}

// PeerHTTPAddrs returns the HTTP base URLs of the other nodes, by ID, as far as they are
// known.
func (d *DB) PeerHTTPAddrs() map[string]string {
	others := maps.Clone(d.cfg.PeerHTTPAddrs)
	delete(others, d.cfg.SelfID)
	return others
}

// SelfID returns the configured raft ServerID for this node.
func (d *DB) SelfID() string { return d.cfg.SelfID }

// BindAddr returns the raft bind address for this node.
func (d *DB) BindAddr() string { return d.cfg.BindAddr }

// WaitLeader blocks until this node IS the leader, or ctx is done.
func (d *DB) WaitLeader(ctx context.Context) error {
	for !d.IsLeader() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.leaderCh:
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil
}

// WaitFollower blocks until this node is NOT the leader.
func (d *DB) WaitFollower(ctx context.Context) error {
	for d.IsLeader() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.leaderCh:
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil
}

// AddVoter asks the current leader to add `id` at `addr` as a voter.
// Only callable on the leader. `prevIndex == 0` means "no previous
// index check" — the safe default for fresh joins.
func (d *DB) AddVoter(id, addr string, timeout time.Duration) error {
	if !d.IsLeader() {
		return ErrNotLeader
	}
	if err := d.waitForBase(timeout); err != nil {
		return err
	}
	return d.changeMembers(timeout, func() hraft.Future {
		return d.raft.AddVoter(hraft.ServerID(id), hraft.ServerAddress(addr), 0, timeout)
	})
}

// RemoveServer asks the leader to remove `id` from the cluster.
func (d *DB) RemoveServer(id string, timeout time.Duration) error {
	if !d.IsLeader() {
		return ErrNotLeader
	}
	return d.changeMembers(timeout, func() hraft.Future { return d.raft.RemoveServer(hraft.ServerID(id), 0, timeout) })
}

func (d *DB) changeMembers(timeout time.Duration, change func() hraft.Future) error {
	wait := timeout
	if wait <= 0 {
		wait = d.cfg.applyTimeout()
	}
	if err := d.outgrow(wait); err != nil {
		return err
	}
	// The group must have confirmed that this node leads, or else there could be two changes at a time. Raft goes by
	// how far the group is. After a crash that can be how far it was before.
	if err := d.askWithin(wait, d.raft.Barrier(wait).Error); err != nil {
		return mapApplyError(err)
	}
	err := d.ask(change().Error)
	if errors.Is(err, hraft.ErrEnqueueTimeout) && d.missedChange() {
		return ErrNotLeader
	}
	return err
}

// missedChange is called when Raft takes no change of the members of the group. If the last one is certain, this
// leader has missed that, and always will: see fsm.membersFor. Then it gives the lead to another node, and finds
// out as a follower. It returns whether it did.
func (d *DB) missedChange() bool {
	var last *members
	err := d.whileOpen(func() (err error) {
		last, err = d.fsm.history.lastChange(0, math.MaxUint64)
		return err
	})
	if err != nil || last != nil && last.index > d.raft.AppliedIndex() {
		return false
	}
	return slices.ContainsFunc(d.raft.GetConfiguration().Configuration().Servers, func(s hraft.Server) bool {
		return s.Suffrage == hraft.Voter && string(s.ID) != d.cfg.SelfID && d.CanLead(string(s.ID)) == nil &&
			d.TransferLeadership(string(s.ID), string(s.Address), d.cfg.election()) == nil
	})
}

// ErrFollowerBehind means that a node cannot take over the lead now. The leader goes
// on, without any effect of the attempt.
var ErrFollowerBehind = errors.New("cefas/raft: the node does not answer, or lacks too much of the log to lead")

// ErrTransferFailed means that a node did not take over the lead, which it should have.
var ErrTransferFailed = errors.New("cefas/raft: the node did not take over the lead")

// maxTransferLag is how many log entries a follower may lack to get the lead.
const maxTransferLag = 1024

// CanLead returns nil if a follower has told this leader that it has nearly all of the
// log, so that it could take over now, or an ErrFollowerBehind.
func (d *DB) CanLead(id string) error {
	if said := d.trans.lastHeard(hraft.ServerID(id)); said.needs != noNeed && said.needs >= d.fsm.needs() && said.term == d.Term() {
		return fmt.Errorf("%w: %s waits for a snapshot of another voter", ErrFollowerBehind, id)
	}
	return d.confirms(id)
}

func (d *DB) confirms(id string) error {
	f, last := d.trans.follower(hraft.ServerID(id)), d.raft.LastIndex()
	if f.term == d.Term() && !f.fails && f.has+maxTransferLag >= last {
		return nil
	}
	return fmt.Errorf("%w: %s confirmed entry %d of %d in term %d", ErrFollowerBehind, id, f.has, last, f.term)
}

// Voters returns the voters of the group, and those of them that have confirmed most of
// the log to this leader, itself included. The others may not answer.
func (d *DB) Voters() (all, answer []string) {
	for _, s := range d.raft.GetConfiguration().Configuration().Servers {
		if s.Suffrage != hraft.Voter {
			continue
		}
		all = append(all, string(s.ID))
		if id := string(s.ID); id == d.cfg.SelfID || d.confirms(id) == nil {
			answer = append(answer, id)
		}
	}
	return all, answer
}

// GaveLead reports whether a node may be the one that handed the lead to this one, as a
// node does before it stops, and has not come back since. It must not get the lead again:
// it would refuse all writes until it stops, and then leave the others without a leader.
func (d *DB) GaveLead(id string) bool { return d.trans.gaveLead(hraft.ServerID(id), d.Term()) }

// TransferLeadership asks the local leader to hand leadership to the
// supplied voter. It is a no-op when the requested target is this node.
//
// Meanwhile the leader refuses writes and strong reads. If the other node does not
// take over, an ErrTransferFailed, that should end after the election timeout. But
// hashicorp/raft (1.7.3) can go on for as long as it pauses after failures of the
// replication to that node, 10 s and more, or sends it a snapshot. So the transfer begins
// only once the node CanLead, which the leader may hear a moment after an election or
// after the node has started. Until then the leader goes on as usual.
func (d *DB) TransferLeadership(id, addr string, timeout time.Duration) error {
	if d == nil || d.raft == nil {
		return fmt.Errorf("raft: not initialised")
	}
	if id == "" || addr == "" {
		return fmt.Errorf("raft: leadership transfer target id and addr are required")
	}
	if id == d.cfg.SelfID {
		return nil
	}
	if !d.IsLeader() {
		return ErrNotLeader
	}
	wait := timeout
	if timeout <= 0 {
		wait = d.cfg.election()
	}
	until := time.Now().Add(wait)
	for err := d.CanLead(id); err != nil; err = d.CanLead(id) {
		if !d.IsLeader() {
			return ErrNotLeader
		}
		if time.Now().After(until) {
			return err
		}
		time.Sleep(5 * time.Millisecond)
	}
	done := make(chan error, 1)
	go func() {
		err := d.raft.LeadershipTransferToServer(hraft.ServerID(id), hraft.ServerAddress(addr)).Error()
		if err != nil {
			err = fmt.Errorf("%w: %s: %v", ErrTransferFailed, id, err)
			// It must confirm something before the next attempt.
			d.trans.setFollower(hraft.ServerID(id), follower{term: d.Term(), fails: true})
		}
		done <- err
	}()
	var late <-chan time.Time
	if timeout > 0 {
		late = time.After(time.Until(until))
	}
	select {
	case err := <-done:
		return err
	case <-late:
		return fmt.Errorf("%w: %s, after %s", ErrTransferFailed, id, timeout)
	case <-d.stopCh: // Close does not wait for the other node, so there may be no answer
		return errClosing
	}
}

// Barrier waits for all currently-committed log entries to be applied
// on this node. Used by tests that need a quiescent state, and by the
// strong-consistency read path in the storage layer. Returns ErrNotLeader
// if this node does not lead, or no longer.
func (d *DB) Barrier(timeout time.Duration) error {
	if d.raft == nil {
		return fmt.Errorf("raft: not initialised")
	}
	if d.fsm.inDoubt() {
		if err := d.outgrow(timeout); err != nil {
			return err
		}
		// The store may have to change even if no command follows. A barrier does not reach it.
		term, leads := d.leads()
		if !leads {
			return ErrNotLeader
		}
		d.fsm.lead(d.raft.LastIndex(), term)
		err := applyResult(d.apply(nil, timeout))
		if errors.Is(err, errNeedsRows) {
			return fmt.Errorf("%w: %w", ErrNotLeader, err) // soon: see giveUpLead
		}
		return err
	}
	return mapApplyError(d.ask(d.raft.Barrier(timeout).Error))
}

// outgrow makes the log of this leader as long as what Raft has applied here. If the other
// voters lost their last entries in a crash, and this one gave up its own for theirs, the log
// can be shorter. Raft never answers for the entries that take the place of applied ones.
func (d *DB) outgrow(timeout time.Duration) error {
	for until := time.Now().Add(timeout); d.raft.LastIndex() < d.raft.AppliedIndex(); d.raft.Apply(nil, timeout) {
		if !d.IsLeader() {
			return ErrNotLeader
		}
		if time.Now().After(until) {
			return fmt.Errorf("raft: the log is still shorter than what is applied, after %s", timeout)
		}
	}
	return nil
}

// canPropose returns nil on a leader whose store is what the log says. A new entry is made
// from the store.
func (d *DB) canPropose() error {
	if !d.IsLeader() {
		return ErrNotLeader
	}
	if d.fsm.inDoubt() {
		return d.Barrier(d.cfg.applyTimeout())
	}
	return nil
}

// Replicate ships a serialized pebble.Batch through raft and waits for
// it to commit + apply locally. Returns ErrNotLeader if this node
// isn't the leader.
//
// Concurrent calls coalesce through applyLoop: multiple in-flight
// Replicates queue on applyCh and the loop merges up to raftMergeBatch
// into a single raft.Apply. Each caller still gets its own done
// channel and an independent error.
func (d *DB) Replicate(repr []byte) error {
	if err := d.canPropose(); err != nil {
		return err
	}
	if len(repr) == 0 {
		return nil
	}
	stats := d.cfg.WriteStats
	start := stats.Start()
	if stats != nil {
		defer stats.Since(writestats.Replicate, start)
	}
	req := &applyReq{
		queued: start,
		repr:   repr,
		done:   make(chan error, 1),
	}
	select {
	case d.applyCh <- req:
	case <-d.stopCh:
		return errClosing
	}
	select {
	case err := <-req.done:
		return err
	case <-d.stopped: // nobody uses repr any more
		select {
		case err := <-req.done:
			return err
		default:
			return errClosing // the group can have it all the same: see ask
		}
	}
}

// Term returns the current Raft term.
func (d *DB) Term() uint64 {
	if d == nil || d.raft == nil {
		return 0
	}
	return d.raft.CurrentTerm()
}

// ReplicateInTerm is Replicate for a batch that is right only while this node
// has led without interruption since term. The batch gets its own log entry, and
// no replica applies it if the entry has another term. A crash takes neither the
// entry nor those before it: see logStore.options.
func (d *DB) ReplicateInTerm(repr []byte, term uint64) error {
	if err := d.canPropose(); err != nil {
		return err
	}
	repr, done, err := d.forEarlier(repr)
	var data []byte
	if err == nil {
		data, err = d.payloadEncoder.Encode(repr)
	}
	if err != nil {
		return fmt.Errorf("raft apply: encode payload: %w", err)
	}
	err = applyResult(asked{d.raft.ApplyLog(hraft.Log{Data: data, Extensions: inTerm(term)}, d.cfg.applyTimeout()), d})
	if err == nil && done != nil {
		done()
	}
	return err
}

// rejectQueuedApplies ends the requests that are not in an entry yet. A racing sender that
// misses this drain still observes stopped in Replicate.
func (d *DB) rejectQueuedApplies() {
	for {
		select {
		case req := <-d.applyCh:
			req.done <- errClosing
		default:
			return
		}
	}
}

// applyLoop merges concurrent Replicate calls into a single raft.Apply.
// Producer batches are independent (different keys → different
// payloads), so merge order within a single apply call is irrelevant;
// across calls, raft's log ordering guarantees the usual sequential
// semantics.
//
// Exactly one goroutine submits the merged entries, including when
// local completion of earlier entries overlaps the next submission.
//
// When Raft stops, it can leave an entry without an answer: see ask. Then the loop waits for ever. It does
// not use ask, which is one goroutine for each entry and makes writes slower. So nobody may wait for the loop.
func (d *DB) applyLoop() {
	window := newApplyWindow(d.cfg.ApplyWindow)
	defer window.close()
	for {
		var first *applyReq
		select {
		case <-d.stopCh:
			d.rejectQueuedApplies()
			return
		case first = <-d.applyCh:
		}
		if p, ok := d.submit(first); ok {
			window.track(p)
		}
	}
}

// submit makes an entry of a request and those that wait behind it. It returns false if there is none.
func (d *DB) submit(first *applyReq) (pendingApply, bool) {
	d.merging.Lock()
	defer d.merging.Unlock()
	select {
	case <-d.stopped: // and Replicate has returned
		return pendingApply{}, false
	default:
	}
	stats := d.cfg.WriteStats
	ready := drainApplyRequests(first, d.applyCh)
	if stats != nil {
		for _, req := range ready {
			stats.Since(writestats.Queue, req.queued)
		}
	}
	start := stats.Start()
	repr, reqs := mergeApplyRequests(ready)
	if len(reqs) == 0 {
		return pendingApply{}, false
	}

	// Leadership may have shifted between the IsLeader check and
	// here; bail out cleanly. Submitters retry against the new
	// leader through the existing not-leader path.
	if !d.IsLeader() {
		rejectApplyRequests(reqs, ErrNotLeader)
		return pendingApply{}, false
	}

	repr, done, err := d.forEarlier(repr)
	var cp []byte
	if err == nil {
		cp, err = d.payloadEncoder.encodeOwned(repr)
	}
	if err != nil {
		rejectApplyRequests(reqs, fmt.Errorf("raft apply: encode payload: %w", err))
		return pendingApply{}, false
	}
	stats.Since(writestats.Merge, start)
	start = stats.Start()
	future := d.raft.Apply(cp, d.cfg.applyTimeout())
	stats.Since(writestats.Submit, start)
	return pendingApply{future, reqs, done}, true
}

// forEarlier lets the first commands of this node also do what takesMark says. The function that it returns, if
// any, must be called once the group has the command.
func (d *DB) forEarlier(repr []byte) ([]byte, func(), error) {
	if d.fsm.markless.Load() {
		return repr, nil, nil
	}
	repr, err := takesMark(repr)
	return repr, func() { d.fsm.markless.Store(true) }, err
}

func mapApplyError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, hraft.ErrNotLeader),
		errors.Is(err, hraft.ErrLeadershipLost),
		errors.Is(err, hraft.ErrLeadershipTransferInProgress):
		return ErrNotLeader
	default:
		return err
	}
}

func netAddrFromString(s string) net.Addr {
	addr, err := net.ResolveTCPAddr("tcp", s)
	if err != nil {
		return nil
	}
	return addr
}

func syncStoreDir(fs vfs.FS, path string) error {
	dir, err := fs.OpenDir(path)
	if err != nil {
		return err
	}
	err = dir.Sync()
	closeErr := dir.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func newRaftStores(db *pebbledb.DB, quorumSync bool) (*logStore, *stableStore) {
	write := pebbledb.NoSync
	if quorumSync {
		write = pebbledb.Sync
	}
	return newLogStore(db, write), newStableStore(db, write)
}
