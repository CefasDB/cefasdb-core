package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/CefasDb/cefasdb/internal/placement"
	craft "github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/routing"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/writestats"
)

// ShardConfig configures a single shard's storage + raft. Most fields
// derive from the cluster-wide Manager config; the manager builds one
// of these per shard at start-up.
type ShardConfig struct {
	ShardID uint32

	StoragePath     string
	FsyncOnCommit   bool
	StorageProfile  string
	StorageTuning   pebble.PebbleTuning
	Backpressure    pebble.BackpressureOptions
	StreamRetention pebble.StreamRetentionOptions

	RaftPath      string
	RaftStorePath string
	SelfID        string
	BindAddr      string
	Bootstrap     bool
	PeerAddrs     map[string]string // raft peer ID → mux address (every peer's MuxAcceptor)
	PeerHTTPAddrs map[string]string

	StreamLayer craft.Config // partial config injected by the manager
	LogOutput   io.Writer
}

// Shard is what one placement says of a shard, with this node's replica of it:
// one pebble.DB, and the raft group that feeds it. A Shard never changes. After
// the placement does, the Manager has other ones, for the same stores.
type Shard struct {
	ID         uint32
	State      placement.ShardState
	Epoch      uint64
	Ranges     []placement.TokenRange
	Voters     []string
	NonVoters  []string
	LeaderHint string
	Fence      uint64 // see placement.ShardPlacement

	IsLocalVoter    bool
	IsLocalNonVoter bool

	// All nil if this node has no replica. Without peers there is no raft group.
	Storage     *pebble.DB
	RaftStorage *pebble.DB
	Raft        *craft.DB
}

func shardFromPlacement(meta placement.ShardPlacement, selfID string) *Shard {
	return &Shard{
		ID:              meta.ID,
		State:           meta.State,
		Epoch:           meta.Epoch,
		Ranges:          meta.Ranges,
		Voters:          meta.Voters,
		NonVoters:       meta.NonVoters,
		LeaderHint:      meta.LeaderHint,
		Fence:           meta.Fence,
		IsLocalVoter:    slices.Contains(meta.Voters, selfID),
		IsLocalNonVoter: slices.Contains(meta.NonVoters, selfID),
	}
}

// member reports whether the shard has a replica on this node. A placement
// without members has one on every node.
func (sh *Shard) member() bool {
	return sh.IsLocalVoter || sh.IsLocalNonVoter || len(sh.Voters)+len(sh.NonVoters) == 0
}

// HasReplica reports whether this node can read the shard from its own store. A node
// that left the group may never see the placement that says so.
func (sh *Shard) HasReplica() bool { return sh.Storage != nil && sh.member() && !sh.Raft.Removed() }

// ready returns an error if the replica on this node, if any, does not have the
// rows yet that the shard took over from another one.
func (sh *Shard) ready() error {
	if sh.HasReplica() && sh.Storage.Ownership().Epoch() < sh.Fence {
		return fmt.Errorf("%w (shard %d)", ErrReplicaBehind, sh.ID)
	}
	return nil
}

// Config bundles every input needed to bring up a multi-Raft node.
type Config struct {
	// Root is the parent directory for shard state. The manager
	// places shard N's Pebble store at Root/shards/N/state and its
	// raft state at Root/shards/N/raft.
	Root string

	// Shards is the cluster-wide shard count. Must be ≥ 1 and match
	// across every peer.
	Shards int

	// PlacementPath is the node-local cache of the versioned placement
	// catalog. Empty defaults to Root/placement.json.
	PlacementPath string

	// SelfID is this node's raft ServerID. Peers identify each other
	// by SelfID across every shard — the same node serves every
	// shard it hosts.
	SelfID string

	// MuxAddr is the TCP address the MuxAcceptor binds. Empty means
	// "single-Raft fallback" — the manager opens a per-shard TCP
	// transport instead. Tests with a single shard often use this
	// path to keep the surface tiny.
	MuxAddr string

	// Peers maps peer SelfID → mux address. Every peer must run the
	// same shard count and the same peer set.
	Peers map[string]string

	// ReplicationFactor limits fresh data-shard placement to this many
	// voters. Zero keeps the legacy every-peer voter set.
	ReplicationFactor int

	// PeerHTTPAddrs is the per-peer HTTP URL used to populate
	// raft.LeaderHTTPAddr() for 307 redirects.
	PeerHTTPAddrs map[string]string

	// PeerGRPCAddrs is the per-peer gRPC address. PeerScanShard dials
	// these addresses to call Replica.ScanShard on peers that host
	// shards this node does not replicate. Empty when single-node or
	// when cross-shard fan-in is not configured.
	PeerGRPCAddrs map[string]string

	// PeerDialOptions are those for calls to PeerGRPCAddrs. nil: neither TLS nor a token.
	PeerDialOptions []grpc.DialOption

	// NodeCapacity is advisory metadata recorded in the placement
	// catalog for this node. Zero values default to weight=1.
	NodeCapacity placement.NodeCapacity

	// Bootstrap is true for the first node started in a fresh
	// cluster. The manager only honours bootstrap for shards whose
	// state directories are empty (mirrors hraft's
	// HasExistingState contract).
	Bootstrap bool

	FsyncOnCommit       bool
	StorageProfile      string
	StorageTuning       pebble.PebbleTuning
	Backpressure        pebble.BackpressureOptions
	StorageLanes        pebble.LaneOptions
	StreamRetention     pebble.StreamRetentionOptions
	ChangeLogMode       string
	AdaptiveStorageMode bool
	StorageKeyLocks     bool
	QuorumSync          bool
	ApplyWindow         int
	WriteStats          *writestats.Recorder
	RaftProfile         string
	RaftTuning          pebble.PebbleTuning

	HeartbeatMS                   int
	ElectionMS                    int
	LeaderLeaseMS                 int
	CommitMS                      int
	ApplyTimeout                  time.Duration
	SnapshotEntries               uint64
	LogCompression                string
	LogCompressionMinBytes        int
	LogCompressionMinSavingsRatio float64
	LogCompressionSkipCooldown    time.Duration

	LogOutput io.Writer
}

// Manager owns every shard's storage + raft on a single node, plus
// the shared MuxAcceptor when multi-Raft mode is enabled.
type Manager struct {
	cfg           Config
	placementPath string
	mux           *craft.MuxAcceptor

	now atomic.Pointer[view]

	followMu sync.Mutex // held while the node switches to another view
	closed   bool
	onOpen   []func(*Shard)

	refreshed atomic.Pointer[[]byte] // the last placement of shard 0 that the node followed
	wake      chan struct{}          // shard 0 has another one

	routeWait time.Duration // see defaultRouteWait

	changing chan struct{}           // holds one element while a change of the placement runs
	tables   sync.RWMutex            // see LockTables
	testStep func(step string) error // see atStep

	ctx        context.Context // ends when the manager closes
	stop       context.CancelFunc
	background sync.WaitGroup
	closeOnce  sync.Once
	closeErr   error

	// peerDialer is nil in production and non-nil in tests that need to
	// swap real gRPC for an in-process connection.
	peerDialer peerDialer

	// peerWriters caches one *grpc.ClientConn per peer SelfID for the
	// cross-shard cascade path (see cross_shard_writer.go).
	peerWriters peerWriterCache
}

func newManager(cfg Config, placementPath string) *Manager {
	m := &Manager{
		cfg:           cfg,
		placementPath: placementPath,
		routeWait:     defaultRouteWait,
		wake:          make(chan struct{}, 1),
		changing:      make(chan struct{}, 1),
	}
	m.ctx, m.stop = context.WithCancel(context.Background())
	m.now.Store(&view{})
	return m
}

const (
	multiShardBlockCacheBudget = int64(2 << 30)
	multiShardMinBlockCache    = int64(64 << 20)
	multiShardMaxBlockCache    = int64(256 << 20)
	multiShardMemTableSize     = uint64(32 << 20)
)

// ErrNoLocalReplica means the request routes to a shard that this node
// does not host as a voter or non-voter replica.
var ErrNoLocalReplica = errors.New("cluster: no local replica for routed shard")

type NoLocalReplicaError struct {
	NodeID    string
	ShardID   uint32
	Voters    []string
	NonVoters []string
}

func (e *NoLocalReplicaError) Error() string {
	return fmt.Sprintf("cluster: node %s has no local replica for shard %d (voters=%v nonVoters=%v)", e.NodeID, e.ShardID, e.Voters, e.NonVoters)
}

func (e *NoLocalReplicaError) Is(target error) bool { return target == ErrNoLocalReplica }

// Open brings up every shard. Shards are opened sequentially so a
// failure in shard k cleanly tears down shards 0..k-1 before
// returning.
func Open(ctx context.Context, cfg Config) (*Manager, error) {
	if cfg.Shards <= 0 {
		cfg.Shards = 1
	}
	if cfg.SelfID == "" {
		return nil, errors.New("cluster: SelfID is required")
	}
	if cfg.Root == "" {
		return nil, errors.New("cluster: Root is required")
	}
	if cfg.LogOutput == nil {
		cfg.LogOutput = io.Discard
	}

	placementPath := placement.PlacementFilePath(cfg.Root, cfg.PlacementPath)
	cat, err := loadOrCreatePlacement(cfg, placementPath)
	if err != nil {
		return nil, err
	}
	mgr := newManager(cfg, placementPath)
	if cfg.MuxAddr != "" && len(cfg.Peers) > 0 {
		mux, err := craft.NewMuxAcceptor(cfg.MuxAddr, cfg.LogOutput)
		if err != nil {
			return nil, fmt.Errorf("mux: %w", err)
		}
		mgr.mux = mux
	}
	if err := mgr.follow(cat); err != nil {
		_ = mgr.Close()
		return nil, err
	}
	if shard0, _ := mgr.Shard(0); shard0.Storage != nil {
		shard0.Storage.OnApply(func([]pebble.KeyChange) {
			select {
			case mgr.wake <- struct{}{}:
			default:
			}
		}, placementSystemKey, []byte(splitFinalizeStatePrefix), []byte(rangeMoveFinalizeStatePrefix)) // see movingShards
	}
	if err := mgr.RefreshPlacement(); err != nil {
		fmt.Fprintf(cfg.LogOutput, "cluster: placement refresh skipped: %v\n", err)
	}
	mgr.background.Go(func() { mgr.followShard0(mgr.ctx) })
	mgr.startLeaderHintReconciliation()
	return mgr, nil
}

func loadOrCreatePlacement(cfg Config, path string) (placement.PlacementCatalog, error) {
	cat, err := placement.LoadPlacementFile(path)
	if err == nil {
		return placement.BackfillLeaderHints(cat), nil
	}
	if !os.IsNotExist(err) {
		return placement.PlacementCatalog{}, err
	}
	strategy := placement.PlacementStrategyTokenRange
	if hasExistingShardState(cfg.Root) {
		strategy = placement.PlacementStrategyLegacyModulo
	}
	cat = placement.DefaultPlacementWithReplicationFactor(cfg.Shards, cfg.SelfID, cfg.Peers, cfg.PeerHTTPAddrs, cfg.NodeCapacity, strategy, cfg.ReplicationFactor)
	if err := placement.SavePlacementFile(path, cat); err != nil {
		return placement.PlacementCatalog{}, err
	}
	return placement.BackfillLeaderHints(cat), nil
}

func hasExistingShardState(root string) bool {
	entries, err := os.ReadDir(filepath.Join(root, "shards"))
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		stateDir := filepath.Join(root, "shards", entry.Name(), "state")
		files, err := os.ReadDir(stateDir)
		if err == nil && len(files) > 0 {
			return true
		}
	}
	return false
}

// openShard opens this node's replica of a shard, one of a number of shards.
func (m *Manager) openShard(shard *Shard, shards int) error {
	shardID := shard.ID
	shardDir := filepath.Join(m.cfg.Root, "shards", fmt.Sprintf("%d", shardID))
	stateDir := filepath.Join(shardDir, "state")
	raftDir := filepath.Join(shardDir, "raft")
	raftStoreDir := filepath.Join(raftDir, "store")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", stateDir, err)
	}
	if err := os.MkdirAll(raftDir, 0o755); err != nil {
		return fmt.Errorf("mkdir %s: %w", raftDir, err)
	}

	st, err := pebble.Open(pebble.Options{
		Path:            stateDir,
		FsyncOnCommit:   m.cfg.FsyncOnCommit,
		Profile:         m.cfg.StorageProfile,
		Tuning:          storageTuningForShards(shards, m.cfg.StorageTuning),
		Backpressure:    m.cfg.Backpressure,
		Lanes:           pebble.DataLaneOptions(m.cfg.StorageLanes),
		StreamRetention: m.cfg.StreamRetention,
		ChangeLogMode:   m.cfg.ChangeLogMode,
		AdaptiveMode:    m.cfg.AdaptiveStorageMode,
		KeyLocks:        m.cfg.StorageKeyLocks,
		WriteStats:      m.cfg.WriteStats,
	})
	if err != nil {
		return fmt.Errorf("storage: %w", err)
	}

	if m.mux == nil && len(m.cfg.Peers) == 0 {
		// Single-node mode (no raft). The pebble.DB stands alone.
		shard.Storage = st
		return nil
	}

	raftProfile := m.cfg.RaftProfile
	if raftProfile == "" {
		raftProfile = pebble.ProfileRaft
	}
	raftStore, err := pebble.Open(pebble.Options{
		Path:          raftStoreDir,
		FsyncOnCommit: m.cfg.FsyncOnCommit,
		Profile:       raftProfile,
		Tuning:        m.cfg.RaftTuning,
	})
	if err != nil {
		_ = st.Close()
		return fmt.Errorf("raft storage: %w", err)
	}

	// A new shard has no leader that could add this node to the group. So all its
	// voters start with the same configuration: the first node of the cluster may
	// not be one of them.
	bootstrap := m.cfg.Bootstrap || shard.State == placement.ShardStateCreating && shard.IsLocalVoter

	// Build the per-shard raft config. PeerAddrs are filtered to this
	// shard's placement voters so replication-factor changes the actual
	// Raft quorum, not only the catalog metadata.
	rcfg := craft.Config{
		QuorumSync:                    m.cfg.QuorumSync,
		ApplyWindow:                   m.cfg.ApplyWindow,
		WriteStats:                    m.cfg.WriteStats,
		Path:                          raftDir,
		Group:                         fmt.Sprintf("shard %d", shardID),
		SelfID:                        m.cfg.SelfID,
		BindAddr:                      m.cfg.MuxAddr,
		Bootstrap:                     bootstrap,
		PeerAddrs:                     peersForVoters(m.cfg.Peers, shard.Voters),
		PeerHTTPAddrs:                 m.cfg.PeerHTTPAddrs,
		HeartbeatMS:                   m.cfg.HeartbeatMS,
		ElectionMS:                    m.cfg.ElectionMS,
		LeaderLeaseMS:                 m.cfg.LeaderLeaseMS,
		CommitMS:                      m.cfg.CommitMS,
		ApplyTimeout:                  m.cfg.ApplyTimeout,
		CommittedApplier:              st,
		SnapshotEntries:               m.cfg.SnapshotEntries,
		LogCompression:                m.cfg.LogCompression,
		LogCompressionMinBytes:        m.cfg.LogCompressionMinBytes,
		LogCompressionMinSavingsRatio: m.cfg.LogCompressionMinSavingsRatio,
		LogCompressionSkipCooldown:    m.cfg.LogCompressionSkipCooldown,
		LogOutput:                     m.cfg.LogOutput,
	}
	if m.mux != nil {
		sl, err := m.mux.RegisterGroup(shardID)
		if err != nil {
			_ = raftStore.Close()
			_ = st.Close()
			return fmt.Errorf("mux register group: %w", err)
		}
		rcfg.StreamLayer = sl
	}

	rdb, err := craft.Open(m.ctx, rcfg, st.Raw(), raftStore.Raw())
	if err != nil {
		if m.mux != nil {
			_ = m.mux.UnregisterGroup(shardID)
		}
		_ = raftStore.Close()
		_ = st.Close()
		return fmt.Errorf("raft open: %w", err)
	}
	st.AttachReplicator(rdb)
	shard.Storage = st
	shard.RaftStorage = raftStore
	shard.Raft = rdb
	return nil
}

func storageTuningForShards(shards int, tuning pebble.PebbleTuning) pebble.PebbleTuning {
	if shards <= 1 {
		return tuning
	}
	if tuning.BlockCacheSizeBytes <= 0 {
		perShard := multiShardBlockCacheBudget / int64(shards)
		if perShard < multiShardMinBlockCache {
			perShard = multiShardMinBlockCache
		}
		if perShard > multiShardMaxBlockCache {
			perShard = multiShardMaxBlockCache
		}
		tuning.BlockCacheSizeBytes = perShard
	}
	if tuning.MemTableSizeBytes == 0 {
		tuning.MemTableSizeBytes = multiShardMemTableSize
	}
	if tuning.MemTableStopWrites == 0 {
		tuning.MemTableStopWrites = 4
	}
	if tuning.MaxConcurrentCompactions == 0 {
		tuning.MaxConcurrentCompactions = 2
	}
	if tuning.L0CompactionConcurrency == 0 {
		tuning.L0CompactionConcurrency = 2
	}
	if tuning.L0CompactionFileThreshold == 0 {
		tuning.L0CompactionFileThreshold = 64
	}
	if tuning.L0StopWritesThreshold == 0 {
		tuning.L0StopWritesThreshold = 128
	}
	return tuning
}

func peersForVoters(peers map[string]string, voters []string) map[string]string {
	if len(peers) == 0 || len(voters) == 0 {
		return peers
	}
	out := make(map[string]string, len(voters))
	for _, id := range voters {
		if addr, ok := peers[id]; ok {
			out[id] = addr
		}
	}
	if len(out) == 0 {
		return peers
	}
	return out
}

// Router exposes the partition router so the API layer can look up a
// shard for a request's partition key.
func (m *Manager) Router() *routing.Router { return m.now.Load().router }

func (m *Manager) Placement() placement.PlacementCatalog { return m.now.Load().cat.Clone() }

func (m *Manager) RoutingEpoch() uint64 { return m.now.Load().cat.Epoch }

func (m *Manager) PlacementVersion() uint64 { return m.now.Load().cat.Version }

func (m *Manager) PlacementStrategy() string { return m.now.Load().cat.Strategy }

func (m *Manager) Nodes() []placement.NodeDescriptor {
	return slices.Collect(maps.Values(m.Placement().Nodes))
}

// Shard returns the per-shard handle.
func (m *Manager) Shard(id uint32) (*Shard, bool) {
	shards := m.now.Load().shards
	if int(id) >= len(shards) {
		return nil, false
	}
	return shards[id], true
}

// Shards returns every shard in ID order, also those without a replica on this
// node.
func (m *Manager) Shards() []*Shard { return slices.Clone(m.now.Load().shards) }

var ErrStaleRoute = errors.New("cluster: stale routing epoch")

type StaleRouteError struct {
	ClientEpoch  uint64
	CurrentEpoch uint64
}

func (e *StaleRouteError) Error() string {
	return fmt.Sprintf("cluster: stale routing epoch %d (current %d)", e.ClientEpoch, e.CurrentEpoch)
}

func (e *StaleRouteError) Is(target error) bool { return target == ErrStaleRoute }

func (m *Manager) AddShardVoter(shardID uint32, id, addr string, timeout time.Duration) error {
	return m.changeVoters(shardID, timeout, func(raft *craft.DB) error {
		return raft.AddVoter(id, addr, timeout)
	}, func(sh *placement.ShardPlacement) {
		if !slices.Contains(sh.Voters, id) {
			sh.Voters = append(sh.Voters, id)
		}
	})
}

func (m *Manager) AddVoterAllShards(id, addr string, timeout time.Duration) error {
	for _, sh := range m.Shards() {
		if sh.Raft == nil {
			continue
		}
		if err := m.AddShardVoter(sh.ID, id, addr, timeout); err != nil {
			return fmt.Errorf("shard %d: %w", sh.ID, err)
		}
	}
	return nil
}

func (m *Manager) RemoveShardServer(shardID uint32, id string, timeout time.Duration) error {
	return m.changeVoters(shardID, timeout, func(raft *craft.DB) error {
		return raft.RemoveServer(id, timeout)
	}, func(sh *placement.ShardPlacement) {
		sh.Voters = placement.RemoveString(sh.Voters, id)
		sh.NonVoters = placement.RemoveString(sh.NonVoters, id)
	})
}

func (m *Manager) RemoveServerAllShards(id string, timeout time.Duration) error {
	for _, sh := range m.Shards() {
		if sh.Raft == nil {
			continue
		}
		if err := m.RemoveShardServer(sh.ID, id, timeout); err != nil {
			return fmt.Errorf("shard %d: %w", sh.ID, err)
		}
	}
	return nil
}

// changeVoters changes the raft group of a shard that this node leads, and then
// its members in the placement.
func (m *Manager) changeVoters(shardID uint32, timeout time.Duration, do func(*craft.DB) error, edit func(*placement.ShardPlacement)) error {
	sh, ok := m.Shard(shardID)
	if !ok || sh.Raft == nil {
		return fmt.Errorf("cluster: shard %d has no raft group", shardID)
	}
	ctx, cancel := context.WithTimeout(m.ctx, timeout)
	defer cancel()
	changed := false
	err := m.change(ctx, timeout, func(_ context.Context, c *change) error {
		if err := c.finished(nil); err != nil {
			return err
		}
		if err := do(sh.Raft); err != nil {
			return err
		}
		changed = true
		after := placement.NextCatalog(c.before)
		edit(&after.Shards[shardID])
		after.Shards[shardID].Epoch = after.Epoch
		return c.publish(after)
	})
	if !errors.Is(err, pebble.ErrNotLeader) && !errors.Is(err, craft.ErrNotLeader) {
		return err
	}
	// Another node leads shard 0, so this one cannot tell the others. Or shard 0 itself waits for this:
	// its leader lacks rows, and one of the voters is gone.
	if !changed {
		if err := do(sh.Raft); err != nil {
			return err
		}
	}
	m.followMu.Lock()
	defer m.followMu.Unlock()
	// The epoch stays: the next placement that shard 0 gets has the next one, and
	// this node must follow that too.
	cat := m.now.Load().cat.Clone()
	edit(&cat.Shards[shardID])
	return m.use(cat)
}

// Close tears every shard down, all at the same time: each can take seconds when a
// peer does not answer.
func (m *Manager) Close() error {
	m.closeOnce.Do(func() {
		m.followMu.Lock()
		m.closed = true
		m.followMu.Unlock()
		m.stop()
		m.background.Wait()
		m.changing <- struct{}{} // wait for the change that is running, and let no other start
		shards := m.Shards()
		var working sync.WaitGroup
		for _, sh := range shards {
			if sh.Storage != nil { // its work may use the other shards
				working.Go(sh.Storage.EndBackground)
			}
		}
		working.Wait()
		errs := make([]error, len(shards))
		var closing sync.WaitGroup
		for i, sh := range shards {
			closing.Go(func() { errs[i] = m.closeShard(sh) })
		}
		closing.Wait()
		m.closeErr = errors.Join(errs...)
		if m.mux != nil {
			_ = m.mux.Close()
		}
		m.closePeerWriters()
	})
	return m.closeErr
}

func (m *Manager) closeShard(sh *Shard) error {
	var errs []error
	if sh.Raft != nil {
		errs = append(errs, sh.Raft.Close())
		if m.mux != nil {
			_ = m.mux.UnregisterGroup(sh.ID)
		}
	}
	if sh.RaftStorage != nil {
		errs = append(errs, sh.RaftStorage.Close())
	}
	if sh.Storage != nil {
		errs = append(errs, sh.Storage.Close())
	}
	return errors.Join(errs...)
}
