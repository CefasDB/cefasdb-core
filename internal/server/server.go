// Package server exposes cefas operations over HTTP/JSON.
//
// Phase 1 ships HTTP/JSON only. A gRPC server (generated from
// proto/cefas.proto) will plug in at Phase 2 — it will share the same
// underlying Server type and just translate from generated stubs.
//
// JSON shape: AttributeValue mirrors DynamoDB's single-letter tagged
// union, e.g. `{"S": "alice"}` or `{"N": "42"}`. Item is a flat object
// of attribute name → AttributeValue.
package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/metrics"
	"github.com/CefasDb/cefasdb/internal/placement"
	craft "github.com/CefasDb/cefasdb/internal/replication"
	backuphttp "github.com/CefasDb/cefasdb/internal/server/http/backup"
	clusterhttp "github.com/CefasDb/cefasdb/internal/server/http/cluster"
	"github.com/CefasDb/cefasdb/internal/server/http/httpx"
	itemhttp "github.com/CefasDb/cefasdb/internal/server/http/item"
	queryhttp "github.com/CefasDb/cefasdb/internal/server/http/query"
	streamhttp "github.com/CefasDb/cefasdb/internal/server/http/stream"
	tablehttp "github.com/CefasDb/cefasdb/internal/server/http/table"
	"github.com/CefasDb/cefasdb/internal/server/streamcore"
	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// Cluster is the optional cluster-management surface the API exposes
// when the server runs in Raft mode. nil means single-node.
type Cluster interface {
	IsLeader() bool
	LeaderInfo() (id, addr string)
	LeaderHTTPAddr() string
	AddVoter(id, addr string, timeout time.Duration) error
	RemoveServer(id string, timeout time.Duration) error
	Barrier(timeout time.Duration) error
	SelfID() string
	BindAddr() string
}

// ChangeStream is the CDC subset of the Cluster surface. Implemented
// by *raft.DB when CDC is wired; nil when the server runs without
// raft or without an attached publisher.
type ChangeStream interface {
	SubscribeChanges(ctx context.Context) (<-chan ChangeEvent, func())
	ListSnapshots() ([]SnapshotMetadata, error)
}

// ChangeEvent is the wire-agnostic shape of a CDC entry. It is a
// type alias to streamcore.ChangeEvent so internal/api and
// internal/api/http/stream share a single source of truth.
type ChangeEvent = streamcore.ChangeEvent

// SnapshotMetadata mirrors raft.SnapshotMetadata for API consumers.
type SnapshotMetadata struct {
	ID          string
	Index       uint64
	Term        uint64
	UnixSeconds int64
	SizeBytes   int64
}

type Server struct {
	core
	stream    ChangeStream    // nil when no CDC source attached
	validator *auth.Validator // nil when auth disabled (dev mode)
	backups   BackupSchedulerStatusProvider
	lifecycle *Lifecycle
}

type BackupSchedulerStatusProvider interface {
	Status() pebble.ScheduledBackupStatus
}

// AttachChangeStream wires the CDC source. Passing nil keeps the
// stream endpoints off.
func (s *Server) AttachChangeStream(c ChangeStream) { s.stream = c }

// backupChangeStream adapts s.stream into the minimal interface the
// backup handler package expects. Returns nil when no stream is
// attached so the handlers can short-circuit with an empty list.
func (s *Server) backupChangeStream() backuphttp.ChangeStream {
	if s.stream == nil {
		return nil
	}
	return backupChangeStreamAdapter{cs: s.stream}
}

type backupChangeStreamAdapter struct {
	cs ChangeStream
}

func (a backupChangeStreamAdapter) ListSnapshots() ([]backuphttp.SnapshotMetadata, error) {
	metas, err := a.cs.ListSnapshots()
	if err != nil {
		return nil, err
	}
	out := make([]backuphttp.SnapshotMetadata, len(metas))
	for i, m := range metas {
		out[i] = backuphttp.SnapshotMetadata{
			ID:          m.ID,
			Index:       m.Index,
			Term:        m.Term,
			UnixSeconds: m.UnixSeconds,
			SizeBytes:   m.SizeBytes,
		}
	}
	return out, nil
}

func (s *Server) AttachBackupScheduler(p BackupSchedulerStatusProvider) { s.backups = p }

// AttachMetrics wires the Prometheus surface. When attached, every
// handler records latency + outcome; /metrics serves the registry.
func (s *Server) AttachMetrics(m *metrics.Metrics) { s.metrics = m }

func New(db *pebble.DB, cat *catalog.Catalog) *Server {
	if db != nil && cat != nil {
		cat.Follow()
		db.AttachTTLResolver(cat.Describe)
		db.SetDerivedTables(cat)
	}
	return &Server{core: core{db: db, cat: cat}, lifecycle: NewLifecycle()}
}

// AttachManager wires the multi-shard manager. Pass nil to keep the
// server single-shard. When attached, every PK-bearing handler
// resolves the table descriptor on shard 0 (the metadata shard) and
// routes the actual write/read to the shard that owns the PK.
func (s *Server) AttachManager(m *cluster.Manager) { s.attachManager(m) }

func (s *Server) compactKeys(table, lowerB64, upperB64 string, parallelize bool) ([]pebble.CompactionResult, error) {
	lower, err := base64.StdEncoding.DecodeString(lowerB64)
	if err != nil {
		return nil, fmt.Errorf("lower: %w", err)
	}
	upper, err := base64.StdEncoding.DecodeString(upperB64)
	if err != nil {
		return nil, fmt.Errorf("upper: %w", err)
	}
	return s.compact(table, lower, upper, parallelize)
}

// AttachCluster wires the optional cluster-management surface. Pass a
// *raft.DB; nil keeps the server in single-node mode.
func (s *Server) AttachCluster(c Cluster) { s.cluster = c }

// AttachAuth wires bearer-token validation onto every non-public
// route. Pass nil to keep the server open (dev mode).
func (s *Server) AttachAuth(v *auth.Validator) { s.validator = v }

// publicPaths bypass the auth middleware so probes and cluster status
// stay reachable on an unjoined or pre-credentialed node.
var publicPaths = map[string]bool{
	"/v1/Health":         true,
	"/v1/cluster/status": true,
	"/livez":             true,
	"/readyz":            true,
	"/startupz":          true,
	"/raftz":             true,
}

// Routes attaches cefas HTTP endpoints onto mux. Path layout follows
// DynamoDB-ish verbs as resources under /v1/. If AttachAuth has been
// called, every non-public route is wrapped in the bearer-token
// middleware; handlers then enforce per-operation, per-table scopes
// internally.
func (s *Server) Routes(mux *http.ServeMux) {
	register := func(path string, handler http.HandlerFunc) {
		var h http.Handler = handler
		if !publicPaths[path] && !withoutCatalog[path] {
			h = s.waitForCatalog(h)
		}
		if s.metrics != nil {
			h = s.instrument(path, h)
		}
		if s.validator != nil && !publicPaths[path] {
			h = s.validator.Middleware(publicPaths)(h)
		}
		mux.Handle(path, h)
	}
	tableHandlers := tablehttp.New(s.cat, tablehttp.Changes{Create: s.createTable, Change: s.changeTable})
	register("/v1/tables", tableHandlers.HandleTables) // POST=create, GET=list
	register("/v1/tables/", tableHandlers.HandleTable) // GET=describe
	streamHandlers := streamhttp.New(
		s.cat,
		s.db,
		s.stream,
		s.observeStreamIteratorFailure,
		s.observeStreamGetRecords,
	)
	streamHandlers.AttachTopologyGuard(func() error {
		if s.manager != nil && len(s.manager.Shards()) != 1 {
			return streamcore.ErrTopologyUnsupported
		}
		return nil
	})
	backupHandlers := backuphttp.New(s.db, s.cat, s.backupChangeStream(), s.restoredTable, s.compactKeys)
	itemHandlers := itemhttp.New(itemhttp.Deps{
		Cat:              s.cat,
		Put:              s.putItem,
		Delete:           s.deleteItem,
		Get:              s.getItem,
		BatchWrite:       s.batchWriteItem,
		BatchGet:         s.batchGet,
		EnsureStrongRead: s.ensureNodeStrongRead,
		WriteErr:         writeWriteErr,
		ObserveWrite:     s.observeItemWrite,
		ObserveRead:      s.observeItemRead,
	})
	queryHandlers := queryhttp.New(s.cat, queryhttp.Reads{
		Partition: s.read,
		Query:     s.queryPartition,
		Index:     s.queryByIndex,
		Spatial:   s.spatialQuery,
		SQL: func(ctx context.Context, plan cefassql.Plan) (*cefassql.Result, error) {
			return s.executeSQL(ctx, &cefassql.Executor{}, plan)
		},
		WriteErr: writeWriteErr,
	}, s.ensureNodeStrongRead, s.observeRangeMetric)
	register("/v1/ListStreams", streamHandlers.HandleListStreams)
	register("/v1/DescribeStream", streamHandlers.HandleDescribeStream)
	register("/v1/GetShardIterator", streamHandlers.HandleGetShardIterator)
	register("/v1/GetRecords", streamHandlers.HandleGetRecords)
	register("/v1/PutItem", itemHandlers.HandlePutItem)
	register("/v1/GetItem", itemHandlers.HandleGetItem)
	register("/v1/DeleteItem", itemHandlers.HandleDeleteItem)
	register("/v1/Query", queryHandlers.HandleQuery)
	register("/v1/TextQuery", queryHandlers.HandleTextQuery)
	register("/v1/TextAggregate", queryHandlers.HandleTextAggregate)
	register("/v1/UpdateTimeToLive", tableHandlers.HandleUpdateTimeToLive)
	register("/v1/BatchWriteItem", itemHandlers.HandleBatchWriteItem)
	register("/v1/BatchGetItem", itemHandlers.HandleBatchGetItem)
	register("/v1/SpatialQuery", queryHandlers.HandleSpatialQuery)
	register("/v1/Sql", queryHandlers.HandleSql)
	register("/v1/PartiQL", queryHandlers.HandlePartiQL)
	register("/v1/RestoreTableFromBackup", func(w http.ResponseWriter, r *http.Request) {
		defer s.lockTables()()
		backupHandlers.HandleRestoreTableFromBackup(w, r)
	})
	register("/v1/DeleteBackup", backupHandlers.HandleDeleteBackup)
	register("/v1/ApplyBackupRetention", backupHandlers.HandleApplyBackupRetention)
	register("/v1/Health", s.handleHealth)
	register("/livez", s.handleLivez)
	register("/readyz", s.handleReadyz)
	register("/startupz", s.handleStartupz)
	register("/raftz", s.handleRaftz)
	clusterHandlers := clusterhttp.New(s.cluster, s.manager, writeWriteErr, s.clusterStatusExtras)
	register("/v1/cluster/status", clusterHandlers.HandleStatus)
	register("/v1/cluster/AddVoter", clusterHandlers.HandleAddVoter)
	register("/v1/cluster/RemoveServer", clusterHandlers.HandleRemoveServer)
	register("/v1/cluster/placement/plan", clusterHandlers.HandlePlacementPlan)
	register("/v1/cluster/placement/apply", clusterHandlers.HandlePlacementApply)
	register("/v1/cluster/placement/audit", clusterHandlers.HandlePlacementAudit)
	register("/v1/cluster/placement/split/finalize", clusterHandlers.HandleSplitFinalize)
	register("/v1/cluster/placement/split/rollback", clusterHandlers.HandleSplitRollback)
	register("/v1/cluster/placement/range-move/finalize", clusterHandlers.HandleRangeMoveFinalize)
	if s.metrics != nil {
		mux.Handle("/metrics", s.metrics.Handler())
	}
	mux.HandleFunc("/v1/Stream", streamHandlers.HandleStream)
	mux.HandleFunc("/v1/admin/snapshots", backupHandlers.HandleListSnapshots)
	mux.Handle("/v1/admin/compact", s.waitForCatalog(http.HandlerFunc(backupHandlers.HandleCompact)))
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.db.Health(r.Context()); err != nil {
		writeErr(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// clusterStatusExtras supplies the optional sections of the
// /v1/cluster/status payload (hot ranges, backup scheduler) so the
// clusterhttp package never has to import internal/metrics or
// internal/storage directly.
func (s *Server) clusterStatusExtras() map[string]any {
	out := map[string]any{}
	if s.manager == nil {
		out["ttlCleanup"] = s.db.TTLStatus()
	} else {
		status := make(map[uint32]pebble.TTLStatus)
		for _, sh := range s.manager.Shards() {
			if sh.HasReplica() {
				status[sh.ID] = sh.Storage.TTLStatus()
			}
		}
		out["ttlCleanup"] = status
	}
	if s.metrics != nil {
		out["hotRanges"] = s.metrics.RangeHotspotSummaries(0)
	}
	if s.backups != nil {
		status := s.backups.Status()
		out["backupScheduler"] = &status
	}
	return out
}

func sortedPlacementNodes(cat placement.PlacementCatalog) []placement.NodeDescriptor {
	out := make([]placement.NodeDescriptor, 0, len(cat.Nodes))
	for _, node := range cat.Nodes {
		node.Capacity.Tags = append([]string(nil), node.Capacity.Tags...)
		out = append(out, node)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// barrierTimeout is the per-request wait the strong-consistency read
// path applies when forcing this node to catch up on the log before
// serving a read.
const barrierTimeout = 5 * time.Second

// ensureNodeStrongRead lets a strong read through if this node leads. Otherwise it
// has answered, with a 307 to the leader, and returns false. With several shards
// the leader of the partition's shard decides instead: see core.read.
func (s *Server) ensureNodeStrongRead(w http.ResponseWriter, r *http.Request) bool {
	if s.manager != nil {
		return true
	}
	if err := s.strongRead(); err != nil {
		writeWriteErr(w, r, err)
		return false
	}
	return true
}

// instrument wraps an http.Handler with Prometheus latency +
// outcome reporting. Op label is the trailing segment of the URL
// path (e.g. "PutItem"); table label is left empty because the
// request-body-aware, PK-bearing handlers record bounded range metrics
// separately after they resolve the table and partition key.
func (s *Server) instrument(path string, h http.Handler) http.Handler {
	op := path
	if idx := strings.LastIndex(path, "/"); idx >= 0 && idx+1 < len(path) {
		op = path[idx+1:]
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		h.ServeHTTP(rw, r)
		outcome := classify(rw.status)
		s.metrics.Observe(op, "", outcome, time.Since(start).Seconds())
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func classify(status int) string {
	switch {
	case status >= 500:
		return "err"
	case status == 401:
		return "unauth"
	case status == 403:
		return "forbidden"
	case status == 412:
		return "precondition_failed"
	case status == 404:
		return "notfound"
	case status == 307:
		return "notleader"
	case status >= 400:
		return "client_err"
	}
	return "ok"
}

// pkBytesFromItem extracts the canonical PK byte form from `item`
// under the supplied key schema. Shared by every router decision.
func pkBytesFromItem(item types.Item, ks types.KeySchema) ([]byte, error) {
	pkAttr, ok := item[ks.PK]
	if !ok {
		return nil, fmt.Errorf("%w: %q", types.ErrMissingKey, ks.PK)
	}
	return storage.AttrCanonicalBytes(pkAttr)
}

// ---------- helpers ----------

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeErr(w http.ResponseWriter, status int, err error) { httpx.WriteErr(w, status, err) }

func mapWriteErr(err error) int {
	if errors.Is(err, types.ErrMissingKey) || errors.Is(err, types.ErrInvalidKeyType) ||
		errors.Is(err, types.ErrInvalidSpatial) || errors.Is(err, cefassql.ErrPredicate) ||
		errors.Is(err, types.ErrDerivedTable) || errors.Is(err, storage.ErrNotNumber) {
		return http.StatusBadRequest
	}
	if errors.Is(err, types.ErrTableNotFound) || errors.Is(err, types.ErrSpatialNotFound) {
		return http.StatusNotFound
	}
	if cluster.Moving(err) || errors.Is(err, cluster.ErrNoLocalReplica) || errors.Is(err, cluster.ErrLeadsApart) || errors.Is(err, pebble.ErrReadUnavailable) ||
		errors.Is(err, pebble.ErrCatalogBehind) || errors.Is(err, types.ErrNotBuilt) || errors.Is(err, types.ErrRowsLeft) || status.Code(err) == codes.Unavailable {
		return http.StatusServiceUnavailable
	}
	if errors.Is(err, types.ErrTableAlreadyExists) {
		return http.StatusConflict
	}
	if errors.Is(err, storage.ErrKeyCollision) {
		return http.StatusConflict
	}
	if errors.Is(err, types.ErrStreamNotFound) || errors.Is(err, types.ErrStreamShardNotFound) {
		return http.StatusNotFound
	}
	if errors.Is(err, types.ErrStreamIteratorInvalid) {
		return http.StatusBadRequest
	}
	if errors.Is(err, types.ErrStreamIteratorExpired) || errors.Is(err, types.ErrStreamTrimmed) {
		return http.StatusPreconditionFailed
	}
	if errors.Is(err, pebble.ErrBackupNotFound) {
		return http.StatusNotFound
	}
	if errors.Is(err, pebble.ErrBackupInUse) {
		return http.StatusConflict
	}
	if errors.Is(err, pebble.ErrInvalidBackupRetention) {
		return http.StatusBadRequest
	}
	if errors.Is(err, placement.ErrInvalidPlacementPlan) {
		return http.StatusBadRequest
	}
	if errors.Is(err, cluster.ErrStaleRoute) || errors.Is(err, cluster.ErrOneLeader) {
		return http.StatusConflict
	}
	if errors.Is(err, storage.ErrConditionFailed) {
		// 412 Precondition Failed is the canonical status for an
		// optimistic-concurrency check that did not hold.
		return http.StatusPreconditionFailed
	}
	if errors.Is(err, pebble.ErrNotLeader) {
		// Handled separately in writeWriteErr — we want 307 with a
		// Location header, not a JSON body.
		return http.StatusTemporaryRedirect
	}
	if errors.Is(err, craft.ErrNotLeader) {
		return http.StatusServiceUnavailable
	}
	if errors.Is(err, pebble.ErrDraining) || errors.Is(err, pebble.ErrClosed) {
		return http.StatusServiceUnavailable
	}
	if errors.Is(err, pebble.ErrThrottled) {
		return http.StatusTooManyRequests
	}
	return http.StatusInternalServerError
}

// writeWriteErr is the shared error-emit path for write handlers. It
// turns a NotLeaderError into a real 307 redirect when the leader's
// HTTP URL is known; falls back to JSON otherwise.
func writeWriteErr(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, pebble.ErrNotLeader) {
		var nle *pebble.NotLeaderError
		leader := ""
		if errors.As(err, &nle) {
			leader = nle.LeaderURL
		}
		if leader != "" {
			// Redirect preserves method + body on 307. The client
			// resubmits the same POST to the leader's HTTP listener.
			w.Header().Set("Location", leader+r.URL.RequestURI())
			http.Error(w, "not leader; redirected", http.StatusTemporaryRedirect)
			return
		}
		// Leader unknown (election in progress). 503 lets clients
		// back off and retry — there is no useful URL to redirect to.
		writeErr(w, http.StatusServiceUnavailable, err)
		return
	}
	writeErr(w, mapWriteErr(err), err)
}
