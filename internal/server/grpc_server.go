package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/cluster"
	cquery "github.com/CefasDb/cefasdb/internal/core/query"
	"github.com/CefasDb/cefasdb/internal/metrics"
	"github.com/CefasDb/cefasdb/internal/placement"
	craft "github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/server/streamcore"
	"github.com/CefasDb/cefasdb/internal/spatial"
	cefassql "github.com/CefasDb/cefasdb/internal/sql"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/tracing"
	"github.com/CefasDb/cefasdb/pkg/plugin"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// GRPCServer implements cefaspb.CefasServer over the cefas storage,
// catalog, and (optional) cluster surface. It reuses the auth package
// for per-operation scope checks so the gRPC and HTTP entry points
// enforce the same matrix.
type GRPCServer struct {
	cefaspb.UnimplementedCefasServer
	cefaspb.UnimplementedReplicaServer

	core
	stream    ChangeStream     // nil when no CDC source attached
	plugins   *plugin.Registry // nil → uses plugin.Default
	pluginsMu sync.RWMutex
	backups   BackupSchedulerStatusProvider
	lifecycle *Lifecycle

	mvScheduler *mvScheduler
}

// NewGRPCServer wires the gRPC handler over the same storage / catalog
// instances the HTTP server uses. Cluster may be nil.
func NewGRPCServer(db *pebble.DB, cat *catalog.Catalog, cluster Cluster) *GRPCServer {
	s := &GRPCServer{core: core{db: db, cat: cat, cluster: cluster}}
	if db != nil {
		if cat != nil {
			cat.Follow()
			db.AttachTTLResolver(cat.Describe)
		}
		s.attachServiceLevelLaneResolver(db)
		_ = s.hydratePluginIndexCatalog()
	}
	if cat != nil {
		cat.OnServiceLevelChanged(func(name string) {
			s.invalidateServiceLevelLaneShares(name)
		})
	}
	if db != nil && cat != nil {
		s.mvScheduler = newMVScheduler(s, 30*time.Second)
		s.mvScheduler.Start()
	}
	return s
}

// StopMVScheduler stops the background materialized view refresh
// scheduler. Exposed so callers (server shutdown, tests) can drain
// pending refreshes cleanly. Safe to call when the scheduler was
// never started.
func (s *GRPCServer) StopMVScheduler() {
	if s.mvScheduler != nil {
		s.mvScheduler.Stop()
	}
}

// AttachManager wires the multi-shard manager onto the gRPC handler.
// Without it the handler routes every write to s.db (single-shard).
func (s *GRPCServer) AttachManager(m *cluster.Manager) {
	s.attachManager(m)
	if m != nil {
		m.OnOpen(func(sh *cluster.Shard) { s.attachServiceLevelLaneResolver(sh.Storage) })
	}
}

// AttachPluginRegistry overrides the default plugin registry. The
// server falls back to plugin.Default when no registry is attached —
// the same registry built-in plugins register against via init().
func (s *GRPCServer) AttachPluginRegistry(r *plugin.Registry) {
	s.pluginsMu.Lock()
	defer s.pluginsMu.Unlock()
	s.plugins = r
}

// AttachMetrics wires bounded range-hotspot summaries into gRPC
// cluster status and records PK-bearing gRPC operations.
func (s *GRPCServer) AttachMetrics(m *metrics.Metrics) { s.metrics = m }

func (s *GRPCServer) AttachBackupScheduler(p BackupSchedulerStatusProvider) { s.backups = p }

func (s *GRPCServer) attachServiceLevelLaneResolver(db *pebble.DB) {
	if db == nil {
		return
	}
	db.AttachServiceLevelSharesResolver(func(name string) (int, error) {
		if s.cat == nil {
			return 1, nil
		}
		sl, err := s.cat.GetServiceLevel(name)
		if err != nil {
			return 1, err
		}
		if sl.Shares <= 0 {
			return 1, nil
		}
		return sl.Shares, nil
	})
}

func (s *GRPCServer) invalidateServiceLevelLaneShares(name string) {
	for _, db := range s.allStores() {
		if db != nil {
			db.InvalidateServiceLevelShares(name)
		}
	}
}

func (s *GRPCServer) pluginRegistry() *plugin.Registry {
	s.pluginsMu.RLock()
	defer s.pluginsMu.RUnlock()
	if s.plugins != nil {
		return s.plugins
	}
	return plugin.Default
}

// ---------- schema ----------

func (s *GRPCServer) CreateTable(ctx context.Context, req *cefaspb.CreateTableRequest) (*cefaspb.CreateTableResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "CreateTable")
	defer span.End()
	td := pbToTableDescriptor(req.GetDescriptor_())
	if err := requireTableScope(ctx, auth.ScopeTableCreate, td.Name); err != nil {
		return nil, err
	}
	defer s.lockTables()()
	if err := s.cat.Create(td); err != nil {
		return nil, mapStorageErr(err)
	}
	created, err := s.cat.Describe(td.Name)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	s.addTableToShards(created)
	return &cefaspb.CreateTableResponse{Descriptor_: tableDescriptorToPB(created)}, nil
}

func (s *GRPCServer) DescribeTable(ctx context.Context, req *cefaspb.DescribeTableRequest) (*cefaspb.DescribeTableResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "DescribeTable")
	defer span.End()
	if err := requireTableScope(ctx, auth.ScopeTableDescribe, req.GetName()); err != nil {
		return nil, err
	}
	td, err := s.cat.Describe(req.GetName())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	td = s.enrichTableDescriptor(td)
	return &cefaspb.DescribeTableResponse{Descriptor_: tableDescriptorToPB(td)}, nil
}

func (s *GRPCServer) ListTables(ctx context.Context, _ *cefaspb.ListTablesRequest) (*cefaspb.ListTablesResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "ListTables")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableDescribe); err != nil {
		return nil, err
	}
	all := s.cat.List()
	out := make([]*cefaspb.TableDescriptor, 0, len(all))
	for _, td := range all {
		td = s.enrichTableDescriptor(td)
		out = append(out, tableDescriptorToPB(td))
	}
	return &cefaspb.ListTablesResponse{Tables: out}, nil
}

func (s *GRPCServer) enrichTableDescriptor(td types.TableDescriptor) types.TableDescriptor {
	if td.StorageClass != types.StorageClassMemory {
		return td
	}
	var bytes int64
	for _, db := range s.allStores() {
		_ = db.LoadMemoryTable(td.Name)
		bytes += db.MemoryTableFootprint(td.Name)
	}
	td.MemoryFootprintBytes = bytes
	return td
}

func (s *GRPCServer) DropTable(ctx context.Context, req *cefaspb.DropTableRequest) (*cefaspb.DropTableResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "DropTable")
	defer span.End()
	if err := requireTableScope(ctx, auth.ScopeTableDrop, req.GetName()); err != nil {
		return nil, err
	}
	defer s.lockTables()()
	if err := s.cat.Drop(req.GetName()); err != nil {
		return nil, mapStorageErr(err)
	}
	if err := s.removeDroppedTable(req.GetName()); err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.DropTableResponse{}, nil
}

func (s *GRPCServer) UpdateTimeToLive(ctx context.Context, req *cefaspb.UpdateTimeToLiveRequest) (*cefaspb.UpdateTimeToLiveResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "UpdateTimeToLive")
	defer span.End()
	if err := requireTableScope(ctx, auth.ScopeTableCreate, req.GetTableName()); err != nil {
		return nil, err
	}
	spec := req.GetTimeToLiveSpecification()
	if spec == nil {
		return nil, status.Error(codes.InvalidArgument, "TimeToLiveSpecification required")
	}
	defer s.lockTables()()
	if spec.GetEnabled() && spec.GetAttributeName() == "" {
		return nil, status.Error(codes.InvalidArgument, "attribute_name required when enabling TTL")
	}
	td, err := s.cat.ChangeTable(req.GetTableName(), func(td *types.TableDescriptor) error {
		td.TTLAttribute = ""
		if spec.GetEnabled() {
			td.TTLAttribute = spec.GetAttributeName()
		}
		return nil
	})
	if err != nil {
		return nil, mapStorageErr(err)
	}
	s.updateTableOnShards(td)
	return &cefaspb.UpdateTimeToLiveResponse{
		TimeToLiveSpecification: &cefaspb.TimeToLiveSpecification{
			Enabled:       td.TTLAttribute != "",
			AttributeName: td.TTLAttribute,
		},
	}, nil
}

func (s *GRPCServer) DescribeTimeToLive(ctx context.Context, req *cefaspb.DescribeTimeToLiveRequest) (*cefaspb.DescribeTimeToLiveResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "DescribeTimeToLive")
	defer span.End()
	if err := requireTableScope(ctx, auth.ScopeTableDescribe, req.GetTableName()); err != nil {
		return nil, err
	}
	td, err := s.cat.Describe(req.GetTableName())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	resp := &cefaspb.DescribeTimeToLiveResponse{Status: "DISABLED"}
	if td.TTLAttribute != "" {
		resp.Status = "ENABLED"
		resp.AttributeName = td.TTLAttribute
	}
	return resp, nil
}

// ---------- item ----------

func (s *GRPCServer) PutItem(ctx context.Context, req *cefaspb.PutItemRequest) (*cefaspb.PutItemResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "PutItem")
	defer span.End()
	started := time.Now()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeItemWrite, req.GetTable()),
		auth.WildcardScope(auth.ScopeItemWrite)); err != nil {
		return nil, err
	}
	td, err := s.cat.Describe(req.GetTable())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	item, err := pbToItem(req.GetItem())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	binds, err := pbToItem(req.GetBinds())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("binds: %v", err))
	}
	pkBytes, err := pkBytesFromItem(item, td.KeySchema)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	hasAggMV, err := s.tableHasAggregatingEagerMV(td)
	if err != nil {
		return nil, mapWriteMutationErr(err)
	}
	var pluginPlan pluginIndexWritePlan
	var mvMut mvBaseMutation
	err = s.on(ctx, pkBytes, func(db *pebble.DB) (err error) {
		if pluginPlan, err = s.planPluginIndexPut(db, td, item); err != nil {
			return err
		}
		if hasAggMV {
			if mvMut, err = captureMVEagerMutation(db, td, item, nil); err != nil {
				return err
			}
		}
		return db.PutItemWithCtx(ctx, td, item, pebble.PutOptions{Condition: req.GetCondition(), Binds: binds})
	})
	if err != nil {
		return nil, mapWriteMutationErr(err)
	}
	if err := s.applyPluginIndexPlan(pluginPlan); err != nil {
		return nil, mapWriteMutationErr(err)
	}
	if hasAggMV {
		if err := s.applyMVEagerMutation(ctx, td, mvMut); err != nil {
			return nil, mapWriteMutationErr(err)
		}
	} else {
		if err := s.applyMVEagerPut(ctx, td, item); err != nil {
			return nil, mapWriteMutationErr(err)
		}
	}
	if err := s.applyGlobalIndexPut(ctx, td, item); err != nil {
		return nil, mapWriteMutationErr(err)
	}
	s.observeRangeMetric(rangeMetricWrite, pkBytes, estimatedItemBytes(item), started)
	return &cefaspb.PutItemResponse{}, nil
}

func (s *GRPCServer) GetItem(ctx context.Context, req *cefaspb.GetItemRequest) (*cefaspb.GetItemResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "GetItem")
	defer span.End()
	started := time.Now()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeItemRead, req.GetTable()),
		auth.WildcardScope(auth.ScopeItemRead)); err != nil {
		return nil, err
	}
	strong := req.GetConsistency() == cefaspb.Consistency_CONSISTENCY_STRONG
	if strong {
		if err := s.nodeStrongReadGate(); err != nil {
			return nil, err
		}
	}
	ks, err := s.cat.KeySchema(req.GetTable())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	pkBytes, skBytes, err := pbKeyBytes(req.GetKey(), ks)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	var rawItem []byte
	err = s.read(ctx, pkBytes, strong, func(db *pebble.DB) (err error) {
		rawItem, err = db.GetEncodedItemForKeyCtx(ctx, req.GetTable(), ks, pbKeyType(req.GetKey(), ks), pkBytes, skBytes)
		return err
	})
	if err != nil {
		if errors.Is(err, types.ErrItemNotFound) {
			s.observeRangeMetric(rangeMetricRead, pkBytes, uint64(len(pkBytes)), started)
			return &cefaspb.GetItemResponse{Found: false}, nil
		}
		return nil, mapStorageErr(err)
	}
	pbItem, err := encodedItemToPB(rawItem)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	s.observeRangeMetric(rangeMetricRead, pkBytes, uint64(len(rawItem)), started)
	return &cefaspb.GetItemResponse{Found: true, Item: pbItem}, nil
}

func (s *GRPCServer) UpdateItem(ctx context.Context, req *cefaspb.UpdateItemRequest) (*cefaspb.UpdateItemResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "UpdateItem")
	defer span.End()
	started := time.Now()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeItemWrite, req.GetTable()),
		auth.WildcardScope(auth.ScopeItemWrite)); err != nil {
		return nil, err
	}
	td, err := s.cat.Describe(req.GetTable())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	key, err := pbToItem(req.GetKey())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	values, err := pbToItem(req.GetExpressionAttributeValues())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("expression_attribute_values: %v", err))
	}
	sql, wantImage, err := translateUpdateItem(
		req.GetTable(),
		key,
		td.KeySchema,
		req.GetUpdateExpression(),
		req.GetConditionExpression(),
		req.GetExpressionAttributeNames(),
		values,
		returnValuesName(req.GetReturnValues()),
	)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	stmt, err := cefassql.Parse(sql)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("translate: %v", err))
	}
	pkBytes, err := pkBytesFromItem(key, td.KeySchema)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	plan, err := cefassql.PlanStmt(stmt, s.cat)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("plan: %v", err))
	}
	res, err := s.executeSQL(ctx, &cefassql.Executor{MutationHook: s.mutationHook(ctx, plan)}, plan)
	if err != nil {
		return nil, mapWriteMutationErr(err)
	}
	resp := &cefaspb.UpdateItemResponse{}
	if wantImage != "" && len(res.Rows) > 0 {
		resp.Attributes = itemToPB(res.Rows[0])
	}
	approxBytes := uint64(len(pkBytes))
	if len(res.Rows) > 0 {
		approxBytes = estimatedItemBytes(res.Rows[0])
	}
	s.observeRangeMetric(rangeMetricWrite, pkBytes, approxBytes, started)
	return resp, nil
}

func returnValuesName(v cefaspb.ReturnValues) string {
	switch v {
	case cefaspb.ReturnValues_RETURN_VALUES_ALL_NEW:
		return "ALL_NEW"
	case cefaspb.ReturnValues_RETURN_VALUES_ALL_OLD:
		return "ALL_OLD"
	case cefaspb.ReturnValues_RETURN_VALUES_UPDATED_NEW:
		return "UPDATED_NEW"
	case cefaspb.ReturnValues_RETURN_VALUES_UPDATED_OLD:
		return "UPDATED_OLD"
	}
	return "NONE"
}

func (s *GRPCServer) DeleteItem(ctx context.Context, req *cefaspb.DeleteItemRequest) (*cefaspb.DeleteItemResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "DeleteItem")
	defer span.End()
	started := time.Now()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeItemDelete, req.GetTable()),
		auth.WildcardScope(auth.ScopeItemDelete)); err != nil {
		return nil, err
	}
	td, err := s.cat.Describe(req.GetTable())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	key, err := pbToItem(req.GetKey())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	binds, err := pbToItem(req.GetBinds())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("binds: %v", err))
	}
	pkBytes, err := pkBytesFromItem(key, td.KeySchema)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	hasAggMV, err := s.tableHasAggregatingEagerMV(td)
	if err != nil {
		return nil, mapWriteMutationErr(err)
	}
	var pluginPlan pluginIndexWritePlan
	var mvMut mvBaseMutation
	err = s.on(ctx, pkBytes, func(db *pebble.DB) (err error) {
		if pluginPlan, err = s.planPluginIndexDelete(db, td, key); err != nil {
			return err
		}
		if hasAggMV {
			if mvMut, err = captureMVEagerMutation(db, td, nil, key); err != nil {
				return err
			}
		}
		return db.DeleteItemWithCtx(ctx, td, key, pebble.DeleteOptions{Condition: req.GetCondition(), Binds: binds})
	})
	if err != nil {
		return nil, mapWriteMutationErr(err)
	}
	if err := s.applyPluginIndexPlan(pluginPlan); err != nil {
		return nil, mapWriteMutationErr(err)
	}
	if hasAggMV {
		if err := s.applyMVEagerMutation(ctx, td, mvMut); err != nil {
			return nil, mapWriteMutationErr(err)
		}
	} else {
		if err := s.applyMVEagerDelete(ctx, td, key); err != nil {
			return nil, mapWriteMutationErr(err)
		}
	}
	if err := s.applyGlobalIndexDelete(ctx, td, key); err != nil {
		return nil, mapWriteMutationErr(err)
	}
	s.observeRangeMetric(rangeMetricWrite, pkBytes, uint64(len(pkBytes)), started)
	return &cefaspb.DeleteItemResponse{}, nil
}

func (s *GRPCServer) BatchWriteItem(ctx context.Context, req *cefaspb.BatchWriteItemRequest) (*cefaspb.BatchWriteItemResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "BatchWriteItem")
	defer span.End()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeItemWrite, req.GetTable()),
		auth.WildcardScope(auth.ScopeItemWrite)); err != nil {
		return nil, err
	}
	td, err := s.cat.Describe(req.GetTable())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	ops := make([]pebble.BatchOp, 0, len(req.GetOps()))
	for i, raw := range req.GetOps() {
		switch raw.GetKind() {
		case cefaspb.BatchWriteOp_KIND_PUT:
			item, err := pbToItem(raw.GetItem())
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "op %d: %v", i, err)
			}
			ops = append(ops, pebble.BatchOp{Op: pebble.BatchOpPut, Item: item})
		case cefaspb.BatchWriteOp_KIND_DELETE:
			key, err := pbToItem(raw.GetKey())
			if err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "op %d: %v", i, err)
			}
			ops = append(ops, pebble.BatchOp{Op: pebble.BatchOpDelete, Key: key})
		default:
			return nil, status.Errorf(codes.InvalidArgument, "op %d: unknown kind", i)
		}
	}
	if err := s.batchWriteFanOut(ctx, td, ops); err != nil {
		return nil, mapWriteMutationErr(err)
	}
	return &cefaspb.BatchWriteItemResponse{}, nil
}

// batchWriteFanOut applies ops, each shard's in one atomic batch, and then
// updates what derives from the table.
func (s *GRPCServer) batchWriteFanOut(ctx context.Context, td types.TableDescriptor, ops []pebble.BatchOp) error {
	hasAggMV, err := s.tableHasAggregatingEagerMV(td)
	if err != nil {
		return err
	}
	var mu sync.Mutex
	var pluginPlans []pluginIndexWritePlan
	var mvMuts []mvBaseMutation
	err = s.batchWrite(ctx, td, ops, func(db *pebble.DB, group []pebble.BatchOp) error {
		pluginPlan, err := s.planPluginIndexBatch(db, td, group)
		if err != nil {
			return err
		}
		var muts []mvBaseMutation
		if hasAggMV {
			if muts, err = captureMVEagerBatchMutations(db, td, group); err != nil {
				return err
			}
		}
		if err := db.BatchWriteItemCtx(ctx, td, group); err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		pluginPlans, mvMuts = append(pluginPlans, pluginPlan), append(mvMuts, muts...)
		return nil
	})
	if err != nil {
		return err
	}
	for _, pluginPlan := range pluginPlans {
		if err := s.applyPluginIndexPlan(pluginPlan); err != nil {
			return err
		}
	}
	if err := s.applyMVEagerBatch(ctx, td, ops, mvMuts); err != nil {
		return err
	}
	return s.applyGlobalIndexBatch(ctx, td, ops)
}

func (s *GRPCServer) BatchGetItem(ctx context.Context, req *cefaspb.BatchGetItemRequest) (*cefaspb.BatchGetItemResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "BatchGetItem")
	defer span.End()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeItemRead, req.GetTable()),
		auth.WildcardScope(auth.ScopeItemRead)); err != nil {
		return nil, err
	}
	td, err := s.cat.Describe(req.GetTable())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	keys := make([]types.Item, 0, len(req.GetKeys()))
	for i, k := range req.GetKeys() {
		ka, err := pbToItem(k.GetAttributes())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "key %d: %v", i, err)
		}
		keys = append(keys, ka)
	}
	items, err := s.batchGet(ctx, req.GetTable(), td.KeySchema, keys)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	out := make([]*cefaspb.Item, len(items))
	for i, it := range items {
		if it == nil {
			out[i] = &cefaspb.Item{} // empty attributes — caller distinguishes by missing values
			continue
		}
		out[i] = &cefaspb.Item{Attributes: itemToPB(it)}
	}
	return &cefaspb.BatchGetItemResponse{Items: out}, nil
}

// ---------- streaming ----------

func (s *GRPCServer) Query(req *cefaspb.QueryRequest, stream cefaspb.Cefas_QueryServer) error {
	ctx, span := tracing.Tracer().Start(stream.Context(), "Query")
	defer span.End()
	started := time.Now()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeQuery, req.GetTable()),
		auth.WildcardScope(auth.ScopeQuery)); err != nil {
		return err
	}
	strong := req.GetConsistency() == cefaspb.Consistency_CONSISTENCY_STRONG
	if strong {
		if err := s.nodeStrongReadGate(); err != nil {
			return err
		}
	}
	td, err := s.cat.Describe(req.GetTable())
	if err != nil {
		return mapStorageErr(err)
	}
	pkVal, err := pbToAttr(req.GetPkValue())
	if err != nil {
		return status.Error(codes.InvalidArgument, fmt.Sprintf("pk_value: %v", err))
	}
	var lo, hi types.AttributeValue
	if v := req.GetSkLow(); v != nil {
		lo, err = pbToAttr(v)
		if err != nil {
			return status.Error(codes.InvalidArgument, fmt.Sprintf("sk_low: %v", err))
		}
	}
	if v := req.GetSkHigh(); v != nil {
		hi, err = pbToAttr(v)
		if err != nil {
			return status.Error(codes.InvalidArgument, fmt.Sprintf("sk_high: %v", err))
		}
	}

	pkBytes, err := storage.AttrCanonicalBytes(pkVal)
	if err != nil {
		return status.Error(codes.InvalidArgument, fmt.Sprintf("pk_value: %v", err))
	}
	var items []types.Item
	limit := int(req.GetLimit())
	if name := req.GetIndexName(); name != "" {
		items, err = s.queryByIndex(ctx, td, name, pkVal, pebble.QueryOptions{SKLow: lo, SKHigh: hi, Limit: limit}, strong)
	} else {
		err = s.read(ctx, pkBytes, strong, func(db *pebble.DB) (err error) {
			if req.GetSkLow() == nil && req.GetSkHigh() == nil {
				items, err = db.QueryByPKCtx(ctx, req.GetTable(), td.KeySchema, pkVal, limit)
			} else {
				items, err = db.QueryByPKRangeCtx(ctx, req.GetTable(), td.KeySchema, pkVal, lo, hi, limit)
			}
			return err
		})
	}
	if err != nil {
		return mapStorageErr(err)
	}
	s.observeRangeMetric(rangeMetricRead, pkBytes, estimatedItemsBytes(items), started)
	for _, it := range items {
		if err := stream.Send(&cefaspb.Item{Attributes: itemToPB(it)}); err != nil {
			return err
		}
	}
	return nil
}

func (s *GRPCServer) Scan(req *cefaspb.ScanRequest, stream cefaspb.Cefas_ScanServer) error {
	ctx, span := tracing.Tracer().Start(stream.Context(), "Scan")
	defer span.End()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeScan, req.GetTable()),
		auth.WildcardScope(auth.ScopeScan)); err != nil {
		return err
	}
	if req.GetConsistency() == cefaspb.Consistency_CONSISTENCY_STRONG {
		if err := s.strongReadGate(); err != nil {
			return err
		}
	}
	if _, err := s.cat.Describe(req.GetTable()); err != nil {
		return mapStorageErr(err)
	}
	// CDC alias (#523): redirect to the changelog scan handler.
	if base, isCDC := cdcAliasBase(req.GetTable()); isCDC {
		return s.scanCDCStream(req, base, stream)
	}
	s.maybeSetMVStalenessHeader(grpcStreamHeaderCtx{stream: stream}, req.GetTable())
	cond, err := storage.ParseCondition(req.GetFilterExpression())
	if err != nil {
		return status.Error(codes.InvalidArgument, fmt.Sprintf("filter_expression: %v", err))
	}
	rawBinds, err := pbToItem(req.GetBinds())
	if err != nil {
		return status.Error(codes.InvalidArgument, fmt.Sprintf("binds: %v", err))
	}
	// Wire keeps the `:name` prefix; the condition evaluator expects
	// the bare name. Strip here so callers pass the AWS-shaped map.
	binds := make(map[string]types.AttributeValue, len(rawBinds))
	for k, v := range rawBinds {
		binds[strings.TrimPrefix(k, ":")] = v
	}
	limit := int(req.GetLimit())

	sent := 0
	err = s.scanTable(ctx, req.GetTable(), func(it types.Item) (bool, error) {
		if !cond.IsZero() {
			ok, err := cond.Evaluate(it, binds)
			if err != nil {
				return false, status.Error(codes.InvalidArgument, fmt.Sprintf("evaluate filter: %v", err))
			}
			if !ok {
				return true, nil
			}
		}
		if err := stream.Send(&cefaspb.Item{Attributes: itemToPB(it)}); err != nil {
			return false, err
		}
		sent++
		return limit <= 0 || sent < limit, nil
	})
	return mapWriteMutationErr(err)
}

func (s *GRPCServer) SpatialQuery(req *cefaspb.SpatialQueryRequest, stream cefaspb.Cefas_SpatialQueryServer) error {
	ctx, span := tracing.Tracer().Start(stream.Context(), "SpatialQuery")
	defer span.End()
	if err := requireAnyScope(ctx,
		auth.TableScope(auth.ScopeSpatial, req.GetTable()),
		auth.WildcardScope(auth.ScopeSpatial)); err != nil {
		return err
	}
	td, err := s.cat.Describe(req.GetTable())
	if err != nil {
		return mapStorageErr(err)
	}
	q := pebble.SpatialQuery{Limit: int(req.GetLimit())}
	switch shape := req.GetShape().(type) {
	case *cefaspb.SpatialQueryRequest_Bbox:
		b := shape.Bbox
		q.BBox = &spatial.BBox{MinLat: b.GetMinLat(), MinLon: b.GetMinLon(), MaxLat: b.GetMaxLat(), MaxLon: b.GetMaxLon()}
	case *cefaspb.SpatialQueryRequest_Radius:
		r := shape.Radius
		q.Radius = &pebble.RadiusQuery{Lat: r.GetLat(), Lon: r.GetLon(), Meters: r.GetMeters()}
	case *cefaspb.SpatialQueryRequest_Z:
		q.Z = &spatial.ZBBox{Lo: append([]uint32(nil), shape.Z.GetLo()...), Hi: append([]uint32(nil), shape.Z.GetHi()...)}
	default:
		return status.Error(codes.InvalidArgument, "one of bbox/radius/z required")
	}
	items, err := s.spatialQuery(ctx, td, req.GetIndexName(), q)
	if err != nil {
		return mapStorageErr(err)
	}
	for _, it := range items {
		if err := stream.Send(&cefaspb.Item{Attributes: itemToPB(it)}); err != nil {
			return err
		}
	}
	return nil
}

// ---------- sql ----------

func (s *GRPCServer) Sql(ctx context.Context, req *cefaspb.SqlRequest) (*cefaspb.SqlResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "Sql")
	defer span.End()
	stmt, err := cefassql.Parse(req.GetQuery())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := sqlScopeCheck(ctx, stmt); err != nil {
		return nil, err
	}
	plan, err := cefassql.PlanStmt(stmt, s.cat)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	res, err := s.executeSQL(ctx, &cefassql.Executor{
		DistanceResolver:     s.sqlDistanceResolver,
		ANNCandidateResolver: s.sqlANNCandidateResolver,
		MutationHook:         s.mutationHook(ctx, plan),
	}, plan)
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, mapStorageErr(err)
	}
	out := &cefaspb.SqlResponse{AffectedRows: int64(res.AffectedRows)}
	for _, row := range res.Rows {
		out.Rows = append(out.Rows, &cefaspb.Item{Attributes: itemToPB(row)})
	}
	return out, nil
}

func (s *GRPCServer) sqlDistanceResolver(table, field string, target types.AttributeValue) (cquery.DistanceOp, error) {
	return s.resolveTopKDistance(table, field, "", target)
}

func (s *GRPCServer) sqlANNCandidateResolver(table, field string, target types.AttributeValue, limit int) ([]cquery.TopKResult, bool, error) {
	ann, ok, err := s.indexedANNTopK(table, field, target, limit, "")
	return ann.rows, ok, err
}

// mutationHook returns what updates the data that derives from the table of a
// statement, after it wrote an item; nil if there is none.
func (s *GRPCServer) mutationHook(ctx context.Context, plan cefassql.Plan) cefassql.MutationHook {
	return combineMutationHooks(s.pluginIndexMutationHookForPlan(plan), s.mvMutationHookForPlan(ctx, plan))
}

func combineMutationHooks(hooks ...cefassql.MutationHook) cefassql.MutationHook {
	active := make([]cefassql.MutationHook, 0, len(hooks))
	for _, hook := range hooks {
		if hook != nil {
			active = append(active, hook)
		}
	}
	if len(active) == 0 {
		return nil
	}
	return func(mut cefassql.ItemMutation) error {
		for _, hook := range active {
			if err := hook(mut); err != nil {
				return err
			}
		}
		return nil
	}
}

func (s *GRPCServer) mvMutationHookForPlan(ctx context.Context, plan cefassql.Plan) cefassql.MutationHook {
	var td types.TableDescriptor
	switch p := plan.(type) {
	case *cefassql.PlanPutItem:
		td = p.Descriptor
	case *cefassql.PlanUpdate:
		td = p.Descriptor
	case *cefassql.PlanDelete:
		td = p.Descriptor
	default:
		return nil
	}
	if len(td.MaterializedViews) == 0 {
		return nil
	}
	return func(mut cefassql.ItemMutation) error {
		return s.applyMVEagerMutation(ctx, td, mvBaseMutation{
			OldItem:   mut.OldItem,
			NewItem:   mut.NewItem,
			DeleteKey: mut.DeleteKey,
		})
	}
}

func sqlScopeCheck(ctx context.Context, stmt cefassql.Stmt) error {
	switch s := stmt.(type) {
	case *cefassql.SelectStmt:
		return requireAnyScope(ctx,
			auth.TableScope(auth.ScopeQuery, s.Table),
			auth.WildcardScope(auth.ScopeQuery),
			auth.TableScope(auth.ScopeItemRead, s.Table),
			auth.WildcardScope(auth.ScopeItemRead))
	case *cefassql.InsertStmt:
		return requireAnyScope(ctx,
			auth.TableScope(auth.ScopeItemWrite, s.Table),
			auth.WildcardScope(auth.ScopeItemWrite))
	case *cefassql.UpdateStmt:
		return requireAnyScope(ctx,
			auth.TableScope(auth.ScopeItemWrite, s.Table),
			auth.WildcardScope(auth.ScopeItemWrite))
	case *cefassql.DeleteStmt:
		return requireAnyScope(ctx,
			auth.TableScope(auth.ScopeItemDelete, s.Table),
			auth.WildcardScope(auth.ScopeItemDelete))
	case *cefassql.CreateTableStmt:
		return requireTableScope(ctx, auth.ScopeTableCreate, s.Table)
	case *cefassql.DropTableStmt:
		return requireTableScope(ctx, auth.ScopeTableDrop, s.Table)
	}
	return nil
}

// ---------- CDC + snapshot admin ----------

// AttachChangeStream wires the CDC + snapshot listing source onto
// the gRPC handler.
func (s *GRPCServer) AttachChangeStream(c ChangeStream) { s.stream = c }

func (s *GRPCServer) StreamChanges(req *cefaspb.StreamChangesRequest, stream cefaspb.Cefas_StreamChangesServer) error {
	ctx, span := tracing.Tracer().Start(stream.Context(), "StreamChanges")
	defer span.End()
	if s.stream == nil {
		return status.Error(codes.FailedPrecondition, "change stream not configured")
	}
	events, cancel := s.stream.SubscribeChanges(ctx)
	defer cancel()
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			if req.GetFromIndex() != 0 && ev.RaftIndex < req.GetFromIndex() {
				continue
			}
			op := cefaspb.ChangeEvent_OP_PUT
			if ev.Op == "DELETE" {
				op = cefaspb.ChangeEvent_OP_DELETE
			}
			if err := stream.Send(&cefaspb.ChangeEvent{
				RaftIndex: ev.RaftIndex,
				Op:        op,
				Key:       ev.Key,
				Value:     ev.Value,
			}); err != nil {
				return err
			}
		}
	}
}

func (s *GRPCServer) CreateBackup(ctx context.Context, req *cefaspb.CreateBackupRequest) (*cefaspb.CreateBackupResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "CreateBackup")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	tables := req.GetTables()
	if len(tables) == 0 {
		for _, td := range s.cat.List() {
			tables = append(tables, td.Name)
		}
	}
	meta, err := s.createBackupAcrossShards(req.GetName(), tables)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.CreateBackupResponse{Backup: backupMetaToPB(meta)}, nil
}

func (s *GRPCServer) createBackupAcrossShards(name string, tables []string) (pebble.BackupMetadata, error) {
	if s.manager == nil {
		return s.db.CreateBackupForShard(name, tables, "0", 0)
	}
	var primary pebble.BackupMetadata
	primarySet := false
	coverage := make([]pebble.BackupShardCoverage, 0, len(s.manager.Shards()))
	for _, sh := range s.manager.Shards() {
		if !sh.HasReplica() {
			continue
		}
		meta, err := sh.Storage.CreateBackupForShard(name, tables, fmt.Sprint(sh.ID), sh.Epoch)
		if err != nil {
			return pebble.BackupMetadata{}, err
		}
		if !primarySet {
			primary = meta
			primarySet = true
		}
		if len(meta.ShardCoverage) > 0 {
			coverage = append(coverage, meta.ShardCoverage[0])
		} else {
			coverage = append(coverage, pebble.BackupShardCoverage{
				ShardID:        fmt.Sprint(sh.ID),
				PlacementEpoch: sh.Epoch,
				TableStats:     meta.TableStats,
			})
		}
	}
	if !primarySet {
		return pebble.BackupMetadata{}, fmt.Errorf("cluster: no local shards available for backup")
	}
	primary.ShardCoverage = coverage
	if err := s.db.StoreBackupMetadata(primary); err != nil {
		return pebble.BackupMetadata{}, err
	}
	return primary, nil
}

func (s *GRPCServer) ListBackups(ctx context.Context, _ *cefaspb.ListBackupsRequest) (*cefaspb.ListBackupsResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "ListBackups")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableDescribe); err != nil {
		return nil, err
	}
	metas, err := s.db.ListBackups()
	if err != nil {
		return nil, mapStorageErr(err)
	}
	out := make([]*cefaspb.BackupDescriptor, 0, len(metas))
	for _, m := range metas {
		out = append(out, backupMetaToPB(m))
	}
	return &cefaspb.ListBackupsResponse{Backups: out}, nil
}

func (s *GRPCServer) DeleteBackup(ctx context.Context, req *cefaspb.DeleteBackupRequest) (*cefaspb.DeleteBackupResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "DeleteBackup")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	result, err := s.db.DeleteBackup(req.GetName())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.DeleteBackupResponse{Result: backupDeletionToPB(result)}, nil
}

func (s *GRPCServer) ApplyBackupRetention(ctx context.Context, req *cefaspb.ApplyBackupRetentionRequest) (*cefaspb.ApplyBackupRetentionResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "ApplyBackupRetention")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	result, err := s.db.ApplyBackupRetention(pebble.BackupRetentionOptions{
		KeepLatest:    int(req.GetKeepLatest()),
		KeepLatestSet: req.GetKeepLatestSet(),
		MaxAge:        time.Duration(req.GetMaxAgeSeconds()) * time.Second,
		MaxAgeSet:     req.GetMaxAgeSet(),
		DryRun:        req.GetDryRun(),
	})
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return backupRetentionToPB(result), nil
}

func (s *GRPCServer) RestoreTableFromBackup(ctx context.Context, req *cefaspb.RestoreTableFromBackupRequest) (*cefaspb.RestoreTableFromBackupResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "RestoreTableFromBackup")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	defer s.lockTables()()
	register := func(td types.TableDescriptor) error {
		if err := s.cat.Create(td); err != nil {
			return err
		}
		s.addTableToShards(td)
		return nil
	}
	var res pebble.RestoreResult
	var err error
	if req.GetDryRun() {
		res, err = s.db.RestoreTableFromBackupWithOptionsCtx(
			ctx,
			req.GetBackupName(),
			req.GetSourceTableName(),
			req.GetTargetTableName(),
			pebble.RestoreOptions{
				DryRun:            true,
				TargetChangeIndex: req.GetTargetChangeIndex(),
				TargetUnixNano:    req.GetTargetUnixNano(),
			},
			register,
		)
	} else {
		res, err = s.db.RestoreTableFromBackupWithOptionsCtx(
			ctx,
			req.GetBackupName(),
			req.GetSourceTableName(),
			req.GetTargetTableName(),
			pebble.RestoreOptions{
				TargetChangeIndex: req.GetTargetChangeIndex(),
				TargetUnixNano:    req.GetTargetUnixNano(),
			},
			register,
		)
	}
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.RestoreTableFromBackupResponse{
		TargetTableName:  res.TargetTable.Name,
		RowsCopied:       int64(res.RowsCopied),
		DryRun:           res.DryRun,
		SourceTableStats: backupTableStatsToPB(res.SourceStats),
		ManifestVersion:  int32(res.ManifestVersion),
		ManifestStatus:   res.ManifestStatus,
	}, nil
}

func backupMetaToPB(m pebble.BackupMetadata) *cefaspb.BackupDescriptor {
	stats := make([]*cefaspb.BackupTableStats, 0, len(m.TableStats))
	for _, stat := range m.TableStats {
		stats = append(stats, backupTableStatsToPB(stat))
	}
	coverage := make([]*cefaspb.BackupShardCoverage, 0, len(m.ShardCoverage))
	for _, shard := range m.ShardCoverage {
		shardStats := make([]*cefaspb.BackupTableStats, 0, len(shard.TableStats))
		for _, stat := range shard.TableStats {
			shardStats = append(shardStats, backupTableStatsToPB(stat))
		}
		coverage = append(coverage, &cefaspb.BackupShardCoverage{
			ShardId:        shard.ShardID,
			PlacementEpoch: shard.PlacementEpoch,
			TableStats:     shardStats,
		})
	}
	return &cefaspb.BackupDescriptor{
		Name:            m.Name,
		CreatedAtUnix:   m.CreatedAt,
		Tables:          m.Tables,
		CheckpointPath:  m.CheckpointAt,
		ManifestVersion: int32(m.ManifestVersion),
		ManifestStatus:  m.ManifestStatus,
		RequestedTables: m.RequestedTables,
		TableStats:      stats,
		ShardCoverage:   coverage,
		ChangeIndex:     m.ChangeIndex,
		ChangeUnixNano:  m.ChangeUnixNano,
	}
}

func backupTableStatsToPB(stat pebble.BackupTableStats) *cefaspb.BackupTableStats {
	if stat.Table == "" && stat.Rows == 0 && stat.Checksum == "" {
		return nil
	}
	return &cefaspb.BackupTableStats{
		Table:    stat.Table,
		Rows:     stat.Rows,
		Checksum: stat.Checksum,
	}
}

func backupDeletionToPB(result pebble.BackupDeletionResult) *cefaspb.BackupDeletionResult {
	return &cefaspb.BackupDeletionResult{
		BackupName:        result.BackupName,
		CheckpointPath:    result.CheckpointPath,
		MetadataDeleted:   result.MetadataDeleted,
		CheckpointDeleted: result.CheckpointDeleted,
		CheckpointMissing: result.CheckpointMissing,
		PartialCleanup:    result.PartialCleanup,
		CleanupError:      result.CleanupError,
	}
}

func backupRetentionToPB(result pebble.BackupRetentionResult) *cefaspb.ApplyBackupRetentionResponse {
	wouldDelete := make([]*cefaspb.BackupRetentionCandidate, 0, len(result.WouldDelete))
	for _, candidate := range result.WouldDelete {
		wouldDelete = append(wouldDelete, backupRetentionCandidateToPB(candidate))
	}
	deleted := make([]*cefaspb.BackupDeletionResult, 0, len(result.Deleted))
	for _, item := range result.Deleted {
		deleted = append(deleted, backupDeletionToPB(item))
	}
	return &cefaspb.ApplyBackupRetentionResponse{
		DryRun:        result.DryRun,
		KeepLatest:    int32(result.KeepLatest),
		KeepLatestSet: result.KeepLatestSet,
		MaxAgeSeconds: result.MaxAgeSeconds,
		MaxAgeSet:     result.MaxAgeSet,
		CutoffUnix:    result.CutoffUnix,
		WouldDelete:   wouldDelete,
		Deleted:       deleted,
	}
}

func backupRetentionCandidateToPB(candidate pebble.BackupRetentionCandidate) *cefaspb.BackupRetentionCandidate {
	return &cefaspb.BackupRetentionCandidate{
		Backup: backupMetaToPB(candidate.Backup),
		Reason: candidate.Reason,
	}
}

func (s *GRPCServer) ListSnapshots(ctx context.Context, _ *cefaspb.ListSnapshotsRequest) (*cefaspb.ListSnapshotsResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "ListSnapshots")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	if s.stream == nil {
		return &cefaspb.ListSnapshotsResponse{}, nil
	}
	metas, err := s.stream.ListSnapshots()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	out := make([]*cefaspb.SnapshotMetadata, 0, len(metas))
	for _, m := range metas {
		out = append(out, &cefaspb.SnapshotMetadata{
			Id:          m.ID,
			RaftIndex:   m.Index,
			RaftTerm:    m.Term,
			UnixSeconds: m.UnixSeconds,
			SizeBytes:   m.SizeBytes,
		})
	}
	return &cefaspb.ListSnapshotsResponse{Snapshots: out}, nil
}

func (s *GRPCServer) Compact(ctx context.Context, req *cefaspb.CompactRequest) (*cefaspb.CompactResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "Compact")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	results, err := s.compact(req.GetTable(), req.GetLower(), req.GetUpper(), req.GetParallelize())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	out := make([]*cefaspb.CompactResult, 0, len(results))
	for _, r := range results {
		out = append(out, &cefaspb.CompactResult{
			Table:            r.Table,
			Lower:            append([]byte(nil), r.Lower...),
			Upper:            append([]byte(nil), r.Upper...),
			StartedAtUnixNs:  r.StartedAt.UnixNano(),
			FinishedAtUnixNs: r.FinishedAt.UnixNano(),
			ElapsedSeconds:   r.Elapsed.Seconds(),
			Parallelized:     r.Parallelized,
			BeforeL0Files:    r.BeforeL0Files,
			AfterL0Files:     r.AfterL0Files,
			BeforeDebtBytes:  r.BeforeDebtBytes,
			AfterDebtBytes:   r.AfterDebtBytes,
		})
	}
	return &cefaspb.CompactResponse{Results: out}, nil
}

// ---------- cluster ----------

func (s *GRPCServer) ClusterStatus(ctx context.Context, _ *cefaspb.ClusterStatusRequest) (*cefaspb.ClusterStatusResponse, error) {
	_, span := tracing.Tracer().Start(ctx, "ClusterStatus")
	defer span.End()
	resp := &cefaspb.ClusterStatusResponse{Mode: "single-node"}
	if s.cluster != nil {
		resp.Mode = "raft"
		resp.SelfId = s.cluster.SelfID()
		resp.BindAddr = s.cluster.BindAddr()
		if s.manager == nil {
			resp.IsLeader = s.cluster.IsLeader()
			resp.LeaderHttp = s.cluster.LeaderHTTPAddr()
		}
	}
	if s.manager != nil {
		placement := s.manager.Placement()
		resp.RoutingEpoch = placement.Epoch
		resp.PlacementVersion = placement.Version
		resp.ShardCount = int32(len(placement.Shards))
		resp.PlacementStrategy = placement.Strategy
		resp.Shards = pbShardPlacements(placement.Shards)
		resp.Nodes = pbNodeDescriptors(sortedPlacementNodes(placement))
	}
	if s.metrics != nil && s.manager == nil {
		resp.HotRanges = pbRangeHotspotSummaries(s.metrics.RangeHotspotSummaries(0))
	}
	if s.backups != nil && s.manager == nil {
		status := s.backups.Status()
		resp.BackupScheduler = scheduledBackupStatusToPB(status)
	}
	return resp, nil
}

func scheduledBackupStatusToPB(status pebble.ScheduledBackupStatus) *cefaspb.ScheduledBackupStatus {
	var retention *cefaspb.ApplyBackupRetentionResponse
	if status.LastRetention != nil {
		retention = backupRetentionToPB(*status.LastRetention)
	}
	return &cefaspb.ScheduledBackupStatus{
		Enabled:                status.Enabled,
		DryRun:                 status.DryRun,
		IntervalSeconds:        status.IntervalSeconds,
		NameTemplate:           status.NameTemplate,
		Tables:                 append([]string(nil), status.Tables...),
		RetentionKeepLatest:    int32(status.RetentionKeepLatest),
		RetentionKeepLatestSet: status.RetentionKeepLatestSet,
		RetentionMaxAgeSeconds: status.RetentionMaxAgeSeconds,
		RetentionMaxAgeSet:     status.RetentionMaxAgeSet,
		RetentionDryRun:        status.RetentionDryRun,
		Running:                status.Running,
		NextRunUnix:            status.NextRunUnix,
		LastStartedUnix:        status.LastStartedUnix,
		LastFinishedUnix:       status.LastFinishedUnix,
		LastDurationSeconds:    status.LastDurationSeconds,
		LastStatus:             status.LastStatus,
		LastBackupName:         status.LastBackupName,
		LastError:              status.LastError,
		LastRows:               status.LastRows,
		LastBytes:              status.LastBytes,
		LastSuccessUnix:        status.LastSuccessUnix,
		LastFailureUnix:        status.LastFailureUnix,
		LastRetention:          retention,
	}
}

func pbShardPlacements(in []placement.ShardPlacement) []*cefaspb.ShardPlacement {
	out := make([]*cefaspb.ShardPlacement, 0, len(in))
	for _, sh := range in {
		out = append(out, &cefaspb.ShardPlacement{
			Id:         sh.ID,
			Ranges:     pbTokenRanges(sh.Ranges),
			State:      string(sh.State),
			Epoch:      sh.Epoch,
			Voters:     append([]string(nil), sh.Voters...),
			NonVoters:  append([]string(nil), sh.NonVoters...),
			LeaderHint: sh.LeaderHint,
		})
	}
	return out
}

func pbTokenRanges(in []placement.TokenRange) []*cefaspb.TokenRange {
	out := make([]*cefaspb.TokenRange, 0, len(in))
	for _, r := range in {
		out = append(out, pbTokenRange(r))
	}
	return out
}

func pbTokenRange(r placement.TokenRange) *cefaspb.TokenRange {
	return &cefaspb.TokenRange{Start: r.Start, End: r.End}
}

func pbRangeHotspotSummaries(in []metrics.RangeHotspotSummary) []*cefaspb.RangeHotspotSummary {
	out := make([]*cefaspb.RangeHotspotSummary, 0, len(in))
	for _, hs := range in {
		out = append(out, &cefaspb.RangeHotspotSummary{
			ShardId:             hs.ShardID,
			Bucket:              int32(hs.Bucket),
			BucketCount:         int32(hs.BucketCount),
			TokenStart:          hs.TokenStart,
			TokenEnd:            hs.TokenEnd,
			Reads:               hs.Reads,
			Writes:              hs.Writes,
			Bytes:               hs.Bytes,
			AvgLatencySeconds:   hs.AvgLatencySeconds,
			MaxLatencySeconds:   hs.MaxLatencySeconds,
			CompactionDebtBytes: hs.CompactionDebtBytes,
			ThrottleState:       int32(hs.ThrottleState),
			Status:              hs.Status,
			Reasons:             append([]string(nil), hs.Reasons...),
			WindowStartedUnix:   hs.WindowStartedUnix,
			LastSeenUnix:        hs.LastSeenUnix,
			HotUntilUnix:        hs.HotUntilUnix,
		})
	}
	return out
}

func pbNodeDescriptors(in []placement.NodeDescriptor) []*cefaspb.NodeDescriptor {
	out := make([]*cefaspb.NodeDescriptor, 0, len(in))
	for _, node := range in {
		out = append(out, &cefaspb.NodeDescriptor{
			Id:       node.ID,
			RaftAddr: node.RaftAddr,
			HttpAddr: node.HTTPAddr,
			State:    string(node.State),
			Capacity: &cefaspb.NodeCapacity{
				Weight:      int32(node.Capacity.Weight),
				Cpu:         int32(node.Capacity.CPU),
				MemoryBytes: node.Capacity.MemoryBytes,
				DiskBytes:   node.Capacity.DiskBytes,
				Zone:        node.Capacity.Zone,
				Tags:        append([]string(nil), node.Capacity.Tags...),
			},
			LastSeenUnix: node.LastSeenUnix,
		})
	}
	return out
}

func (s *GRPCServer) AddVoter(ctx context.Context, req *cefaspb.AddVoterRequest) (*cefaspb.AddVoterResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "AddVoter")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	timeout := time.Duration(req.GetTimeoutMs()) * time.Millisecond
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	if s.manager != nil && req.GetAllShards() {
		if err := s.manager.AddVoterAllShards(req.GetId(), req.GetAddr(), timeout); err != nil {
			return nil, mapStorageErr(err)
		}
		return &cefaspb.AddVoterResponse{}, nil
	}
	if s.manager != nil && req.ShardId != nil {
		if err := s.manager.AddShardVoter(req.GetShardId(), req.GetId(), req.GetAddr(), timeout); err != nil {
			return nil, mapStorageErr(err)
		}
		return &cefaspb.AddVoterResponse{}, nil
	}
	if s.cluster == nil {
		return nil, status.Error(codes.FailedPrecondition, "cluster not configured")
	}
	if err := s.cluster.AddVoter(req.GetId(), req.GetAddr(), timeout); err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.AddVoterResponse{}, nil
}

func (s *GRPCServer) RemoveServer(ctx context.Context, req *cefaspb.RemoveServerRequest) (*cefaspb.RemoveServerResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "RemoveServer")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	timeout := time.Duration(req.GetTimeoutMs()) * time.Millisecond
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	if s.manager != nil && req.GetAllShards() {
		if err := s.manager.RemoveServerAllShards(req.GetId(), timeout); err != nil {
			return nil, mapStorageErr(err)
		}
		return &cefaspb.RemoveServerResponse{}, nil
	}
	if s.manager != nil && req.ShardId != nil {
		if err := s.manager.RemoveShardServer(req.GetShardId(), req.GetId(), timeout); err != nil {
			return nil, mapStorageErr(err)
		}
		return &cefaspb.RemoveServerResponse{}, nil
	}
	if s.cluster == nil {
		return nil, status.Error(codes.FailedPrecondition, "cluster not configured")
	}
	if err := s.cluster.RemoveServer(req.GetId(), timeout); err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.RemoveServerResponse{}, nil
}

func (s *GRPCServer) PlanPlacement(ctx context.Context, req *cefaspb.PlanPlacementRequest) (*cefaspb.PlanPlacementResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "PlanPlacement")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	if s.manager == nil {
		return nil, status.Error(codes.FailedPrecondition, "cluster manager not configured")
	}
	plan, err := s.manager.PlanPlacement(placementPlanRequestFromPB(req))
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.PlanPlacementResponse{Plan: pbPlacementPlan(plan)}, nil
}

func (s *GRPCServer) ApplyPlacement(ctx context.Context, req *cefaspb.ApplyPlacementRequest) (*cefaspb.ApplyPlacementResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "ApplyPlacement")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	if s.manager == nil {
		return nil, status.Error(codes.FailedPrecondition, "cluster manager not configured")
	}
	result, err := s.manager.ApplyPlacement(ctx, placement.PlacementApplyRequest{
		Plan:          placementPlanFromPB(req.GetPlan()),
		ExpectedEpoch: req.GetExpectedEpoch(),
		TimeoutMS:     int(req.GetTimeoutMs()),
	})
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.ApplyPlacementResponse{Result: pbPlacementApplyResult(result)}, nil
}

func (s *GRPCServer) FinalizeSplit(ctx context.Context, req *cefaspb.FinalizeSplitRequest) (*cefaspb.FinalizeSplitResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "FinalizeSplit")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	if s.manager == nil {
		return nil, status.Error(codes.FailedPrecondition, "cluster manager not configured")
	}
	result, err := s.manager.FinalizeSplit(ctx, cluster.SplitFinalizeRequest{
		ParentShardID:  req.GetParentShardId(),
		ChildShardID:   req.GetChildShardId(),
		ExpectedEpoch:  req.GetExpectedEpoch(),
		TimeoutMS:      int(req.GetTimeoutMs()),
		WritesQuiesced: req.GetWritesQuiesced(),
	})
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.FinalizeSplitResponse{Result: pbSplitFinalizeResult(result)}, nil
}

func (s *GRPCServer) FinalizeRangeMove(ctx context.Context, req *cefaspb.FinalizeRangeMoveRequest) (*cefaspb.FinalizeRangeMoveResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "FinalizeRangeMove")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeClusterAdmin); err != nil {
		return nil, err
	}
	if s.manager == nil {
		return nil, status.Error(codes.FailedPrecondition, "cluster manager not configured")
	}
	result, err := s.manager.FinalizeRangeMove(ctx, cluster.RangeMoveFinalizeRequest{
		SourceShardID: req.GetSourceShardId(),
		TargetShardID: req.GetTargetShardId(),
		ExpectedEpoch: req.GetExpectedEpoch(),
		TimeoutMS:     int(req.GetTimeoutMs()),
	})
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.FinalizeRangeMoveResponse{Result: pbRangeMoveFinalizeResult(result)}, nil
}

func placementPlanRequestFromPB(req *cefaspb.PlanPlacementRequest) placement.PlacementPlanRequest {
	out := placement.PlacementPlanRequest{
		Operation:    placement.PlacementOperation(req.GetOperation()),
		ShardID:      req.GetShardId(),
		SourceNode:   req.GetSourceNode(),
		TargetNode:   req.GetTargetNode(),
		TargetNodes:  append([]string(nil), req.GetTargetNodes()...),
		TargetVoters: append([]string(nil), req.GetTargetVoters()...),
		NodeID:       req.GetNodeId(),
		MinVoters:    int(req.GetMinVoters()),
	}
	if req.SplitToken != nil {
		v := req.GetSplitToken()
		out.SplitToken = &v
	}
	if req.NewShardId != nil {
		v := req.GetNewShardId()
		out.NewShardID = &v
	}
	if req.TargetShardId != nil {
		v := req.GetTargetShardId()
		out.TargetShardID = &v
	}
	if req.RangeStart != nil {
		v := req.GetRangeStart()
		out.RangeStart = &v
	}
	if req.RangeEnd != nil {
		v := req.GetRangeEnd()
		out.RangeEnd = &v
	}
	return out
}

func pbPlacementPlan(plan placement.PlacementPlan) *cefaspb.PlacementPlan {
	return &cefaspb.PlacementPlan{
		Operation:        string(plan.Operation),
		BeforeEpoch:      plan.BeforeEpoch,
		AfterEpoch:       plan.AfterEpoch,
		Before:           pbPlacementCatalog(plan.Before),
		After:            pbPlacementCatalog(plan.After),
		Steps:            pbPlacementPlanSteps(plan.Steps),
		Warnings:         append([]string(nil), plan.Warnings...),
		RequiresDataCopy: plan.RequiresDataCopy,
		RequiresRestart:  plan.RequiresRestart,
		ApplySupported:   plan.ApplySupported,
	}
}

func pbPlacementCatalog(cat placement.PlacementCatalog) *cefaspb.PlacementCatalog {
	return &cefaspb.PlacementCatalog{
		Version:       cat.Version,
		Epoch:         cat.Epoch,
		Strategy:      cat.Strategy,
		Shards:        pbShardPlacements(cat.Shards),
		Nodes:         pbNodeDescriptors(sortedPlacementNodes(cat)),
		UpdatedAtUnix: cat.UpdatedAtUnix,
	}
}

func pbPlacementPlanSteps(in []placement.PlacementPlanStep) []*cefaspb.PlacementPlanStep {
	out := make([]*cefaspb.PlacementPlanStep, 0, len(in))
	for _, step := range in {
		out = append(out, &cefaspb.PlacementPlanStep{
			Action:  step.Action,
			ShardId: step.ShardID,
			NodeId:  step.NodeID,
			Addr:    step.Addr,
			Detail:  step.Detail,
		})
	}
	return out
}

func placementPlanFromPB(in *cefaspb.PlacementPlan) placement.PlacementPlan {
	if in == nil {
		return placement.PlacementPlan{}
	}
	return placement.PlacementPlan{
		Operation:        placement.PlacementOperation(in.GetOperation()),
		BeforeEpoch:      in.GetBeforeEpoch(),
		AfterEpoch:       in.GetAfterEpoch(),
		Before:           placementCatalogFromPB(in.GetBefore()),
		After:            placementCatalogFromPB(in.GetAfter()),
		Steps:            placementPlanStepsFromPB(in.GetSteps()),
		Warnings:         append([]string(nil), in.GetWarnings()...),
		RequiresDataCopy: in.GetRequiresDataCopy(),
		RequiresRestart:  in.GetRequiresRestart(),
		ApplySupported:   in.GetApplySupported(),
	}
}

func placementCatalogFromPB(in *cefaspb.PlacementCatalog) placement.PlacementCatalog {
	if in == nil {
		return placement.PlacementCatalog{}
	}
	nodes := make(map[string]placement.NodeDescriptor, len(in.GetNodes()))
	for _, node := range in.GetNodes() {
		desc := placement.NodeDescriptor{
			ID:           node.GetId(),
			RaftAddr:     node.GetRaftAddr(),
			HTTPAddr:     node.GetHttpAddr(),
			State:        placement.NodeState(node.GetState()),
			LastSeenUnix: node.GetLastSeenUnix(),
		}
		if c := node.GetCapacity(); c != nil {
			desc.Capacity = placement.NodeCapacity{
				Weight:      int(c.GetWeight()),
				CPU:         int(c.GetCpu()),
				MemoryBytes: c.GetMemoryBytes(),
				DiskBytes:   c.GetDiskBytes(),
				Zone:        c.GetZone(),
				Tags:        append([]string(nil), c.GetTags()...),
			}
		}
		nodes[desc.ID] = desc
	}
	return placement.PlacementCatalog{
		Version:       in.GetVersion(),
		Epoch:         in.GetEpoch(),
		Strategy:      in.GetStrategy(),
		Shards:        placementShardsFromPB(in.GetShards()),
		Nodes:         nodes,
		UpdatedAtUnix: in.GetUpdatedAtUnix(),
	}
}

func placementShardsFromPB(in []*cefaspb.ShardPlacement) []placement.ShardPlacement {
	out := make([]placement.ShardPlacement, 0, len(in))
	for _, sh := range in {
		out = append(out, placement.ShardPlacement{
			ID:         sh.GetId(),
			Ranges:     placementTokenRangesFromPB(sh.GetRanges()),
			State:      placement.ShardState(sh.GetState()),
			Epoch:      sh.GetEpoch(),
			Voters:     append([]string(nil), sh.GetVoters()...),
			NonVoters:  append([]string(nil), sh.GetNonVoters()...),
			LeaderHint: sh.GetLeaderHint(),
		})
	}
	return out
}

func placementTokenRangesFromPB(in []*cefaspb.TokenRange) []placement.TokenRange {
	out := make([]placement.TokenRange, 0, len(in))
	for _, r := range in {
		out = append(out, placement.TokenRange{Start: r.GetStart(), End: r.GetEnd()})
	}
	return out
}

func placementPlanStepsFromPB(in []*cefaspb.PlacementPlanStep) []placement.PlacementPlanStep {
	out := make([]placement.PlacementPlanStep, 0, len(in))
	for _, step := range in {
		var shardID *uint32
		if step.ShardId != nil {
			v := step.GetShardId()
			shardID = &v
		}
		out = append(out, placement.PlacementPlanStep{
			Action:  step.GetAction(),
			ShardID: shardID,
			NodeID:  step.GetNodeId(),
			Addr:    step.GetAddr(),
			Detail:  step.GetDetail(),
		})
	}
	return out
}

func pbPlacementApplyResult(result placement.PlacementApplyResult) *cefaspb.PlacementApplyResult {
	return &cefaspb.PlacementApplyResult{
		Operation:   string(result.Operation),
		BeforeEpoch: result.BeforeEpoch,
		AfterEpoch:  result.AfterEpoch,
		Steps:       pbPlacementApplySteps(result.Steps),
		Placement:   pbPlacementCatalog(result.Placement),
	}
}

func pbSplitFinalizeResult(result cluster.SplitFinalizeResult) *cefaspb.FinalizeSplitResult {
	return &cefaspb.FinalizeSplitResult{
		ParentShardId:     result.ParentShardID,
		ChildShardId:      result.ChildShardID,
		BeforeEpoch:       result.BeforeEpoch,
		AfterEpoch:        result.AfterEpoch,
		ParentRangeBefore: pbTokenRange(result.ParentRangeBefore),
		ParentRangeAfter:  pbTokenRange(result.ParentRangeAfter),
		ChildRange:        pbTokenRange(result.ChildRange),
		CopiedKeys:        result.CopiedKeys,
		CopiedCatalogKeys: result.CopiedCatalogKeys,
		DeletedKeys:       result.DeletedKeys,
		Placement:         pbPlacementCatalog(result.Placement),
	}
}

func pbRangeMoveFinalizeResult(result cluster.RangeMoveFinalizeResult) *cefaspb.FinalizeRangeMoveResult {
	return &cefaspb.FinalizeRangeMoveResult{
		SourceShardId:      result.SourceShardID,
		TargetShardId:      result.TargetShardID,
		BeforeEpoch:        result.BeforeEpoch,
		AfterEpoch:         result.AfterEpoch,
		SourceRangesBefore: pbTokenRanges(result.SourceRangesBefore),
		SourceRangesAfter:  pbTokenRanges(result.SourceRangesAfter),
		MovedRange:         pbTokenRange(result.MovedRange),
		CopiedKeys:         result.CopiedKeys,
		CopiedCatalogKeys:  result.CopiedCatalogKeys,
		DeletedKeys:        result.DeletedKeys,
		Placement:          pbPlacementCatalog(result.Placement),
		Phase:              result.Phase,
	}
}

func pbPlacementApplySteps(in []placement.PlacementApplyStep) []*cefaspb.PlacementApplyStep {
	out := make([]*cefaspb.PlacementApplyStep, 0, len(in))
	for _, step := range in {
		out = append(out, &cefaspb.PlacementApplyStep{
			Action:  step.Action,
			ShardId: step.ShardID,
			NodeId:  step.NodeID,
			Status:  step.Status,
			Detail:  step.Detail,
		})
	}
	return out
}

// nodeStrongReadGate lets a strong read through if this node leads. With several
// shards, the leader of the partition's shard decides instead: see core.read.
func (s *GRPCServer) nodeStrongReadGate() error {
	if s.manager != nil {
		return nil
	}
	return s.strongReadGate()
}

// strongReadGate is core.strongRead with a gRPC status.
func (s *GRPCServer) strongReadGate() error {
	err := s.strongRead()
	var other *pebble.NotLeaderError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &other) && other.LeaderURL == "":
		return status.Error(codes.Unavailable, "no leader currently elected")
	}
	return mapStorageErr(err)
}

// mapStorageErr translates internal sentinels to gRPC status codes
// every gRPC handler can return. Centralised so HTTP and gRPC keep
// the same error contract.
func mapStorageErr(err error) error {
	switch {
	case errors.Is(err, pebble.ErrRestoreTargetPartial):
		// Checked first: the cause may match a retryable sentinel
		// (Unavailable), but a plain retry collides with the partial target;
		// the caller must delete it and restart the restore.
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, streamcore.ErrTopologyUnsupported):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, types.ErrTableNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, types.ErrMVNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, types.ErrGlobalIndexNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, types.ErrGlobalIndexExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, types.ErrStreamNotFound), errors.Is(err, types.ErrStreamShardNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, types.ErrTableAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, types.ErrItemNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, types.ErrMissingKey), errors.Is(err, types.ErrInvalidKeyType), errors.Is(err, cefassql.ErrPredicate):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, types.ErrInvalidAttributeDefinition):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, pebble.ErrBackupNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, pebble.ErrBackupInUse):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, pebble.ErrInvalidBackupRetention):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, placement.ErrInvalidPlacementPlan):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, cluster.ErrStaleRoute):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, cluster.ErrNoLocalReplica), cluster.Moving(err), errors.Is(err, cluster.ErrLeadsApart):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, types.ErrSpatialNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, types.ErrInvalidSpatial):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, types.ErrStreamIteratorInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, types.ErrStreamIteratorExpired), errors.Is(err, types.ErrStreamTrimmed):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, storage.ErrKeyCollision):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, storage.ErrConditionFailed):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, storage.ErrInvalidCounterMutation):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, pebble.ErrNotLeader):
		var nle *pebble.NotLeaderError
		if errors.As(err, &nle) && nle.LeaderURL != "" {
			return status.Errorf(codes.FailedPrecondition, "not leader; retry at %s", nle.LeaderURL)
		}
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, craft.ErrNotLeader):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, pebble.ErrDraining), errors.Is(err, pebble.ErrReadUnavailable), errors.Is(err, pebble.ErrClosed):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, pebble.ErrThrottled):
		return status.Error(codes.ResourceExhausted, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
