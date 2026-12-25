package server

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/tracing"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// CreateMaterializedView persists a new view descriptor.
//
// Epic #488 Phase 1: the catalog is the only thing this handler touches.
// Subsequent phases wire write maintenance (#491), reads (#492), the
// refresh engine (#493), and the scheduler (#502).
func (s *GRPCServer) CreateMaterializedView(ctx context.Context, req *cefaspb.CreateMaterializedViewRequest) (*cefaspb.CreateMaterializedViewResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "CreateMaterializedView")
	defer span.End()
	if err := requireTableScope(ctx, auth.ScopeTableCreate, req.GetDescriptor_().GetBaseTable(), req.GetDescriptor_().GetName()); err != nil {
		return nil, err
	}
	desc := pbToMVDescriptor(req.GetDescriptor_())
	if desc.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}
	created, err := s.createView(ctx, desc)
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.CreateMaterializedViewResponse{Descriptor_: mvDescriptorToPB(created)}, nil
}

func (s *GRPCServer) DescribeMaterializedView(ctx context.Context, req *cefaspb.DescribeMaterializedViewRequest) (*cefaspb.DescribeMaterializedViewResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "DescribeMaterializedView")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableDescribe); err != nil {
		return nil, err
	}
	mv, err := s.cat.DescribeView(req.GetName())
	if err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.DescribeMaterializedViewResponse{Descriptor_: mvDescriptorToPB(mv)}, nil
}

func (s *GRPCServer) DropMaterializedView(ctx context.Context, req *cefaspb.DropMaterializedViewRequest) (*cefaspb.DropMaterializedViewResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "DropMaterializedView")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableCreate); err != nil {
		return nil, err
	}
	if err := s.dropView(req.GetName()); err != nil {
		return nil, mapStorageErr(err)
	}
	return &cefaspb.DropMaterializedViewResponse{}, nil
}

func (s *GRPCServer) ListMaterializedViews(ctx context.Context, req *cefaspb.ListMaterializedViewsRequest) (*cefaspb.ListMaterializedViewsResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "ListMaterializedViews")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableDescribe); err != nil {
		return nil, err
	}
	all := s.cat.ListViews(req.GetBaseTable())
	out := make([]*cefaspb.MaterializedViewDescriptor, 0, len(all))
	for _, mv := range all {
		out = append(out, mvDescriptorToPB(mv))
	}
	return &cefaspb.ListMaterializedViewsResponse{Views: out}, nil
}

// mvDescriptorToPB converts the catalog-side type to the wire shape.
func mvDescriptorToPB(mv types.MaterializedViewDescriptor) *cefaspb.MaterializedViewDescriptor {
	return &cefaspb.MaterializedViewDescriptor{
		Name:                mv.Name,
		BaseTable:           mv.BaseTable,
		KeySchema:           &cefaspb.KeySchema{Pk: mv.KeySchema.PK, Sk: mv.KeySchema.SK},
		ProjectedAttributes: append([]string(nil), mv.ProjectedAttributes...),
		GroupBy:             append([]string(nil), mv.GroupBy...),
		Aggregations:        mvAggregationsToPB(mv.Aggregations),
		RefreshPolicy:       refreshPolicyToPB(mv.RefreshPolicy),
		Status:              mv.Status,
		LastRefreshAtUnix:   mv.LastRefreshAtUnix,
	}
}

// pbToMVDescriptor reverses mvDescriptorToPB.
func pbToMVDescriptor(pb *cefaspb.MaterializedViewDescriptor) types.MaterializedViewDescriptor {
	if pb == nil {
		return types.MaterializedViewDescriptor{}
	}
	out := types.MaterializedViewDescriptor{
		Name:                pb.GetName(),
		BaseTable:           pb.GetBaseTable(),
		ProjectedAttributes: append([]string(nil), pb.GetProjectedAttributes()...),
		GroupBy:             append([]string(nil), pb.GetGroupBy()...),
		Aggregations:        pbAggregationsToTypes(pb.GetAggregations()),
		Status:              pb.GetStatus(),
		LastRefreshAtUnix:   pb.GetLastRefreshAtUnix(),
	}
	if ks := pb.GetKeySchema(); ks != nil {
		out.KeySchema = types.KeySchema{PK: ks.GetPk(), SK: ks.GetSk()}
	}
	if rp := pb.GetRefreshPolicy(); rp != nil {
		out.RefreshPolicy = types.RefreshPolicy{
			Mode:            pbRefreshModeToTypes(rp.GetMode()),
			IntervalSeconds: rp.GetIntervalSeconds(),
		}
	}
	return out
}

func mvAggregationsToPB(in []types.MaterializedViewAggregation) []*cefaspb.MaterializedViewAggregation {
	if len(in) == 0 {
		return nil
	}
	out := make([]*cefaspb.MaterializedViewAggregation, 0, len(in))
	for _, agg := range in {
		out = append(out, &cefaspb.MaterializedViewAggregation{
			Function:        mvAggregationFunctionToPB(agg.Function),
			SourceAttribute: agg.SourceAttribute,
			TargetAttribute: agg.TargetAttribute,
		})
	}
	return out
}

func pbAggregationsToTypes(in []*cefaspb.MaterializedViewAggregation) []types.MaterializedViewAggregation {
	if len(in) == 0 {
		return nil
	}
	out := make([]types.MaterializedViewAggregation, 0, len(in))
	for _, agg := range in {
		out = append(out, types.MaterializedViewAggregation{
			Function:        pbAggregationFunctionToTypes(agg.GetFunction()),
			SourceAttribute: agg.GetSourceAttribute(),
			TargetAttribute: agg.GetTargetAttribute(),
		})
	}
	return out
}

func mvAggregationFunctionToPB(fn string) cefaspb.MaterializedViewAggregation_Function {
	switch fn {
	case types.MVAggregationCount:
		return cefaspb.MaterializedViewAggregation_COUNT
	case types.MVAggregationSum:
		return cefaspb.MaterializedViewAggregation_SUM
	default:
		return cefaspb.MaterializedViewAggregation_FUNCTION_UNSPECIFIED
	}
}

func pbAggregationFunctionToTypes(fn cefaspb.MaterializedViewAggregation_Function) string {
	switch fn {
	case cefaspb.MaterializedViewAggregation_COUNT:
		return types.MVAggregationCount
	case cefaspb.MaterializedViewAggregation_SUM:
		return types.MVAggregationSum
	default:
		return ""
	}
}

func refreshPolicyToPB(rp types.RefreshPolicy) *cefaspb.RefreshPolicy {
	out := &cefaspb.RefreshPolicy{
		IntervalSeconds: rp.IntervalSeconds,
	}
	switch rp.Mode {
	case types.RefreshModeEager:
		out.Mode = cefaspb.RefreshPolicy_EAGER
	case types.RefreshModeScheduled:
		out.Mode = cefaspb.RefreshPolicy_SCHEDULED
	case types.RefreshModeOnDemand:
		out.Mode = cefaspb.RefreshPolicy_ON_DEMAND
	case types.RefreshModeFast:
		out.Mode = cefaspb.RefreshPolicy_FAST
	default:
		out.Mode = cefaspb.RefreshPolicy_MODE_UNSPECIFIED
	}
	return out
}

func pbRefreshModeToTypes(m cefaspb.RefreshPolicy_Mode) types.RefreshMode {
	switch m {
	case cefaspb.RefreshPolicy_EAGER:
		return types.RefreshModeEager
	case cefaspb.RefreshPolicy_SCHEDULED:
		return types.RefreshModeScheduled
	case cefaspb.RefreshPolicy_ON_DEMAND:
		return types.RefreshModeOnDemand
	case cefaspb.RefreshPolicy_FAST:
		return types.RefreshModeFast
	default:
		return types.RefreshModeUnspecified
	}
}

// maybeSetMVStalenessHeader emits the x-cefas-mv-staleness-seconds
// header on the gRPC response when the requested name resolves to a
// materialized view. Callers receive a numeric value; "-1" means
// "view has not refreshed yet" (LastRefreshAtUnix == 0).
func (s *GRPCServer) maybeSetMVStalenessHeader(ctx mvHeaderCtx, name string) {
	if s.cat == nil {
		return
	}
	mv, err := s.cat.DescribeView(name)
	if err != nil {
		return
	}
	var staleness int64
	if mv.LastRefreshAtUnix == 0 {
		staleness = -1
	} else {
		staleness = time.Now().Unix() - mv.LastRefreshAtUnix
		if staleness < 0 {
			staleness = 0
		}
	}
	ctx.setHeader("x-cefas-mv-staleness-seconds", formatInt(staleness))
}

// mvHeaderCtx abstracts the SetHeader call so unit tests can probe
// the value without standing up a full gRPC server.
type mvHeaderCtx interface {
	setHeader(key, value string)
}

// grpcStreamHeaderCtx adapts a gRPC server stream to the mvHeaderCtx
// interface. SetHeader fires before the first Send; subsequent
// SendHeader calls are no-ops.
type grpcStreamHeaderCtx struct {
	stream interface {
		SetHeader(metadata.MD) error
	}
}

func (g grpcStreamHeaderCtx) setHeader(key, value string) {
	if g.stream == nil {
		return
	}
	_ = g.stream.SetHeader(metadata.Pairs(key, value))
}

func formatInt(n int64) string {
	if n == 0 {
		return "0"
	}
	negative := n < 0
	if negative {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if negative {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
