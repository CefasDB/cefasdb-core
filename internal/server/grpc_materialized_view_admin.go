package server

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/tracing"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// PauseMaterializedView marks an MV as paused: the eager hook
// short-circuits writes to it and the scheduler skips it. Reads
// continue to serve whatever rows the view currently holds — the
// pause does not flush, only stops maintenance.
func (s *GRPCServer) PauseMaterializedView(ctx context.Context, req *cefaspb.PauseMaterializedViewRequest) (*cefaspb.PauseMaterializedViewResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "PauseMaterializedView")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableCreate); err != nil {
		return nil, err
	}
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}
	_, err := s.cat.ChangeView(req.GetName(), func(mv *types.MaterializedViewDescriptor) error {
		mv.Status = types.MVStatusPaused
		return nil
	})
	if err != nil {
		return nil, mapStorageErr(err)
	}
	s.waitForPeers(ctx)
	return &cefaspb.PauseMaterializedViewResponse{}, nil
}

// ResumeMaterializedView clears the paused flag. The scheduler resumes. An EAGER
// view follows the writes again, and is rebuilt because of those that it missed.
func (s *GRPCServer) ResumeMaterializedView(ctx context.Context, req *cefaspb.ResumeMaterializedViewRequest) (*cefaspb.ResumeMaterializedViewResponse, error) {
	ctx, span := tracing.Tracer().Start(ctx, "ResumeMaterializedView")
	defer span.End()
	if err := requireScope(ctx, auth.ScopeTableCreate); err != nil {
		return nil, err
	}
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name required")
	}
	if err := s.cat.ResumeView(req.GetName()); err != nil {
		return nil, mapStorageErr(err)
	}
	s.waitForPeers(ctx)
	s.buildNew(req.GetName())
	return &cefaspb.ResumeMaterializedViewResponse{}, nil
}
