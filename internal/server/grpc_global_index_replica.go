package server

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// BatchWriteGI is the receiver side of the cross-shard GI cascade.
// Mirrors BatchWriteMV from #537 — writes pointer rows directly to
// this node's local pebble store, bypassing raft (GSI is RF=1 by
// design per ADR 0005 §3).
func (s *GRPCServer) BatchWriteGI(ctx context.Context, req *cefaspb.BatchWriteGIRequest) (*cefaspb.BatchWriteGIResponse, error) {
	if s.cat == nil {
		return nil, status.Error(codes.FailedPrecondition, "catalog not attached")
	}
	gi, err := s.cat.DescribeGlobalIndex(req.GetIndex())
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "index %s: %v", req.GetIndex(), err)
	}
	base, err := s.cat.Describe(gi.BaseTable)
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "index %s base %s: %v", req.GetIndex(), gi.BaseTable, err)
	}
	ops, err := pbToBatchOps(req.GetOps())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := s.writeDerived(ctx, giSyntheticTableDescriptor(gi, base.KeySchema.PK), ops, nil); err != nil {
		return nil, derivedErr("gi", gi.Name, err)
	}
	return &cefaspb.BatchWriteGIResponse{}, nil
}
