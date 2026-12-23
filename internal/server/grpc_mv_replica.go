package server

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// BatchWriteMV is the receiver side of the cross-shard MV cascade.
// It writes the cascade ops directly to this node's local pebble
// store for the routed shard, bypassing raft entirely.
//
// MVs are explicitly RF=1: only this node holds the rows for shards
// it owns. If the owner is lost the view is rebuilt via
// RefreshMaterializedView; followers do not carry an authoritative
// copy. Skipping consensus per cascade bucket recovers the ~5ms
// raft-Apply tail that dominated the cascade in the post-#535 bench.
func (s *GRPCServer) BatchWriteMV(ctx context.Context, req *cefaspb.BatchWriteMVRequest) (*cefaspb.BatchWriteMVResponse, error) {
	if s.cat == nil {
		return nil, status.Error(codes.FailedPrecondition, "catalog not attached")
	}
	mv, err := s.cat.DescribeView(req.GetView())
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "view %s: %v", req.GetView(), err)
	}
	ops, err := pbToBatchOps(req.GetOps())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := s.writeDerived(ctx, mvSyntheticTableDescriptor(mv), ops, nil); err != nil {
		return nil, derivedErr("mv", mv.Name, err)
	}
	return &cefaspb.BatchWriteMVResponse{}, nil
}

// AtomicUpdateMV is the receiver side for aggregate-MV counter
// maintenance. The coordinator has already routed by the MV key; this
// method accepts only shards hosted by the receiving node.
func (s *GRPCServer) AtomicUpdateMV(ctx context.Context, req *cefaspb.AtomicUpdateMVRequest) (*cefaspb.AtomicUpdateMVResponse, error) {
	if s.cat == nil {
		return nil, status.Error(codes.FailedPrecondition, "catalog not attached")
	}
	mv, err := s.cat.DescribeView(req.GetView())
	if err != nil {
		return nil, status.Errorf(codes.NotFound, "view %s: %v", req.GetView(), err)
	}
	key, err := pbToItem(req.GetKey())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "key: %v", err)
	}
	actions, err := pbToAtomicActions(req.GetActions())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	if err := s.updateDerived(ctx, mvSyntheticTableDescriptor(mv), key, actions, nil); err != nil {
		return nil, derivedErr("mv", mv.Name, err)
	}
	return &cefaspb.AtomicUpdateMVResponse{}, nil
}
