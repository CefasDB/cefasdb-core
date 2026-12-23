package server

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/cluster"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// ScanShard streams the items of a table that the requested logical shard has,
// from this node's replica of it. It is the cluster-internal counterpart of the
// public Scan RPC: a coordinator that needs items from a shard it does not host
// calls this on a peer that does (see cluster.Manager.ScanPeer).
//
// Before the first item, UNAVAILABLE means that this node has no replica, so the
// caller should try another peer. ABORTED means that the replica does not have the
// partitions that the caller asks for, or not yet, and NOT_FOUND that this node
// does not know the shard, maybe because the caller follows a newer placement.
func (s *GRPCServer) ScanShard(req *cefaspb.ScanShardRequest, stream cefaspb.Replica_ScanShardServer) error {
	if s.manager == nil {
		return status.Error(codes.FailedPrecondition, "cluster: manager not attached")
	}
	if req.GetTable() == "" {
		return status.Error(codes.InvalidArgument, "table is required")
	}
	sh, ok := s.manager.Shard(req.GetShardId())
	if !ok {
		return status.Errorf(codes.NotFound, "cluster: shard %d not in placement", req.GetShardId())
	}
	ctx := stream.Context()
	part, err := s.manager.WantedPart(ctx, sh)
	if err != nil {
		return scanShardErr(err)
	}
	reader := sh.Storage.Owned()
	if part != nil {
		reader = sh.Storage.Part(*part)
	}
	var failed error
	err = reader.ScanTableWithCtx(ctx, req.GetTable(), func(item types.Item) bool {
		failed = stream.Send(&cefaspb.Item{Attributes: itemToPB(item)})
		return failed == nil
	})
	if failed != nil {
		return failed
	}
	return scanShardErr(err)
}

func scanShardErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, cluster.ErrNoLocalReplica):
		return status.Error(codes.Unavailable, err.Error())
	case cluster.Moving(err):
		return status.Error(codes.Aborted, err.Error())
	}
	return mapStorageErr(err)
}
