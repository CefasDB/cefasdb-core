package server

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/cluster"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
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
	if s.manager != nil && req.GetTable() == "" {
		return status.Error(codes.InvalidArgument, "table is required")
	}
	ctx := stream.Context()
	sh, part, err := s.askedPart(ctx, req.GetShardId())
	if err != nil {
		return err
	}
	var failed error
	out := sender{stream: stream}
	send := func() error {
		failed = out.send()
		return failed
	}
	err = partOf(sh.Storage, part).Between(send).ScanTableWithCtx(ctx, req.GetTable(), func(item types.Item) bool {
		out.add(item)
		return true
	})
	if failed != nil {
		return failed
	}
	return partErr(err)
}

// partErr tells a peer with UNAVAILABLE that another node may do what it asked for, and
// with ABORTED that the partitions are elsewhere by now, or not here yet.
func partErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, cluster.ErrNoLocalReplica), leaderChanged(err), errors.Is(err, pebble.ErrCatalogBehind), errors.Is(err, types.ErrNotBuilt):
		return status.Error(codes.Unavailable, err.Error())
	case cluster.Moving(err):
		return status.Error(codes.Aborted, err.Error())
	}
	return mapStorageErr(err)
}
