package server

import (
	"context"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/CefasDb/cefasdb/internal/catalog"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// A node can start without some of the rows that it had: after a crash while its store began
// again, or because an earlier version did not write down how far the store is. It gets them
// once the log goes on. Until then it does not know all tables, so the requests wait: see
// catalog.Catalog.Whole.

// catalogWait is how long they do, which is as long as for a partition that moves.
const catalogWait = 10 * time.Second

// withoutCatalog has the requests that do not need the catalog, and do not wait: they show
// what is wrong with the cluster, or can be what lets the log go on.
var withoutCatalog = map[string]bool{
	cefaspb.Cefas_ClusterStatus_FullMethodName: true,
	cefaspb.Cefas_AddVoter_FullMethodName:      true,
	cefaspb.Cefas_RemoveServer_FullMethodName:  true,
	cefaspb.Cefas_ListSnapshots_FullMethodName: true,
	cefaspb.Cefas_StreamChanges_FullMethodName: true,
	"/v1/cluster/AddVoter":                     true,
	"/v1/cluster/RemoveServer":                 true,
}

// WaitForCatalog makes the calls of a gRPC server wait, but not those that other nodes make
// for themselves: a node that waits for its catalog says so at once, and they can ask the
// next one. It comes after the options that refuse calls.
func WaitForCatalog(cat *catalog.Catalog) []grpc.ServerOption {
	ofNodes := "/" + cefaspb.Replica_ServiceDesc.ServiceName + "/"
	wait := func(ctx context.Context, method string) error {
		if withoutCatalog[method] || strings.HasPrefix(method, ofNodes) || strings.HasPrefix(method, "/grpc.") { // reflection
			return nil
		}
		if err := cat.Whole(ctx, catalogWait); err != nil {
			return mapStorageErr(err)
		}
		return nil
	}
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if err := wait(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			return handler(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if err := wait(ss.Context(), info.FullMethod); err != nil {
				return err
			}
			return handler(srv, ss)
		}),
	}
}

// waitForCatalog is WaitForCatalog for HTTP.
func (s *Server) waitForCatalog(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cat != nil {
			if err := s.cat.Whole(r.Context(), catalogWait); err != nil {
				writeErr(w, mapWriteErr(err), err)
				return
			}
		}
		h.ServeHTTP(w, r)
	})
}
