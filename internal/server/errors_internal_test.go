package server

import (
	"fmt"
	"net/http"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/cluster"
	"github.com/CefasDb/cefasdb/internal/placement"
)

// TestRefusedPlacementChange: a client can tell a plan that is wrong, one that needs somebody
// to do something first, and one that it can send again.
func TestRefusedPlacementChange(t *testing.T) {
	for _, c := range []struct {
		err  error
		code codes.Code
		http int
	}{
		{placement.InvalidPlan("no leader"), codes.InvalidArgument, http.StatusBadRequest},
		{cluster.ErrStaleRoute, codes.FailedPrecondition, http.StatusConflict},
		{cluster.ErrOneLeader, codes.FailedPrecondition, http.StatusConflict},
		{cluster.ErrLeadsApart, codes.Unavailable, http.StatusServiceUnavailable},
	} {
		err := fmt.Errorf("shard 1: %w", c.err)
		if got := status.Code(mapStorageErr(err)); got != c.code {
			t.Errorf("gRPC: %v is %v, want %v", err, got, c.code)
		}
		if got := mapWriteErr(err); got != c.http {
			t.Errorf("HTTP: %v is %d, want %d", err, got, c.http)
		}
	}
}
