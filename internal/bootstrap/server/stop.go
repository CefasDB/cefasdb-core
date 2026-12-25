package server

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
)

// Requests counts the HTTP requests that run, so that the server can wait for them when it stops. It closes
// its stores right after that, and a request that reads a closed store panics.
type Requests struct{ running atomic.Int64 }

// HTTP returns a handler that counts the requests of next.
func (r *Requests) HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.running.Add(1)
		defer r.running.Add(-1)
		next.ServeHTTP(w, req)
	})
}

// StopHTTP lets the requests of an HTTP server end until ctx is done. Then it closes their connections, which
// cancels them, and gives those that still run the time late to end. It returns false if some run after that.
func StopHTTP(ctx context.Context, srv *http.Server, requests *Requests, late time.Duration) bool {
	if srv.Shutdown(ctx) == nil {
		return true
	}
	_ = srv.Close()
	for until := time.Now().Add(late); requests.running.Load() > 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(until) {
			return false
		}
	}
	return true
}

// StopGRPC does the same for a gRPC server that has the options of BuildGRPCOpts. With them, Stop returns
// only when the requests that it has cancelled have ended.
func StopGRPC(ctx context.Context, srv *grpc.Server, late time.Duration) bool {
	graceful := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(graceful)
	}()
	select {
	case <-graceful:
		return true
	case <-ctx.Done():
	}
	stopped := make(chan struct{})
	go func() {
		srv.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		return true
	case <-time.After(late):
		return false
	}
}
