package server

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
)

// slowRequest is what a request does that still runs when the server stops: like a build that is in the
// middle of a page. It ends when it sees that it is cancelled, unless it is deaf.
type slowRequest struct {
	began, release chan struct{}
	deaf           bool
	ended          atomic.Bool
}

func newSlowRequest(deaf bool) *slowRequest {
	return &slowRequest{began: make(chan struct{}), release: make(chan struct{}), deaf: deaf}
}

func (s *slowRequest) run(ctx context.Context) {
	close(s.began)
	if s.deaf {
		<-s.release
	} else {
		<-ctx.Done()
		time.Sleep(100 * time.Millisecond) // it reads its store once more
	}
	s.ended.Store(true)
}

type waitingReplica struct {
	cefaspb.UnimplementedReplicaServer
	request *slowRequest
}

func (s waitingReplica) ChangePart(ctx context.Context, _ *cefaspb.ChangePartRequest) (*cefaspb.ChangePartResponse, error) {
	s.request.run(ctx)
	return &cefaspb.ChangePartResponse{}, nil
}

// TestStopWaitsForRequests: when the grace period is over, a server cancels the requests that still run, and
// goes on only when they have ended: its stores close next. It does not wait for ever for one that does not end.
func TestStopWaitsForRequests(t *testing.T) {
	for _, c := range []struct {
		what string
		deaf bool
		late time.Duration
	}{
		{"a request that ends when it is cancelled", false, 10 * time.Second},
		{"a request that does not end", true, 300 * time.Millisecond},
	} {
		grace := func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 50*time.Millisecond)
		}
		check := func(t *testing.T, request *slowRequest, ended bool, took time.Duration) {
			t.Helper()
			if ended == c.deaf || request.ended.Load() == c.deaf {
				t.Errorf("the server says that all requests have ended: %v, and the request has ended: %v", ended, request.ended.Load())
			}
			if c.deaf && took > 5*time.Second {
				t.Errorf("the server waited %v for a request that does not end", took)
			}
		}
		t.Run("gRPC: "+c.what, func(t *testing.T) {
			t.Parallel()
			opts, err := BuildGRPCOpts(nil, "", "", "", "", nil)
			if err != nil {
				t.Fatal(err)
			}
			srv, request := grpc.NewServer(opts...), newSlowRequest(c.deaf)
			defer close(request.release)
			cefaspb.RegisterReplicaServer(srv, waitingReplica{request: request})
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = srv.Serve(ln) }()
			conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			go func() {
				_, _ = cefaspb.NewReplicaClient(conn).ChangePart(context.Background(), &cefaspb.ChangePartRequest{})
			}()
			<-request.began
			ctx, cancel := grace()
			defer cancel()
			began := time.Now()
			ended := StopGRPC(ctx, srv, c.late)
			check(t, request, ended, time.Since(began))
		})
		t.Run("HTTP: "+c.what, func(t *testing.T) {
			t.Parallel()
			requests, request := &Requests{}, newSlowRequest(c.deaf)
			defer close(request.release)
			srv := &http.Server{Handler: requests.HTTP(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { request.run(r.Context()) }))}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			go func() { _ = srv.Serve(ln) }()
			go func() {
				if resp, err := http.Get("http://" + ln.Addr().String()); err == nil {
					_ = resp.Body.Close()
				}
			}()
			<-request.began
			ctx, cancel := grace()
			defer cancel()
			began := time.Now()
			ended := StopHTTP(ctx, srv, requests, c.late)
			check(t, request, ended, time.Since(began))
		})
	}
}

// TestStopWithoutRequests: a server that is idle stops at once.
func TestStopWithoutRequests(t *testing.T) {
	opts, err := BuildGRPCOpts(nil, "", "", "", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	gsrv, hsrv := grpc.NewServer(opts...), &http.Server{Handler: http.NotFoundHandler()}
	for _, serve := range []func(net.Listener) error{gsrv.Serve, hsrv.Serve} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = serve(ln) }()
	}
	time.Sleep(50 * time.Millisecond) // both serve
	began := time.Now()
	if !StopHTTP(context.Background(), hsrv, &Requests{}, time.Minute) || !StopGRPC(context.Background(), gsrv, time.Minute) {
		t.Error("a server without requests says that some still run")
	}
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("the servers took %v to stop", took)
	}
}
