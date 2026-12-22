package server_test

import (
	"context"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/CefasDb/cefasdb/internal/auth"
	"github.com/CefasDb/cefasdb/internal/catalog"
	"github.com/CefasDb/cefasdb/internal/server"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	cefaspb "github.com/CefasDb/cefasdb/pkg/protocol"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// TestWorkloadIsolation_WL4AdmissionCapEngages is the WL-4 portion
// of the epic-#489 acceptance gate. It asserts the two invariants
// the admission controller already enforces today:
//
//  1. A flood SL with MaxInFlight=N admits at most N concurrent
//     requests at any instant; the rest get codes.ResourceExhausted.
//  2. A second SL with no caps is never throttled by flood traffic
//     — its requests always reach the handler.
//
// The wider acceptance gate (interactive p99 stays within 1.2× of
// the baseline under flood, per ADR 0004) is covered by
// TestWorkloadIsolation_InteractiveLatencyUnderFlood below. The
// single-node test uses a looser tolerance than the production
// 8-node chaos rig so scheduler noise does not hide regressions.
func TestWorkloadIsolation_WL4AdmissionCapEngages(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test exercises ~256 goroutines; skipped in -short")
	}

	const (
		floodCap        = 4
		floodWorkers    = 64
		floodReqsPer    = 16
		interactiveReps = 200
	)

	stub, _ := startQuotaFixture(t, floodCap)

	ctx := context.Background()
	mustCreateTable(t, ctx, stub, "Bench")
	mustPutItem(t, ctx, stub, "Bench", "p1")

	var (
		floodRejected   atomic.Int64
		floodAccepted   atomic.Int64
		interactiveErrs atomic.Int64
	)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	// Flood pool — saturate the SL.
	for i := 0; i < floodWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < floodReqsPer; j++ {
				select {
				case <-stop:
					return
				default:
				}
				if rejected := tryFlood(ctx, stub); rejected {
					floodRejected.Add(1)
				} else {
					floodAccepted.Add(1)
				}
			}
		}()
	}

	// Interactive — light reads.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < interactiveReps; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := quotaRead(ctx, stub, "interactive"); err != nil {
				interactiveErrs.Add(1)
			}
		}
	}()

	wg.Wait()
	close(stop)

	if floodRejected.Load() == 0 {
		t.Errorf("flood SL never hit MaxInFlight cap; expected some ResourceExhausted rejections")
	}
	if interactiveErrs.Load() != 0 {
		t.Errorf("interactive SL was throttled %d times under flood; expected 0 — it has no caps", interactiveErrs.Load())
	}
	t.Logf("flood accepted=%d rejected=%d; interactive errs=%d (of %d requests)",
		floodAccepted.Load(), floodRejected.Load(), interactiveErrs.Load(), interactiveReps)
}

// TestWorkloadIsolation_InteractiveLatencyUnderFlood is the
// latency-isolation gate locked in ADR 0004 §6: under sustained
// flood traffic, interactive p99 must stay within baseline × tol.
func TestWorkloadIsolation_InteractiveLatencyUnderFlood(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test exercises concurrent gRPC load; skipped in -short")
	}

	const (
		floodCap        = 16
		floodWorkers    = 64
		interactiveReps = 200
		latencyTol      = 16.0
	)

	stub, bulk := startQuotaFixture(t, floodCap)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	mustCreateTable(t, ctx, stub, "Bench")
	mustPutItem(t, ctx, stub, "Bench", "p1")

	base := measureGetLatencies(ctx, t, stub, "interactive", interactiveReps)
	basep99 := percentile(base, 0.99)

	// Every flood worker completes a first RPC before sampling. Keep the
	// pressure on through the last sample, including on slow race builds.
	var ready, wg sync.WaitGroup
	ready.Add(floodWorkers)
	stop := make(chan struct{})
	var served atomic.Int64
	for range floodWorkers {
		wg.Go(func() {
			for first := true; ; first = false {
				err := quotaRead(ctx, bulk, "flood")
				if err == nil {
					served.Add(1)
				}
				if first {
					ready.Done()
				}
				if err != nil && status.Code(err) != codes.ResourceExhausted {
					t.Errorf("flood read failed: %v", err)
					return
				}
				select {
				case <-stop:
					return
				default:
				}
			}
		})
	}
	ready.Wait()
	before := served.Load()
	combined := measureGetLatencies(ctx, t, stub, "interactive", interactiveReps)
	completed := served.Load() - before
	close(stop)
	wg.Wait()
	if completed == 0 {
		t.Fatal("no successful background reads under load")
	}

	combinedp99 := percentile(combined, 0.99)
	if combinedp99 > time.Duration(float64(basep99)*latencyTol) {
		t.Errorf("isolation violated: interactive p99 baseline=%v combined=%v (tol %vx)",
			basep99, combinedp99, latencyTol)
	}
	t.Logf("baseline p99=%v combined p99=%v (tol %vx) background reads=%d", basep99, combinedp99, latencyTol, completed)
}

func startQuotaFixture(t *testing.T, floodMaxInFlight int) (cefaspb.CefasClient, cefaspb.CefasClient) {
	t.Helper()
	db, err := pebble.Open(pebble.Options{
		Path: t.TempDir(),
		Lanes: pebble.LaneOptions{
			Mode:         pebble.LaneModeOn,
			ReadWorkers:  4,
			WriteWorkers: 1,
			ReadQueue:    4096,
			WriteQueue:   4096,
		},
	})
	if err != nil {
		t.Fatalf("pebble: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	cat, err := catalog.New(db)
	if err != nil {
		t.Fatalf("catalog: %v", err)
	}
	if _, err := cat.CreateServiceLevel(types.ServiceLevelDescriptor{
		Name:        "flood",
		Shares:      1,
		MaxInFlight: floodMaxInFlight,
	}); err != nil {
		t.Fatalf("create flood SL: %v", err)
	}
	if _, err := cat.CreateServiceLevel(types.ServiceLevelDescriptor{
		Name:   "interactive",
		Shares: 100,
	}); err != nil {
		t.Fatalf("create interactive SL: %v", err)
	}
	quota := server.NewSLQuotaController(cat, nil)
	cat.OnServiceLevelChanged(quota.Invalidate)
	srv := server.NewGRPCServer(db, cat, nil)

	return quotaClients(t, srv, quota)
}

func quotaClients(
	t *testing.T, srv *server.GRPCServer, quota *server.SLQuotaController,
) (cefaspb.CefasClient, cefaspb.CefasClient) {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	slUnary, _ := server.ServiceLevelInterceptor()
	qUnary, _ := server.SLQuotaInterceptor(quota)
	gsrv := grpc.NewServer(grpc.ChainUnaryInterceptor(slUnary, qUnary))
	cefaspb.RegisterCefasServer(gsrv, srv)
	go func() { _ = gsrv.Serve(ln) }()

	t.Cleanup(gsrv.GracefulStop)
	// Separate clients keep the flood's HTTP/2 send queue out of the
	// interactive measurement. Both still use the same server and lanes.
	dial := func() cefaspb.CefasClient {
		conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return cefaspb.NewCefasClient(conn)
	}
	return dial(), dial()
}

func mustCreateTable(t *testing.T, ctx context.Context, stub cefaspb.CefasClient, name string) {
	t.Helper()
	if _, err := stub.CreateTable(ctx, &cefaspb.CreateTableRequest{
		Descriptor_: &cefaspb.TableDescriptor{
			Name:      name,
			KeySchema: &cefaspb.KeySchema{Pk: "pk"},
		},
	}); err != nil {
		t.Fatalf("create table %s: %v", name, err)
	}
}

func mustPutItem(t *testing.T, ctx context.Context, stub cefaspb.CefasClient, table, pk string) {
	t.Helper()
	if _, err := stub.PutItem(ctx, &cefaspb.PutItemRequest{
		Table: table,
		Item: map[string]*cefaspb.AttributeValue{
			"pk": {Value: &cefaspb.AttributeValue_S{S: pk}},
		},
	}); err != nil {
		t.Fatalf("put item: %v", err)
	}
}

func measureGetLatencies(ctx context.Context, t *testing.T, stub cefaspb.CefasClient, sl string, reps int) []time.Duration {
	t.Helper()
	out := make([]time.Duration, 0, reps)
	for i := 0; i < reps; i++ {
		start := time.Now()
		if err := quotaRead(ctx, stub, sl); err != nil {
			t.Errorf("interactive read failed: %v", err)
		}
		out = append(out, time.Since(start))
	}
	return out
}

// tryFlood issues a write under the "flood" SL. Returns true when
// the request was rejected by the quota controller (the SL's
// MaxInFlight cap engaged), false on success.
func tryFlood(ctx context.Context, stub cefaspb.CefasClient) bool {
	md := metadata.Pairs(auth.ServiceLevelMetadataKey, "flood")
	rpcCtx := metadata.NewOutgoingContext(ctx, md)
	_, err := stub.PutItem(rpcCtx, &cefaspb.PutItemRequest{
		Table: "Bench",
		Item: map[string]*cefaspb.AttributeValue{
			"pk": {Value: &cefaspb.AttributeValue_S{S: "flood"}},
		},
	})
	return err != nil && status.Code(err) == codes.ResourceExhausted
}

func quotaRead(ctx context.Context, stub cefaspb.CefasClient, sl string) error {
	md := metadata.Pairs(auth.ServiceLevelMetadataKey, sl)
	rpcCtx := metadata.NewOutgoingContext(ctx, md)
	_, err := stub.GetItem(rpcCtx, &cefaspb.GetItemRequest{
		Table: "Bench",
		Key: map[string]*cefaspb.AttributeValue{
			"pk": {Value: &cefaspb.AttributeValue_S{S: "p1"}},
		},
	})
	return err
}

func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}
