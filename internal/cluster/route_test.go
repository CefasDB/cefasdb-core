package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/placement"
	"github.com/CefasDb/cefasdb/internal/routing"
	"github.com/CefasDb/cefasdb/internal/storage"
	pebble "github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
)

// placedView is what a node has under a placement, without the stores.
func placedView(t *testing.T, cat placement.PlacementCatalog, selfID string) *view {
	t.Helper()
	router, err := routing.NewRouterFromCatalog(cat)
	if err != nil {
		t.Fatal(err)
	}
	v := &view{cat: cat, router: router}
	for _, meta := range cat.Shards {
		v.shards = append(v.shards, shardFromPlacement(meta, selfID))
	}
	return v
}

// TestEveryPartitionIsInOnePart checks that the reads of many partitions and those
// of one agree on which shard has each partition, for every state that a shard can
// be in.
func TestEveryPartitionIsInOnePart(t *testing.T) {
	quarter := uint64(1) << 62
	tokenRange := func(change func(*placement.PlacementCatalog)) placement.PlacementCatalog {
		cat := placement.DefaultPlacement(3, "n1", nil, nil, placement.NodeCapacity{}, placement.PlacementStrategyTokenRange)
		if change != nil {
			change(&cat)
		}
		return cat
	}
	split := func(cat *placement.PlacementCatalog) {
		plan, err := placement.BuildPlacementPlan(*cat, placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: 1})
		if err != nil {
			t.Fatal(err)
		}
		*cat = plan.After
	}
	cases := map[string]placement.PlacementCatalog{
		"token ranges":   tokenRange(nil),
		"one shard":      placement.DefaultPlacement(1, "n1", nil, nil, placement.NodeCapacity{}, placement.PlacementStrategyTokenRange),
		"modulo":         placement.DefaultPlacement(5, "n1", nil, nil, placement.NodeCapacity{}, placement.PlacementStrategyLegacyModulo),
		"during a split": tokenRange(split),
		"after a split that was given up": tokenRange(func(cat *placement.PlacementCatalog) {
			split(cat)
			cat.Shards[1].State = placement.ShardStateActive
			cat.Shards[3].State, cat.Shards[3].Ranges = placement.ShardStateDecommissioned, nil
		}),
		"ranges in pieces": tokenRange(func(cat *placement.PlacementCatalog) {
			cat.Shards[0].Ranges = []placement.TokenRange{{Start: 0, End: quarter}, {Start: 2 * quarter, End: 3 * quarter}}
			cat.Shards[1].Ranges = []placement.TokenRange{{Start: quarter, End: 2 * quarter}}
			cat.Shards[2].Ranges = []placement.TokenRange{{Start: 3 * quarter}}
		}),
		"one range over the end": tokenRange(func(cat *placement.PlacementCatalog) {
			cat.Shards[0].Ranges = []placement.TokenRange{{Start: 3 * quarter, End: quarter}}
			cat.Shards[1].Ranges = []placement.TokenRange{{Start: quarter, End: 2 * quarter}}
			cat.Shards[2].Ranges = []placement.TokenRange{{Start: 2 * quarter, End: 3 * quarter}}
		}),
	}
	for name, cat := range cases {
		t.Run(name, func(t *testing.T) {
			v := placedView(t, cat, "n1")
			rng := rand.New(rand.NewPCG(1, 2))
			for round := range 50 {
				wanted := []placement.TokenRange{{}}
				if round > 0 {
					wanted = []placement.TokenRange{{Start: rng.Uint64(), End: rng.Uint64()}}
				}
				parts, err := v.parts(wanted)
				if err != nil {
					t.Fatal(err)
				}
				for i := range 200 {
					token := rng.Uint64()
					if edge := cat.Shards[i%len(cat.Shards)].Ranges; i < 20 && len(edge) > 0 {
						token = edge[0].Start - uint64(i%3)
					}
					owner, err := v.owner(token)
					if err != nil {
						t.Fatal(err)
					}
					var in []uint32
					for _, p := range parts {
						if p.Has(token) {
							in = append(in, p.shard.ID)
						}
					}
					want := []uint32{owner.ID}
					if cat.Strategy == placement.PlacementStrategyTokenRange && !wanted[0].Contains(token) {
						want = nil
					}
					if !slices.Equal(in, want) {
						t.Fatalf("token %d is in the parts of the shards %v of the ranges %v, want %v", token, in, wanted, want)
					}
				}
			}
		})
	}

	// A modulo placement sends keys to every shard, whatever its state.
	cat := placement.DefaultPlacement(3, "n1", nil, nil, placement.NodeCapacity{}, placement.PlacementStrategyLegacyModulo)
	cat.Shards[1].State = placement.ShardStateDraining
	if parts, err := placedView(t, cat, "n1").parts([]placement.TokenRange{{}}); err == nil {
		t.Errorf("a modulo placement with a shard out of service has %d parts, want an error", len(parts))
	}
}

// TestRouteNeedsAReplica routes on the nodes of a cluster where each shard has a
// replica on some of them.
func TestRouteNeedsAReplica(t *testing.T) {
	ctx := context.Background()
	peers := map[string]string{"n1": "127.0.0.1:9101", "n2": "127.0.0.1:9102", "n3": "127.0.0.1:9103", "n4": "127.0.0.1:9104"}
	cat := placement.DefaultPlacementWithReplicationFactor(4, "n1", peers, nil, placement.NodeCapacity{}, placement.PlacementStrategyTokenRange, 2)
	for node := range peers {
		m := newManager(Config{SelfID: node}, "")
		v := placedView(t, cat, node)
		for _, sh := range v.shards {
			if sh.IsLocalVoter {
				sh.Storage = new(pebble.DB)
			}
		}
		m.now.Store(v)
		seen := map[bool]int{}
		for i := range 200 {
			pk := []byte(fmt.Sprintf("k-%d", i))
			owner, err := v.owner(storage.TokenForPK(pk))
			if err != nil {
				t.Fatal(err)
			}
			var ran *Shard
			err = m.Route(ctx, pk, func(sh *Shard) error { ran = sh; return nil })
			local := slices.Contains(owner.Voters, node)
			seen[local]++
			if local {
				if err != nil || ran != owner {
					t.Fatalf("%s: key %s ran on %v, error %v, want shard %d", node, pk, ran, err, owner.ID)
				}
				continue
			}
			var missing *NoLocalReplicaError
			if !errors.As(err, &missing) || missing.ShardID != owner.ID || !slices.Equal(missing.Voters, owner.Voters) || ran != nil {
				t.Fatalf("%s: key %s of shard %d ran on %v, error %v", node, pk, owner.ID, ran, err)
			}
			if err := m.RouteEach(ctx, [][]byte{pk}, func(sh *Shard, _ []int) error { return m.Local(sh) }); !errors.Is(err, ErrNoLocalReplica) {
				t.Fatalf("%s: RouteEach of key %s: error %v", node, pk, err)
			}
		}
		if seen[true] == 0 || seen[false] == 0 {
			t.Fatalf("%s has %d of the keys, and lacks %d", node, seen[true], seen[false])
		}
	}
}

// openShards opens a manager of some shards on one node, without raft.
func openShards(t *testing.T, shards int) *Manager {
	t.Helper()
	m, err := Open(context.Background(), Config{Root: t.TempDir(), Shards: shards, SelfID: "n1", LogOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// afterSplit returns the placement after a split of a shard that nobody has done.
func afterSplit(t *testing.T, m *Manager, shard uint32) placement.PlacementCatalog {
	t.Helper()
	plan, err := m.PlanPlacement(placement.PlacementPlanRequest{Operation: placement.PlacementOperationSplit, ShardID: shard})
	if err != nil {
		t.Fatal(err)
	}
	child := uint32(len(plan.After.Shards) - 1)
	_, _, _, _, left, err := validateFinalizeSplit(plan.After, SplitFinalizeRequest{ParentShardID: shard, ChildShardID: child})
	if err != nil {
		t.Fatal(err)
	}
	after := placement.NextCatalog(plan.After)
	after.Shards[shard].Ranges = []placement.TokenRange{left}
	after.Shards[shard].State, after.Shards[child].State = placement.ShardStateActive, placement.ShardStateActive
	return after
}

func pkOf(t *testing.T, rng placement.TokenRange, n int) []byte {
	t.Helper()
	for i := 0; ; i++ {
		pk := []byte(fmt.Sprintf("pk-%d", i))
		if rng.Contains(storage.TokenForPK(pk)) {
			if n == 0 {
				return pk
			}
			n--
		}
	}
}

func movedTo(t *testing.T, shard uint32, cat placement.PlacementCatalog) error {
	t.Helper()
	record, err := pebble.NewOwnership(shard, cat)
	if err != nil {
		t.Fatal(err)
	}
	return &pebble.NotOwnerError{Ownership: record}
}

// TestRouteAgain fails an operation in each way that a move of its partition can,
// and in others.
func TestRouteAgain(t *testing.T) {
	ctx := context.Background()
	t.Run("the partition is on another shard", func(t *testing.T) {
		m := openShards(t, 2)
		after := afterSplit(t, m, 1)
		pk := pkOf(t, after.Shards[2].Ranges[0], 0)
		var ran []uint32
		err := m.Route(ctx, pk, func(sh *Shard) error {
			ran = append(ran, sh.ID)
			if sh.ID == 1 {
				return fmt.Errorf("put: %w", movedTo(t, 1, after))
			}
			return nil
		})
		if err != nil || !slices.Equal(ran, []uint32{1, 2}) {
			t.Fatalf("ran on the shards %v, error %v, want 1 and then 2", ran, err)
		}
		if got := m.RoutingEpoch(); got != after.Epoch {
			t.Fatalf("the node uses epoch %d, want that of the record, %d", got, after.Epoch)
		}
	})
	t.Run("an older record", func(t *testing.T) {
		m := openShards(t, 2)
		m.routeWait = 50 * time.Millisecond
		old := m.Placement()
		if err := m.follow(afterSplit(t, m, 1)); err != nil {
			t.Fatal(err)
		}
		epoch := m.RoutingEpoch()
		err := m.Route(ctx, []byte("k"), func(*Shard) error { return movedTo(t, 1, old) })
		if !errors.Is(err, pebble.ErrNotOwner) || m.RoutingEpoch() != epoch {
			t.Fatalf("error %v, epoch %d, want ErrNotOwner and epoch %d", err, m.RoutingEpoch(), epoch)
		}
	})
	t.Run("the partition is moving", func(t *testing.T) {
		m := openShards(t, 2)
		done := make(chan struct{})
		time.AfterFunc(150*time.Millisecond, func() { close(done) })
		runs := 0
		start := time.Now()
		err := m.Route(ctx, []byte("k"), func(*Shard) error {
			runs++
			select {
			case <-done:
				return nil
			default:
				return &pebble.RangeBusyError{Done: done}
			}
		})
		if err != nil || runs != 2 || time.Since(start) < 100*time.Millisecond {
			t.Fatalf("%d runs in %v, error %v, want a second one once the move ends", runs, time.Since(start), err)
		}
	})
	for _, cause := range []error{pebble.ErrLoading, ErrReplicaBehind} {
		t.Run(cause.Error(), func(t *testing.T) {
			m := openShards(t, 2)
			runs := 0
			err := m.Route(ctx, []byte("k"), func(*Shard) error {
				if runs++; runs < 5 {
					return fmt.Errorf("get: %w", cause)
				}
				return nil
			})
			if err != nil || runs != 5 {
				t.Fatalf("%d runs, error %v, want success in run 5", runs, err)
			}

			m.routeWait = 100 * time.Millisecond
			start := time.Now()
			if err := m.Route(ctx, []byte("k"), func(*Shard) error { return cause }); !errors.Is(err, cause) || !Moving(err) {
				t.Errorf("it never succeeds: error %v", err)
			}
			if waited := time.Since(start); waited < m.routeWait || waited > 20*m.routeWait {
				t.Errorf("it never succeeds: gave up after %v, want %v", waited, m.routeWait)
			}

			m.routeWait = time.Minute
			short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer cancel()
			if err := m.Route(short, []byte("k"), func(*Shard) error { return cause }); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("the client gives up: error %v", err)
			}
		})
	}
	t.Run("another error", func(t *testing.T) {
		m := openShards(t, 2)
		boom, runs := errors.New("boom"), 0
		if err := m.Route(ctx, []byte("k"), func(*Shard) error { runs++; return boom }); err != boom || runs != 1 {
			t.Fatalf("%d runs, error %v, want one run and its error", runs, err)
		}
	})
	t.Run("a replica behind its shard", func(t *testing.T) {
		m := openShards(t, 2)
		m.routeWait = 50 * time.Millisecond
		after := afterSplit(t, m, 1)
		after.Shards[2].Fence = after.Epoch
		if err := m.follow(after); err != nil {
			t.Fatal(err)
		}
		child, _ := m.Shard(2)
		pk, ran := pkOf(t, child.Ranges[0], 0), false
		do := func(*Shard) error { ran = true; return nil }
		if err := m.Route(ctx, pk, do); !errors.Is(err, ErrReplicaBehind) || ran {
			t.Fatalf("without the record: ran = %v, error %v", ran, err)
		}
		err := m.EachPart(ctx, false, func(_ context.Context, sh *Shard, _ pebble.Part) error {
			if sh.ID == 2 {
				t.Error("EachPart reads the replica without its record")
			}
			return nil
		})
		if !errors.Is(err, ErrReplicaBehind) {
			t.Fatalf("EachPart without the record: error %v", err)
		}
		record, err := pebble.NewOwnership(2, after)
		if err != nil {
			t.Fatal(err)
		}
		if err := child.Storage.SetOwnership(record, 0); err != nil {
			t.Fatal(err)
		}
		if err := m.Route(ctx, pk, do); err != nil || !ran {
			t.Fatalf("with the record: ran = %v, error %v", ran, err)
		}
	})
}

// TestRouteEachAgain runs again only the partitions that moved.
func TestRouteEachAgain(t *testing.T) {
	ctx := context.Background()
	m := openShards(t, 2)
	after := afterSplit(t, m, 1)
	var pks [][]byte
	for i := range 60 {
		pks = append(pks, []byte(fmt.Sprintf("pk-%d", i)))
	}
	wantShard := func(cat placement.PlacementCatalog, i int) uint32 {
		owner, err := placedView(t, cat, "n1").owner(storage.TokenForPK(pks[i]))
		if err != nil {
			t.Fatal(err)
		}
		return owner.ID
	}
	var mu sync.Mutex
	done := make([]int, len(pks))
	var runs [][2]int // shard, partitions
	err := m.RouteEach(ctx, pks, func(sh *Shard, of []int) error {
		mu.Lock()
		defer mu.Unlock()
		runs = append(runs, [2]int{int(sh.ID), len(of)})
		if sh.ID == 1 && sh.Epoch < after.Epoch && len(sh.Ranges) == 1 && sh.Ranges[0] != after.Shards[1].Ranges[0] {
			return movedTo(t, 1, after)
		}
		if !slices.IsSorted(of) {
			t.Errorf("shard %d gets the positions %v", sh.ID, of)
		}
		for _, i := range of {
			done[i]++
			if want := wantShard(after, i); sh.ID != want {
				t.Errorf("partition %d ran on shard %d, want %d", i, sh.ID, want)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, n := range done {
		if n != 1 {
			t.Errorf("partition %d ran %d times", i, n)
		}
	}
	if len(runs) != 4 {
		t.Errorf("runs (shard, partitions) %v, want one of shard 0, the failed one of shard 1, and one of each half of it", runs)
	}

	// The error of one shard comes after the calls of the others have ended.
	boom := errors.New("boom")
	var ended atomic.Int32
	err = m.RouteEach(ctx, pks, func(sh *Shard, _ []int) error {
		if sh.ID == 0 {
			return boom
		}
		time.Sleep(50 * time.Millisecond)
		ended.Add(1)
		return nil
	})
	if err != boom || ended.Load() != 2 {
		t.Errorf("error %v after %d other shards, want %v after 2", err, ended.Load(), boom)
	}
	if err := m.RouteEach(ctx, nil, func(*Shard, []int) error { return boom }); err != nil {
		t.Errorf("without partitions: error %v", err)
	}
}

// TestEachPartAgain reads again only the partitions that a failed read lacks, from
// wherever they are then.
func TestEachPartAgain(t *testing.T) {
	ctx := context.Background()
	for _, parallel := range []bool{false, true} {
		m := openShards(t, 3)
		after := afterSplit(t, m, 1)
		var mu sync.Mutex
		var read []placement.TokenRange
		failed := 0
		err := m.EachPart(ctx, parallel, func(_ context.Context, sh *Shard, part pebble.Part) error {
			mu.Lock()
			defer mu.Unlock()
			if sh.ID == 1 && part.Ranges[0] != after.Shards[1].Ranges[0] {
				failed++
				return movedTo(t, 1, after)
			}
			for _, r := range part.Ranges {
				if !slices.Contains(after.Shards[sh.ID].Ranges, r) {
					t.Errorf("shard %d reads the range %v, want one of %v", sh.ID, r, after.Shards[sh.ID].Ranges)
				}
				read = append(read, r)
			}
			return nil
		})
		if err != nil || failed != 1 {
			t.Fatalf("parallel = %v: %d failed reads, error %v", parallel, failed, err)
		}
		var want []placement.TokenRange
		for _, sh := range after.Shards {
			want = append(want, sh.Ranges...)
		}
		byStart := func(a, b placement.TokenRange) int { return int(a.Start>>32) - int(b.Start>>32) }
		slices.SortFunc(read, byStart)
		slices.SortFunc(want, byStart)
		if !slices.Equal(read, want) {
			t.Errorf("parallel = %v: read the ranges %v, want each of %v once", parallel, read, want)
		}

		boom := errors.New("boom")
		canceled := 0
		err = m.EachPart(ctx, parallel, func(ctx context.Context, sh *Shard, _ pebble.Part) error {
			if sh.ID == 0 {
				return boom
			}
			select {
			case <-ctx.Done():
				mu.Lock()
				defer mu.Unlock()
				canceled++
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return errors.New("not canceled")
			}
		})
		wantCanceled := 0
		if parallel {
			wantCanceled = 3
		}
		if err != boom || canceled != wantCanceled {
			t.Errorf("parallel = %v: error %v, %d other reads canceled, want %v and %d", parallel, err, canceled, boom, wantCanceled)
		}
	}

	// Under a modulo placement a part has no ranges to route again.
	path := t.TempDir() + "/placement.json"
	cat := placement.DefaultPlacement(3, "n1", nil, nil, placement.NodeCapacity{}, placement.PlacementStrategyLegacyModulo)
	if err := placement.SavePlacementFile(path, cat); err != nil {
		t.Fatal(err)
	}
	m, err := Open(ctx, Config{Root: t.TempDir(), Shards: 3, SelfID: "n1", PlacementPath: path, LogOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	runs := map[uint32]int{}
	err = m.EachPart(ctx, false, func(_ context.Context, sh *Shard, _ pebble.Part) error {
		if runs[sh.ID]++; sh.ID == 1 && runs[1] < 3 {
			return pebble.ErrLoading
		}
		return nil
	})
	if err != nil || runs[0] != 1 || runs[1] != 3 || runs[2] != 1 {
		t.Errorf("modulo: runs per shard %v, error %v", runs, err)
	}
	// If one of them stays away for too long, the read fails. The others are not read again.
	m.routeWait = 20 * time.Millisecond
	for _, parallel := range []bool{false, true} {
		var mu sync.Mutex
		read, start := map[uint32]int{}, time.Now()
		err := m.EachPart(ctx, parallel, func(_ context.Context, sh *Shard, _ pebble.Part) error {
			if sh.ID == 1 && time.Since(start) < 2*m.routeWait {
				return pebble.ErrLoading
			}
			mu.Lock()
			defer mu.Unlock()
			read[sh.ID]++
			return nil
		})
		if !errors.Is(err, pebble.ErrLoading) || read[0] != 1 || read[1] != 0 || read[2] > 1 {
			t.Errorf("modulo, parallel = %v: read the shards %v, error %v, want %v", parallel, read, err, pebble.ErrLoading)
		}
	}
}

// TestFollow switches between placements while requests route.
func TestFollow(t *testing.T) {
	m := openShards(t, 2)
	var opened []uint32
	m.OnOpen(func(sh *Shard) {
		if _, ok := m.Shard(sh.ID); ok != (sh.ID < 2) {
			t.Errorf("shard %d serves requests before OnOpen gets it", sh.ID)
		}
		opened = append(opened, sh.ID)
	})
	before := m.now.Load()

	old := m.Placement()
	next := placement.NextCatalog(old)
	next.Epoch = old.Epoch // the same epoch, or an older one, changes nothing
	if err := m.follow(next); err != nil || m.now.Load() != before {
		t.Fatalf("followed a placement that is not newer, error %v", err)
	}
	after := afterSplit(t, m, 1)
	if err := m.follow(after); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(opened, []uint32{0, 1, 2}) {
		t.Errorf("OnOpen got the shards %v, want each once", opened)
	}
	now := m.now.Load()
	for i, sh := range before.shards {
		if now.shards[i] == sh || now.shards[i].Storage != sh.Storage {
			t.Errorf("shard %d: want a new handle of the same store", i)
		}
	}
	if len(before.shards) != 2 || before.shards[1].Ranges[0] == now.shards[1].Ranges[0] {
		t.Error("the old view changed")
	}

	fewer := placement.NextCatalog(after)
	fewer.Shards = fewer.Shards[:2]
	fewer.Shards[1].Ranges = old.Shards[1].Ranges
	if err := m.follow(fewer); err == nil || m.now.Load() != now {
		t.Errorf("followed a placement without an open shard, error %v", err)
	}

	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.follow(placement.NextCatalog(after)); !errors.Is(err, errClosed) {
		t.Errorf("follow after Close: error %v", err)
	}
}

// TestFollowOpensAllShardsOrNone breaks the directory of one of two new shards.
func TestFollowOpensAllShardsOrNone(t *testing.T) {
	m := openShards(t, 2)
	m.cfg.Shards = 2
	after := afterSplit(t, m, 1)
	extra := after.Shards[2]
	extra.ID, extra.State, extra.Ranges = 3, placement.ShardStateDecommissioned, nil
	after.Shards = append(after.Shards, extra)
	blockShardDir(t, m, 3)
	before := m.now.Load()
	if err := m.follow(after); err == nil || !strings.Contains(err.Error(), "open shard 3") {
		t.Fatalf("error %v, want that of shard 3", err)
	}
	if m.now.Load() != before {
		t.Fatal("the view changed")
	}
	unblockShardDir(t, m, 3)
	if err := m.follow(after); err != nil { // the store of shard 2 was closed again
		t.Fatal(err)
	}
	if sh, _ := m.Shard(2); sh.Storage == nil {
		t.Fatal("shard 2 is not open")
	}
}

func shardDirOf(m *Manager, id uint32) string {
	return filepath.Join(m.cfg.Root, "shards", fmt.Sprint(id))
}

func blockShardDir(t *testing.T, m *Manager, id uint32) {
	t.Helper()
	if err := os.WriteFile(shardDirOf(m, id), nil, 0o600); err != nil {
		t.Fatal(err)
	}
}

func unblockShardDir(t *testing.T, m *Manager, id uint32) {
	t.Helper()
	if err := os.Remove(shardDirOf(m, id)); err != nil {
		t.Fatal(err)
	}
}
