package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func shardGroups(n uint32) map[uint32]*shardBatch {
	groups := make(map[uint32]*shardBatch, n)
	for id := range n {
		groups[id] = &shardBatch{target: routeTarget{ShardID: id}}
	}
	return groups
}

func TestSendShardsBoundsOutstandingRPCs(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{1, 2, 4, 12} {
		synctest.Test(t, func(t *testing.T) {
			checkShardLimit(t, limit)
		})
	}
}

func checkShardLimit(t *testing.T, limit int) {
	t.Helper()
	release := make(chan struct{})
	var seen [12]atomic.Int32
	var active atomic.Int32
	result := make(chan error, 1)
	go func() { // Ends once the test releases all shard calls.
		result <- sendShards(t.Context(), shardGroups(12), limit, func(_ context.Context, b *shardBatch) error {
			seen[b.target.ShardID].Add(1)
			active.Add(1)
			<-release
			active.Add(-1)
			return nil
		})
	}()
	synctest.Wait()
	n := int(active.Load())
	close(release)
	if err := <-result; err != nil || n != limit || active.Load() != 0 {
		t.Fatalf("limit %d, active %d, result %v", limit, n, err)
	}
	for id := range seen {
		if seen[id].Load() != 1 {
			t.Fatalf("shard %d was missed or retried", id)
		}
	}
}

func TestSendShardsStopsAfterFailure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		var calls atomic.Int32
		failure := errors.New("shard unavailable")
		err := sendShards(t.Context(), shardGroups(12), 2, func(ctx context.Context, _ *shardBatch) error {
			switch calls.Add(1) {
			case 1:
				<-started
				return failure
			case 2:
				close(started)
				<-ctx.Done()
			}
			return ctx.Err()
		})
		if !errors.Is(err, failure) || calls.Load() != 2 {
			t.Fatalf("expected one failing and one canceled call, got %d calls, %v", calls.Load(), err)
		}
	})
}
