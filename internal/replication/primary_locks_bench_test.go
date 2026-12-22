package replication_test

import (
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/pkg/types"
)

// BenchmarkBatchPrimaryLocksRF3 exercises the regular Pebble adapter through
// one real Raft group on loopback. Each batch approximates 500 items split
// over 12 groups. There is no client transport, CPU pinning or apply window.
func BenchmarkBatchPrimaryLocksRF3(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		name := "striped"
		if enabled {
			name = "keyed"
		}
		b.Run(name, func(b *testing.B) {
			benchmarkGroupWrites(b, enabled)
		})
	}
}

const groupBatchSize = 42

func benchmarkGroupWrites(b *testing.B, enabled bool) {
	b.Helper()
	opts := pebble.Options{KeyLocks: enabled, ChangeLogMode: pebble.ChangeLogModeStreamsOnly}
	nodes := startClusterWith(b, opts, func(cfg *replication.Config, st *pebble.DB) {
		cfg.QuorumSync, cfg.CommittedApplier = true, st
		cfg.HeartbeatMS, cfg.ElectionMS, cfg.LeaderLeaseMS = 500, 500, 250
	})
	for _, n := range nodes {
		b.Cleanup(n.close)
	}
	leader := nodes[waitLeader(b, nodes)]
	td := types.TableDescriptor{Name: "batch", KeySchema: types.KeySchema{PK: "id"}}
	payload := strings.Repeat("x", 256)
	writeGroupBatches(b, leader, td, payload)
	verifyGroupBatches(b, leader, nodes, groupValues{td, payload})
}

func writeGroupBatches(b *testing.B, leader *node, td types.TableDescriptor, payload string) {
	b.Helper()
	const writers = 64
	var wg sync.WaitGroup
	b.ResetTimer()
	for worker := range min(writers, b.N) {
		wg.Go(func() { // Each writer owns a disjoint set of batch numbers.
			ops := make([]pebble.BatchOp, groupBatchSize)
			for i := worker; i < b.N; i += writers {
				for j := range ops {
					item := types.Item{"id": sAttr(strconv.Itoa(i*groupBatchSize + j)), "payload": sAttr(payload)}
					ops[j] = pebble.BatchOp{Op: pebble.BatchOpPut, Item: item}
				}
				if err := leader.storage.BatchWriteItem(td, ops); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	b.StopTimer()
	if b.Failed() || !leader.raft.IsLeader() {
		b.Fatal("lost leader or write failed")
	}
	b.ReportMetric(float64(b.N*groupBatchSize)/b.Elapsed().Seconds(), "items/s")
}

type groupValues struct {
	table   types.TableDescriptor
	payload string
}

func verifyGroupBatches(b *testing.B, leader *node, nodes []*node, want groupValues) {
	b.Helper()
	td, payload := want.table, want.payload
	// A final marker lets each voter apply the whole measured prefix
	// before verification. Verification is outside the timed section.
	marker := types.Item{"id": sAttr("end")}
	if err := leader.storage.PutItemWith(td, marker, pebble.PutOptions{}); err != nil {
		b.Fatal(err)
	}
	for _, n := range nodes {
		waitItem(b, n, td.Name, td.KeySchema, marker, 5*time.Second)
		for i := range b.N * groupBatchSize {
			key := types.Item{"id": sAttr(strconv.Itoa(i))}
			got, err := n.storage.GetItem(td.Name, td.KeySchema, key)
			if err != nil || got["payload"].S != payload || got["id"].S != key["id"].S {
				b.Fatalf("voter %s item %d: mismatch or read failed: %v", n.id, i, err)
			}
		}
	}
}
