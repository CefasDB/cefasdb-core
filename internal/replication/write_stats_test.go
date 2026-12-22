package replication_test

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/CefasDb/cefasdb/internal/replication"
	"github.com/CefasDb/cefasdb/internal/storage/adapter/pebble"
	"github.com/CefasDb/cefasdb/internal/writestats"
	"github.com/CefasDb/cefasdb/pkg/types"
)

func TestWriteStageMetricsRF3(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("requires three local voters")
	}
	reg := prometheus.NewRegistry()
	rec := writestats.New(reg)
	opts := pebble.Options{KeyLocks: true, WriteStats: rec, ChangeLogMode: pebble.ChangeLogModeStreamsOnly}
	nodes := startClusterWith(t, opts, func(c *replication.Config, st *pebble.DB) {
		c.QuorumSync, c.ApplyWindow, c.WriteStats, c.CommittedApplier = true, 2, rec, st
		c.HeartbeatMS, c.ElectionMS, c.LeaderLeaseMS = 500, 500, 250
	})
	for _, n := range nodes {
		t.Cleanup(n.close)
	}
	db := nodes[waitLeader(t, nodes)].storage
	td := types.TableDescriptor{Name: "timed", KeySchema: types.KeySchema{PK: "id"}}
	one, two := types.Item{"id": sAttr("one")}, types.Item{"id": sAttr("two")}
	if err := db.PutItemWith(td, one, pebble.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := db.BatchWriteItem(td, []pebble.BatchOp{{Op: pebble.BatchOpPut, Item: two}}); err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		for _, key := range []types.Item{one, two} {
			waitItem(t, n, td.Name, td.KeySchema, key, 5*time.Second)
		}
	}
	checkWriterSamples(t, reg)
}

func checkWriterSamples(t *testing.T, reg *prometheus.Registry) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]uint64{}
	for _, f := range families {
		if f.GetName() == "cefas_write_stage_seconds" {
			for _, m := range f.GetMetric() {
				counts[m.GetLabel()[0].GetValue()] = m.GetHistogram().GetSampleCount()
			}
		}
	}
	for _, stage := range []string{"lock", "prepare", "queue", "merge", "submit", "replicate"} {
		if counts[stage] != 2 {
			t.Errorf("%s has %d samples, want one per write", stage, counts[stage])
		}
	}
	if counts["wal"] < 2 {
		t.Error("missing WAL timers")
	}
}
