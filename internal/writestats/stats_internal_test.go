package writestats

import (
	"testing"
	"time"

	metrics "github.com/hashicorp/go-metrics/compat"
	"github.com/prometheus/client_golang/prometheus"
)

func TestDisabled(t *testing.T) {
	t.Parallel()
	var r *Recorder
	start := r.Start()
	if !start.IsZero() {
		t.Fatal("disabled recorder read the clock")
	}
	r.Since(Prepare, start)
}

func TestRaftSink(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	r := New(reg)
	sink := &raftSink{recorder: r}
	// Use a local client so this test never replaces another test's sink.
	cfg := raftConfig()
	client, err := metrics.New(cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	const raftKey = "raft"
	client.MeasureSince([]string{raftKey, "commitTime"}, time.Now().Add(-time.Second))
	client.MeasureSince([]string{raftKey, "fsm", "apply"}, time.Now().Add(-time.Second))
	for _, key := range [][]string{nil, {raftKey}, {"unrelated", "commitTime"}, {raftKey, "fsm", "enqueue"}} {
		sink.AddSampleWithLabels(key, 5, nil)
	}
	checkTimers(t, reg)
}

func checkTimers(t *testing.T, reg *prometheus.Registry) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	if len(families) != 1 || len(families[0].GetMetric()) != len(names) {
		t.Fatal("unexpected number of time series")
	}
	want := map[string]uint64{"quorum": 1, "apply": 1}
	for _, m := range families[0].GetMetric() {
		stage := m.GetLabel()[0].GetValue()
		h := m.GetHistogram()
		if h.GetSampleCount() != want[stage] {
			t.Fatalf("unexpected %s sample count: %v", stage, h)
		}
		if want[stage] > 0 && (h.GetSampleSum() < 1 || h.GetSampleSum() > 3) {
			t.Fatalf("unexpected %s time unit: %v", stage, h)
		}
	}
}
