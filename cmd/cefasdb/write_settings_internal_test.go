package main

import (
	"testing"

	"github.com/CefasDb/cefasdb/internal/config"
)

func TestValidateWriteSettings(t *testing.T) {
	t.Parallel()
	standalone := config.Defaults()
	single := standalone
	single.Raft.Bind = "127.0.0.1:7000"
	multi := standalone
	multi.Cluster.Shards = 12
	multi.Cluster.Peers = map[string]string{"n1": "127.0.0.1:7000"}
	withoutMetrics := multi
	withoutMetrics.Metrics.Enabled = false
	localShards := single
	localShards.Cluster.Shards = 12
	localShards.Cluster.Peers = nil
	for _, tc := range []struct {
		name                 string
		cfg                  config.Config
		width                int
		sync, timings, valid bool
	}{
		{"default", standalone, 1, false, false, true},
		{"standalone quorum", standalone, 1, true, false, false},
		{"no voters", localShards, 1, true, false, false},
		{"single group", single, 2, true, true, true},
		{"multiple groups", multi, 4, true, true, true},
		{"unsynced", multi, 2, false, true, false},
		{"no registry", withoutMetrics, 1, true, true, false},
		{"zero", multi, 0, true, false, false},
		{"oversized", multi, 5, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateWriteSettings(tc.cfg, tc.width, tc.sync, tc.timings)
			if (err == nil) != tc.valid {
				t.Fatalf("want valid=%t, got err=%v", tc.valid, err)
			}
		})
	}
}
