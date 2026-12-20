// Package writestats records optional, process-wide write timings. The units
// differ by stage (writer, proposal or store call). Timings overlap.
package writestats

import (
	"fmt"
	"time"

	metrics "github.com/hashicorp/go-metrics/compat"
	"github.com/prometheus/client_golang/prometheus"
)

// Stage identifies a fixed-cardinality histogram.
type Stage int

const (
	Lock Stage = iota
	Prepare
	Queue
	Merge
	Submit
	WAL
	Quorum
	Apply
	Replicate
)

var names = [...]string{"lock", "prepare", "queue", "merge", "submit", "wal", "quorum", "apply", "replicate"}

// Recorder is shared by all local groups. A nil recorder disables timing.
type Recorder struct {
	timers [len(names)]prometheus.Observer
}

// New registers the timers once per server registry.
func New(reg prometheus.Registerer) *Recorder {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "cefas_write_stage_seconds",
		Help:    "Write stage elapsed time. Quorum includes leader WAL. Replicate includes queue through local application.",
		Buckets: prometheus.ExponentialBuckets(0.000001, 2, 25),
	}, []string{"stage"})
	reg.MustRegister(h)
	r := new(Recorder)
	for i, name := range names {
		r.timers[i] = h.WithLabelValues(name)
	}
	return r
}

// Start avoids reading the clock when instrumentation is disabled.
func (r *Recorder) Start() time.Time {
	if r == nil {
		return time.Time{}
	}
	return time.Now()
}

// Since observes a stage that started at start.
func (r *Recorder) Since(stage Stage, start time.Time) {
	if r != nil {
		r.timers[stage].Observe(time.Since(start).Seconds())
	}
}

func raftConfig() *metrics.Config {
	cfg := metrics.DefaultConfig("")
	cfg.EnableHostname, cfg.EnableRuntimeMetrics = false, false
	cfg.TimerGranularity = time.Second
	return cfg
}

// InstallRaftTimers is called only by the executable at startup. HashiCorp
// Raft uses the process-global compat sink. Its leader commitTime runs from
// dispatch (before local persistence) to observing a majority, while fsm.apply
// measures execution of committed commands on leaders and followers.
func (r *Recorder) InstallRaftTimers() error {
	_, err := metrics.NewGlobal(raftConfig(), &raftSink{recorder: r})
	if err != nil {
		return fmt.Errorf("install Raft metrics: %w", err)
	}
	return nil
}

type raftSink struct {
	metrics.BlackholeSink
	recorder *Recorder
}

func (s *raftSink) AddSampleWithLabels(key []string, value float32, _ []metrics.Label) {
	switch {
	case len(key) == 2 && key[0] == "raft" && key[1] == "commitTime":
		s.recorder.timers[Quorum].Observe(float64(value))
	case len(key) == 3 && key[0] == "raft" && key[1] == "fsm" && key[2] == "apply":
		s.recorder.timers[Apply].Observe(float64(value))
	}
}
