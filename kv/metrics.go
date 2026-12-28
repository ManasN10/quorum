package kv

import (
	"time"

	"github.com/ManasN10/quorum/raft"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics is what a server tells Prometheus. A nil *Metrics does nothing.
type Metrics struct {
	term, leading, commit, applied, snapshot prometheus.Gauge
	leaderChanges                            prometheus.Counter
	requests                                 *prometheus.CounterVec
	commitTime, syncTime                     prometheus.Histogram

	lastLeader raft.NodeID
}

// NewMetrics registers a server's metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: "quorum_" + name, Help: help})
	}
	times := func(name, help string) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{Name: "quorum_" + name, Help: help,
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16)})
	}
	m := &Metrics{
		term:          gauge("term", "Current term."),
		leading:       gauge("is_leader", "1 if this server leads."),
		commit:        gauge("commit_index", "Last committed entry."),
		applied:       gauge("applied_index", "Last applied entry."),
		snapshot:      gauge("snapshot_index", "Last entry covered by a snapshot."),
		leaderChanges: prometheus.NewCounter(prometheus.CounterOpts{Name: "quorum_leader_changes_total", Help: "Times this server saw a new leader."}),
		requests:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "quorum_requests_total", Help: "Client requests by outcome."}, []string{"outcome"}),
		commitTime:    times("commit_seconds", "Time from receiving a client request to answering it on the leader."),
		syncTime:      times("disk_sync_seconds", "Time to sync the log to disk."),
	}
	reg.MustRegister(m.term, m.leading, m.commit, m.applied, m.snapshot, m.leaderChanges, m.requests, m.commitTime, m.syncTime)
	return m
}

func (m *Metrics) state(st raft.Status, applied uint64) {
	if m == nil {
		return
	}
	m.term.Set(float64(st.Term))
	m.commit.Set(float64(st.Commit))
	m.applied.Set(float64(applied))
	m.snapshot.Set(float64(st.SnapIndex))
	m.leading.Set(0)
	if st.State == raft.Leader {
		m.leading.Set(1)
	}
	if st.Leader != raft.None && st.Leader != m.lastLeader {
		m.lastLeader = st.Leader
		m.leaderChanges.Inc()
	}
}

func (m *Metrics) replied(s Status, d time.Duration) {
	if m == nil {
		return
	}
	m.requests.WithLabelValues([...]string{"unknown", "ok", "not_leader", "retry", "outdated"}[s]).Inc()
	if s == StatusOK {
		m.commitTime.Observe(d.Seconds())
	}
}

func (m *Metrics) synced(d time.Duration) {
	if m != nil && d > 20*time.Microsecond { // less means there was nothing to write
		m.syncTime.Observe(d.Seconds())
	}
}
