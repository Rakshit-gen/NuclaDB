package telemetry

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var writeStages = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "nucladb_write_stage_seconds",
	Help:    "Time per protocol stage, including failed attempts. WAL samples count individual synchronous append flushes. Fence samples include reads.",
	Buckets: []float64{.00005, .0001, .00025, .0005, .001, .002, .005, .01, .02, .04, .06, .08, .1, .15, .2, .3, .5, 1, 2, 5},
}, []string{"stage"})

var (
	WALSync         = writeStages.WithLabelValues("wal_sync")
	FollowerWALSync = writeStages.WithLabelValues("follower_wal_sync")
	LeaderFence     = writeStages.WithLabelValues("leader_fence")
	ReplicaWait     = writeStages.WithLabelValues("replica_wait")
	FollowerProof   = writeStages.WithLabelValues("follower_progress")
	RaftCommit      = writeStages.WithLabelValues("raft_commit")
)

func RegisterWriteStages(reg prometheus.Registerer) { reg.MustRegister(writeStages) }

func ObserveSince(observer prometheus.Observer, start time.Time) {
	observer.Observe(time.Since(start).Seconds())
}
