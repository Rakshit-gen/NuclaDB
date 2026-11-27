package member

import (
	"slices"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Rakshit-gen/nucladb/internal/cluster/router"
)

var (
	raftLeaderDesc = prometheus.NewDesc("nucladb_cluster_raft_leader",
		"1 if this node is the Raft leader.", nil, nil)
	nodesDesc = prometheus.NewDesc("nucladb_cluster_nodes",
		"Nodes in the cluster, including draining ones.", nil, nil)
	shardsLedDesc = prometheus.NewDesc("nucladb_cluster_shards_led",
		"Shards this node leads.", nil, nil)
	lagDesc = prometheus.NewDesc("nucladb_cluster_replica_lag_records",
		"For each shard tenant this node leads, WAL records written but not yet confirmed by any replica.",
		[]string{"shard_tenant"}, nil)
)

// Collector reports this node's view of the cluster to Prometheus.
func (m *Member) Collector() prometheus.Collector { return collector{m} }

type collector struct{ m *Member }

func (c collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- raftLeaderDesc
	ch <- nodesDesc
	ch <- shardsLedDesc
	ch <- lagDesc
}

func (c collector) Collect(ch chan<- prometheus.Metric) {
	m := c.m
	leader := 0.0
	if m.node.IsLeader() {
		leader = 1
	}
	ch <- prometheus.MustNewConstMetric(raftLeaderDesc, prometheus.GaugeValue, leader)
	st := m.state.Load()
	if st == nil {
		return
	}
	ch <- prometheus.MustNewConstMetric(nodesDesc, prometheus.GaugeValue, float64(len(st.Nodes)))
	var led []int
	for shard, id := range st.ShardLeader {
		if id == m.cfg.Self.ID {
			led = append(led, shard)
		}
	}
	slices.Sort(led)
	ch <- prometheus.MustNewConstMetric(shardsLedDesc, prometheus.GaugeValue, float64(len(led)))
	for _, shard := range led {
		if len(st.ShardReplicas[shard]) == 0 {
			continue
		}
		for tenant := range st.Tenants {
			name := router.ShardTenant(tenant, shard)
			e, err := m.cfg.Store.Engine(name)
			if err != nil {
				continue
			}
			m.acks.mu.Lock()
			acked := m.acks.acked[name]
			m.acks.mu.Unlock()
			var lag uint64
			if last := e.LastSeq(); last > acked {
				lag = last - acked
			}
			ch <- prometheus.MustNewConstMetric(lagDesc, prometheus.GaugeValue, float64(lag), name)
		}
	}
}
