package member

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// gauges gathers one node's cluster metrics as name -> summed value, plus
// the largest replica lag seen.
func gauges(t *testing.T, m *Member) (map[string]float64, float64) {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(m.Collector())
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	var maxLag float64
	for _, f := range families {
		for _, mt := range f.GetMetric() {
			v := mt.GetGauge().GetValue()
			out[f.GetName()] += v
			if f.GetName() == "nucladb_cluster_replica_lag_records" {
				maxLag = max(maxLag, v)
			}
		}
	}
	return out, maxLag
}

func TestClusterMetrics(t *testing.T) {
	peers := []Peer{newPeer(t, "n0"), newPeer(t, "n1")}
	nodes := map[string]*testNode{}
	for _, p := range peers {
		nodes[p.ID] = startNode(t, p, peers, nil, nil)
	}
	eventually(t, "shards assigned", func() error { return assigned(nodes["n0"].m, 4) })
	c := client(t, peers[0].API, adminKey)
	batch := make([]*pb.Vector, 40)
	for i := range batch {
		batch[i] = &pb.Vector{Id: strconv.Itoa(i), Values: []float32{float32(i), 1}}
	}
	if _, err := c.BatchUpsert(context.Background(), &pb.BatchUpsertRequest{Vectors: batch}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "metrics agree", func() error {
		var leaders, led float64
		for _, p := range peers {
			g, lag := gauges(t, nodes[p.ID].m)
			if g["nucladb_cluster_nodes"] != 2 {
				return fmt.Errorf("%s sees %v nodes", p.ID, g["nucladb_cluster_nodes"])
			}
			if lag != 0 {
				return fmt.Errorf("%s reports lag %v", p.ID, lag)
			}
			leaders += g["nucladb_cluster_raft_leader"]
			led += g["nucladb_cluster_shards_led"]
		}
		if leaders != 1 || led != 4 {
			return fmt.Errorf("%v raft leaders, %v shards led", leaders, led)
		}
		return nil
	})
}
