package raft

import (
	"fmt"
	"testing"
)

func BenchmarkShardServing(b *testing.B) {
	for _, tenants := range []int{1, 128, 1024} {
		n := &Node{fsm: newFSM()}
		st := &n.fsm.state
		for shard := range 8 {
			st.ShardLeader[shard] = "n0"
			st.ShardReplicas[shard] = []string{"n1"}
			st.Epochs[shard] = 10
			st.Committed[shard] = make(map[string]uint64, tenants)
			for id := range tenants {
				tenant := fmt.Sprintf("tenant-%d", id)
				st.Tenants[tenant] = TenantSpec{ID: tenant, Dim: 128}
				st.Committed[shard][tenant] = 100
			}
		}
		b.Run(fmt.Sprintf("tenants=%d/snapshot", tenants), func(b *testing.B) {
			for b.Loop() {
				st := n.State()
				if st.ShardLeader[0] != "n0" || st.Epochs[0] != 10 || st.Moving[0] != "" {
					b.Fatal("shard unavailable")
				}
			}
		})
		b.Run(fmt.Sprintf("tenants=%d/lookup", tenants), func(b *testing.B) {
			for b.Loop() {
				if !n.ShardServing(0, "n0", 10) {
					b.Fatal("shard unavailable")
				}
			}
		})
	}
}
