package ring

import (
	"slices"
	"testing"
)

func TestPlacementBalancesLeaders(t *testing.T) {
	for _, shards := range []int{4, 8, 16, 32} {
		for _, nodes := range [][]string{{"n0", "n1", "n2"}, {"a", "b", "c", "d", "e"}} {
			r := New(shards, 64)
			for _, id := range nodes {
				r.AddNode(id)
			}
			p, err := r.Placement(2)
			if err != nil {
				t.Fatal(err)
			}
			led := map[string]int{}
			for shard, owners := range p {
				want, _ := r.OwnersOf(shard, 2)
				if !slices.Equal(slices.Sorted(slices.Values(owners)), slices.Sorted(slices.Values(want))) {
					t.Fatalf("shard %d: owners %v, ring has %v", shard, owners, want)
				}
				led[owners[0]]++
			}
			lo, hi := shards, 0
			for _, id := range nodes {
				lo, hi = min(lo, led[id]), max(hi, led[id])
			}
			t.Logf("shards=%d nodes=%d leaders %v", shards, len(nodes), led)
			// Within one shard of the even share, or as close as each
			// node's copies allow.
			if hi-lo > 2 {
				t.Fatalf("shards=%d nodes=%v: leaders %v", shards, nodes, led)
			}
		}
	}
}
