package raft

import (
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"

	"github.com/Rakshit-gen/nucladb/internal/cluster/clustertls"
)

// Two nodes over the TLS transport elect a leader and replicate a
// topology change.
func TestTLSTransportReplicates(t *testing.T) {
	ca, err := clustertls.NewCA(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cert, _, _, err := ca.Issue("n", []string{"127.0.0.1"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	cfg := clustertls.Config(cert, ca.Pool())
	var nodes []*Node
	var servers []hraft.Server
	for _, id := range []string{"a", "b"} {
		tr, err := NewTLSTransport("127.0.0.1:0", cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tr.Close() })
		store := hraft.NewInmemStore()
		n, err := New(id, Deps{Logs: store, Stable: store, Snapshots: hraft.NewInmemSnapshotStore(), Transport: tr})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Shutdown() })
		nodes = append(nodes, n)
		servers = append(servers, hraft.Server{ID: hraft.ServerID(id), Address: tr.LocalAddr()})
	}
	for _, n := range nodes {
		if err := n.Bootstrap(servers); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var leader *Node
		for _, n := range nodes {
			if n.IsLeader() {
				leader = n
			}
		}
		if leader != nil && leader.AddNode("x", "127.0.0.1:1") == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no leader over TLS")
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, n := range nodes {
		for n.State().Nodes["x"] == "" {
			if time.Now().After(deadline) {
				t.Fatalf("node %s never saw the change", n.ID())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}
