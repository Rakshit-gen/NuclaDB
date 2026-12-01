package raft

import (
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// BenchmarkDiskPropose measures one committed command on a three-node
// cluster with production disk stores over loopback TCP: the cost every
// replicated write pays for its commit-shard proposal.
func BenchmarkDiskPropose(b *testing.B) {
	for _, conc := range []int{1, 4, 12} {
		b.Run(fmt.Sprintf("concurrent=%d", conc), func(b *testing.B) {
			nodes := startDiskCluster(b, 3)
			leader := waitDiskLeader(b, nodes)
			b.ResetTimer()
			var wg sync.WaitGroup
			per := b.N/conc + 1
			for w := range conc {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range per {
						if err := leader.SetPeer(fmt.Sprintf("bench-%d-%d", w, i%8), Peer{Raft: "x"}); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.ReportMetric(float64(per*conc)/b.Elapsed().Seconds(), "commits/s")
		})
	}
}

func BenchmarkDiskConfirmLeadership(b *testing.B) {
	nodes := startDiskCluster(b, 3)
	leader := waitDiskLeader(b, nodes)
	b.ResetTimer()
	for b.Loop() {
		if err := leader.ConfirmLeadership(); err != nil {
			b.Fatal(err)
		}
	}
}

func startDiskCluster(b *testing.B, n int) []*Node {
	b.Helper()
	var nodes []*Node
	var servers []raft.Server
	var trs []*raft.NetworkTransport
	for i := range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		tr, err := NewTCPTransport(addr)
		if err != nil {
			b.Fatal(err)
		}
		trs = append(trs, tr)
		servers = append(servers, raft.Server{ID: raft.ServerID(fmt.Sprintf("n%d", i)), Address: tr.LocalAddr()})
	}
	for i := range n {
		deps, err := DiskDeps(filepath.Join(b.TempDir(), "raft"), trs[i])
		if err != nil {
			b.Fatal(err)
		}
		node, err := New(fmt.Sprintf("n%d", i), deps)
		if err != nil {
			b.Fatal(err)
		}
		nodes = append(nodes, node)
		b.Cleanup(func() { _ = node.Shutdown() })
	}
	if err := nodes[0].Bootstrap(servers); err != nil {
		b.Fatal(err)
	}
	return nodes
}

func waitDiskLeader(b *testing.B, nodes []*Node) *Node {
	b.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		for _, n := range nodes {
			if n.IsLeader() {
				if err := n.raft.Barrier(5 * time.Second).Error(); err != nil {
					b.Fatal(err)
				}
				return n
			}
		}
	}
	b.Fatal("no leader")
	return nil
}

// BenchmarkDiskConfirmUnderLoad is ConfirmLeadership while 12 proposers
// keep the log busy, as replicated writes do.
func BenchmarkDiskConfirmUnderLoad(b *testing.B) {
	nodes := startDiskCluster(b, 3)
	leader := waitDiskLeader(b, nodes)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				_ = leader.SetPeer(fmt.Sprintf("load-%d-%d", w, i%8), Peer{Raft: "x"})
			}
		}()
	}
	time.Sleep(200 * time.Millisecond)
	b.ResetTimer()
	for b.Loop() {
		if err := leader.ConfirmLeadership(); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	close(stop)
	wg.Wait()
}

func BenchmarkDiskVerifyUnderLoad(b *testing.B) {
	nodes := startDiskCluster(b, 3)
	leader := waitDiskLeader(b, nodes)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				_ = leader.SetPeer(fmt.Sprintf("load-%d-%d", w, i%8), Peer{Raft: "x"})
			}
		}()
	}
	time.Sleep(200 * time.Millisecond)
	b.ResetTimer()
	for b.Loop() {
		if err := leader.raft.VerifyLeader().Error(); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	close(stop)
	wg.Wait()
}
