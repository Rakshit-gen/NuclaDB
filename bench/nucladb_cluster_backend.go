package bench

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// NuclaDBClusterBackend runs nucladbd in cluster mode: numNodes processes
// that agree on shard placement through Raft, each shard led by one node
// and copied to replicationFactor-1 others. The benchmark writes through
// one node and spreads searches over all of them, the way a client behind
// a load balancer would; every call is routed by the node it lands on.
type NuclaDBClusterBackend struct {
	cmds    []*exec.Cmd
	conns   []*grpc.ClientConn
	clients []pb.NuclaDBClient
	next    atomic.Uint64
	label   string
}

// StartNuclaDBCluster launches numNodes cluster-mode nucladbd processes
// on loopback ports from basePort, waits until the cluster takes calls,
// and returns a ready backend.
func StartNuclaDBCluster(binPath, dataDirBase string, dim int, metric string, numNodes, shards, replicationFactor, basePort int, writeAck string) (*NuclaDBClusterBackend, error) {
	addr := func(i, kind int) string { return fmt.Sprintf("127.0.0.1:%d", basePort+kind*100+i) }
	var peers []string
	for i := range numNodes {
		peers = append(peers, fmt.Sprintf("n%d=%s,%s,%s", i, addr(i, 0), addr(i, 1), addr(i, 2)))
	}
	b := &NuclaDBClusterBackend{label: fmt.Sprintf("NuclaDB cluster (%d nodes, %d shards, rf %d, ack %s)", numNodes, shards, replicationFactor, writeAck)}
	for i := range numNodes {
		cmd := exec.Command(binPath,
			"-data-dir", filepath.Join(dataDirBase, fmt.Sprintf("n%d", i)),
			"-dim", strconv.Itoa(dim),
			"-metric", metric,
			"-http-addr", "127.0.0.1:0",
			"-cluster-node-id", fmt.Sprintf("n%d", i),
			"-cluster-peers", strings.Join(peers, ";"),
			"-shards", strconv.Itoa(shards),
			"-replication-factor", strconv.Itoa(replicationFactor),
			"-write-ack", writeAck,
		)
		cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
		if err := cmd.Start(); err != nil {
			_ = b.Close()
			return nil, fmt.Errorf("starting node %d: %w", i, err)
		}
		b.cmds = append(b.cmds, cmd)
	}
	for i := range numNodes {
		conn, err := dialWithRetry(addr(i, 1), 30*time.Second)
		if err != nil {
			_ = b.Close()
			return nil, err
		}
		b.conns = append(b.conns, conn)
		b.clients = append(b.clients, pb.NewNuclaDBClient(conn))
	}
	// Serving gRPC isn't enough: the cluster must have placed its shards.
	deadline := time.Now().Add(60 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := b.clients[0].Count(ctx, &pb.CountRequest{})
		cancel()
		if err == nil {
			return b, nil
		}
		if time.Now().After(deadline) {
			_ = b.Close()
			return nil, fmt.Errorf("cluster not ready: %w", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (b *NuclaDBClusterBackend) Name() string { return b.label }

// Upsert sends batches of 500 through the first node, which splits each
// batch by shard and sends every shard leader its part.
func (b *NuclaDBClusterBackend) Upsert(vectors [][]float32) error {
	const batchSize = 500
	for start := 0; start < len(vectors); start += batchSize {
		end := min(start+batchSize, len(vectors))
		batch := make([]*pb.Vector, 0, end-start)
		for i := start; i < end; i++ {
			batch = append(batch, &pb.Vector{Id: strconv.Itoa(i), Values: vectors[i]})
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		_, err := b.clients[0].BatchUpsert(ctx, &pb.BatchUpsertRequest{Vectors: batch})
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

// Search sends each query to the next node in turn.
func (b *NuclaDBClusterBackend) Search(query []float32, topK, ef int) ([]uint64, error) {
	c := b.clients[(b.next.Add(1)-1)%uint64(len(b.clients))]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.Search(ctx, &pb.SearchRequest{Query: query, TopK: int32(topK), EfSearch: int32(ef)})
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, len(resp.GetMatches()))
	for i, m := range resp.GetMatches() {
		if ids[i], err = strconv.ParseUint(m.GetId(), 10, 64); err != nil {
			return nil, err
		}
	}
	return ids, nil
}

// RSSBytes sums every node's resident memory.
func (b *NuclaDBClusterBackend) RSSBytes() (uint64, error) {
	var total uint64
	for _, cmd := range b.cmds {
		rss, err := rssBytesForPID(cmd.Process.Pid)
		if err != nil {
			return 0, err
		}
		total += rss
	}
	return total, nil
}

func (b *NuclaDBClusterBackend) Close() error {
	for _, c := range b.conns {
		_ = c.Close()
	}
	for _, cmd := range b.cmds {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}
	return nil
}
