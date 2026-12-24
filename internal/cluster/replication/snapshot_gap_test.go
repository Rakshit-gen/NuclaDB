package replication

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"math/rand"
	"testing"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	"github.com/Rakshit-gen/nucladb/internal/storage/wal"
)

// A replica that needs a snapshot can take a while to read it. If the
// leader snapshots again meanwhile, the records between the two snapshots
// leave the live WAL, so the leader has to hold the WAL that follows the
// snapshot it sent from the moment it took it. Otherwise the stream after
// the snapshot skips those records and the replica can't apply it.
func TestStreamAfterSnapshotHasNoGap(t *testing.T) {
	for _, mode := range []byte{modeFollow, modeHistory} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := hnsw.Config{Dim: 256, M: 4, EfConstruction: 8, Metric: hnsw.L2(), Seed: 1}
			leader, err := engine.Open(t.TempDir(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer leader.Close()
			// Large enough that sending it fills the socket buffers and
			// the leader waits on this test to read.
			rng := rand.New(rand.NewSource(1))
			items := make([]engine.InsertItem, 30000)
			for i := range items {
				v := make([]float32, cfg.Dim)
				for j := range v {
					v[j] = rng.Float32()
				}
				items[i] = engine.InsertItem{ID: uint64(i + 1), Vector: v}
			}
			if err := leader.InsertBatch(items); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			addr := startServer(t, ctx, leader)
			conn, err := Client{}.dial(ctx, addr, mode, "")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			// A replica ahead of the leader, as an old leader can be, gets
			// a snapshot.
			header := make([]byte, headerLen)
			if mode == modeHistory {
				header = make([]byte, historyHeaderLen)
			}
			binary.BigEndian.PutUint64(header, 1<<40)
			if _, err := conn.Write(header); err != nil {
				t.Fatal(err)
			}

			// Wait for the leader to take the snapshot it sends, then
			// write and snapshot again while that one is still in flight.
			sent := leader.LastSeq()
			for deadline := time.Now().Add(10 * time.Second); leader.SnapshotSeq() != sent; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("leader never took the snapshot for the replica")
				}
			}
			for _, id := range []uint64{100001, 100002} {
				if err := leader.Insert(id, items[0].Vector, nil); err != nil {
					t.Fatal(err)
				}
			}
			if err := leader.Snapshot(); err != nil {
				t.Fatal(err)
			}
			if err := leader.Insert(100003, items[0].Vector, nil); err != nil {
				t.Fatal(err)
			}

			_ = conn.SetDeadline(time.Now().Add(20 * time.Second))
			r := bufio.NewReader(conn)
			n := 1 + 8
			if mode == modeHistory {
				n += 8
			}
			head := make([]byte, n)
			if _, err := io.ReadFull(r, head); err != nil {
				t.Fatal(err)
			}
			if head[0] != markerSnapshotFollows {
				t.Fatalf("marker %q, want a snapshot", head[0])
			}
			seq := binary.BigEndian.Uint64(head[1:9])
			for range 2 {
				if _, err := io.Copy(io.Discard, &blobReader{r: r}); err != nil {
					t.Fatal(err)
				}
			}
			for want := seq + 1; want <= seq+3; want++ {
				rec, err := wal.DecodeRecord(r)
				if err != nil {
					t.Fatal(err)
				}
				if rec.Seq != want {
					t.Fatalf("after a snapshot at %d the stream sent seq %d, want %d", seq, rec.Seq, want)
				}
			}
		})
	}
}
