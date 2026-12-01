package chaos

import (
	"context"
	"fmt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "github.com/Rakshit-gen/nucladb/proto/nucladbv1"
)

// TestMixedWriteKillRecovery is the release gate for parallel HNSW replay
// (v1.0.0 aborted on restart with "concurrent map read and map write" in
// Graph.setLinks). Each cycle runs concurrent new inserts, upserts that
// move existing vectors, deletes and metadata-only updates while
// snapshots are taken, sends SIGKILL mid-write, restarts, and checks that
// every acknowledged vector, id and metadata value came back. It repeats
// for GOMAXPROCS 1, 4, 8 and 16.
//
// NUCLADB_CHAOS_RACE=1 builds the daemon with the race detector and
// halt_on_error, so a race during replay fails the restart.
// NUCLADB_CHAOS_CYCLES overrides the cycles per GOMAXPROCS value, and
// NUCLADB_CHAOS_BIN runs a prebuilt binary (say, an older release).
func TestMixedWriteKillRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("starts nucladbd many times")
	}
	race := os.Getenv("NUCLADB_CHAOS_RACE") == "1"
	bin := os.Getenv("NUCLADB_CHAOS_BIN")
	if bin == "" {
		bin = buildNucladbd(t, race)
	}
	cycles := 3
	if s := os.Getenv("NUCLADB_CHAOS_CYCLES"); s != "" {
		cycles, _ = strconv.Atoi(s)
	}
	for i, procs := range []int{1, 4, 8, 16} {
		t.Run(fmt.Sprintf("GOMAXPROCS=%d", procs), func(t *testing.T) {
			runRecoveryCycles(t, bin, procs, cycles, fmt.Sprintf("127.0.0.1:%d", 19930+i), race)
		})
	}
}

func buildNucladbd(t *testing.T, race bool) string {
	t.Helper()
	_, thisFile, _, _ := runtime.Caller(0)
	out := filepath.Join(t.TempDir(), "nucladbd")
	args := []string{"build", "-o", out}
	if race {
		args = append(args, "-race")
	}
	cmd := exec.Command("go", append(args, "./cmd/nucladbd")...)
	cmd.Dir = filepath.Join(filepath.Dir(thisFile), "..", "..")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building nucladbd: %v\n%s", err, b)
	}
	return out
}

const recDim = 16

// record is what the client was told is stored under an id. pending is
// set while a write to the id is in flight: if SIGKILL lands then, either
// the old or the new state may survive.
type record struct {
	vec     []float32
	meta    map[string]string
	deleted bool
	pending *record
}

type model struct {
	mu   sync.Mutex
	recs map[string]*record
}

func (m *model) begin(id string, next record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.recs[id]
	if r == nil {
		r = &record{deleted: true} // never written
		m.recs[id] = r
	}
	r.pending = &next
}

// end settles an in-flight write. ok means the server acknowledged it.
// A failed write stays ambiguous (it may have reached the log), so it
// keeps pending and the id is never touched again.
func (m *model) end(id string, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.recs[id]
	if ok {
		r.vec, r.meta, r.deleted, r.pending = r.pending.vec, r.pending.meta, r.pending.deleted, nil
	}
}

func runRecoveryCycles(t *testing.T, bin string, procs, cycles int, addr string, race bool) {
	dataDir := t.TempDir()
	m := &model{recs: map[string]*record{}}
	var nextID int64
	for cycle := 0; cycle < cycles; cycle++ {
		p := startDaemon(t, bin, dataDir, addr, procs, race)
		client := mustDial(t, addr)
		if cycle > 0 {
			verifyModel(t, client, m, cycle)
		}

		ctx, stop := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		const writers = 8
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				writeLoop(ctx, client, m, w, writers, cycle, &nextID)
			}(w)
		}
		// Long enough for several snapshots (-snapshot-interval 300ms) and
		// a WAL tail after the last one.
		time.Sleep(2500 * time.Millisecond)
		p.kill9(t)
		stop()
		wg.Wait()
	}
	p := startDaemon(t, bin, dataDir, addr, procs, race)
	verifyModel(t, mustDial(t, addr), m, cycles)
	p.kill9(t)
}

func startDaemon(t *testing.T, bin, dataDir, addr string, procs int, race bool) *nucladbdProcess {
	t.Helper()
	cmd := exec.Command(bin, "-data-dir", dataDir, "-dim", strconv.Itoa(recDim), "-metric", "l2",
		"-grpc-addr", addr, "-http-addr", "127.0.0.1:0", "-snapshot-interval", "300ms")
	cmd.Env = append(os.Environ(), "GOMAXPROCS="+strconv.Itoa(procs), "GORACE=halt_on_error=1 exitcode=66")
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting nucladbd: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	deadline := time.Now().Add(90 * time.Second)
	for !serving(addr) {
		select {
		case err := <-exited:
			t.Fatalf("nucladbd exited during recovery (GOMAXPROCS=%d): %v", procs, err)
		case <-time.After(50 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("nucladbd not ready after 90s (GOMAXPROCS=%d)", procs)
		}
	}
	return &nucladbdProcess{cmd: cmd, exited: exited}
}

func serving(addr string) bool {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return false
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	return err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING
}

// writeLoop owns the ids it creates (writer w), so its writes to an id are
// never concurrent with another writer's and the acknowledged order is the
// log order.
func writeLoop(ctx context.Context, client pb.NuclaDBClient, m *model, w, writers, cycle int, nextID *int64) {
	rng := rand.New(rand.NewSource(int64(cycle*writers + w + 1)))
	var mine []string
	vec := func() []float32 {
		v := make([]float32, recDim)
		for i := range v {
			v[i] = rng.Float32()
		}
		return v
	}
	meta := func() map[string]string {
		return map[string]string{"w": strconv.Itoa(w), "n": strconv.Itoa(rng.Intn(1 << 20)), "t": "\x1en" + strconv.Itoa(rng.Intn(100))}
	}
	for ctx.Err() == nil {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		switch op := rng.Intn(10); {
		case op < 4 || len(mine) < 50: // a batch of new ids
			var vs []*pb.Vector
			for range 32 {
				m.mu.Lock()
				*nextID++
				id := fmt.Sprintf("c%d-%d", cycle, *nextID)
				m.mu.Unlock()
				v, md := vec(), meta()
				m.begin(id, record{vec: v, meta: md})
				vs = append(vs, &pb.Vector{Id: id, Values: v, Metadata: md})
			}
			_, err := client.BatchUpsert(rctx, &pb.BatchUpsertRequest{Vectors: vs})
			for _, v := range vs {
				m.end(v.Id, err == nil)
				if err == nil {
					mine = append(mine, v.Id)
				}
			}
		case op < 7: // move an existing vector (a reinsert can change its level)
			i := rng.Intn(len(mine))
			id, v, md := mine[i], vec(), meta()
			m.begin(id, record{vec: v, meta: md})
			_, err := client.Insert(rctx, &pb.InsertRequest{Vector: &pb.Vector{Id: id, Values: v, Metadata: md}})
			m.end(id, err == nil)
			if err != nil {
				mine = slices.Delete(mine, i, i+1)
			}
		case op < 8: // metadata only
			i := rng.Intn(len(mine))
			id, md := mine[i], meta()
			m.mu.Lock()
			v := m.recs[id].vec
			m.mu.Unlock()
			m.begin(id, record{vec: v, meta: md})
			_, err := client.UpdateMetadata(rctx, &pb.UpdateMetadataRequest{Id: id, Metadata: md})
			m.end(id, err == nil)
			if err != nil {
				mine = slices.Delete(mine, i, i+1)
			}
		default:
			i := rng.Intn(len(mine))
			id := mine[i]
			m.begin(id, record{deleted: true})
			_, err := client.Delete(rctx, &pb.DeleteRequest{Id: id})
			m.end(id, err == nil)
			mine = slices.Delete(mine, i, i+1)
		}
		cancel()
	}
}

func verifyModel(t *testing.T, client pb.NuclaDBClient, m *model, cycle int) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.recs))
	for id := range m.recs {
		ids = append(ids, id)
	}
	got := map[string]*pb.Vector{}
	for start := 0; start < len(ids); start += 500 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := client.GetBatch(ctx, &pb.GetBatchRequest{Ids: ids[start:min(start+500, len(ids))]})
		cancel()
		if err != nil {
			t.Fatalf("cycle %d: GetBatch: %v", cycle, err)
		}
		for _, v := range resp.Vectors {
			got[v.Id] = v
		}
	}
	matches := func(r record, v *pb.Vector) bool {
		if r.deleted {
			return v == nil
		}
		if v == nil || !slices.Equal(r.vec, v.Values) || len(r.meta) != len(v.Metadata) {
			return false
		}
		for k, want := range r.meta {
			if v.Metadata[k] != want {
				return false
			}
		}
		return true
	}
	live := 0
	for id, r := range m.recs {
		v := got[id]
		ok := matches(*r, v)
		if !ok && r.pending != nil {
			ok = matches(*r.pending, v)
			if ok { // the in-flight write landed
				r.vec, r.meta, r.deleted = r.pending.vec, r.pending.meta, r.pending.deleted
			}
		}
		r.pending = nil // whichever state survived must now stay
		if !ok {
			t.Fatalf("cycle %d: id %s: acknowledged state lost (want deleted=%v vec=%v meta=%v, got %v)",
				cycle, id, r.deleted, r.vec, r.meta, v)
		}
		if !r.deleted {
			live++
		}
	}

	// The index, not just the record store, must hold the vectors: an
	// exact-vector query should find its own id.
	missed, probes := 0, 0
	for id, r := range m.recs {
		if r.deleted || probes == 200 {
			continue
		}
		probes++
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.Search(ctx, &pb.SearchRequest{Query: r.vec, TopK: 10, EfSearch: 128})
		cancel()
		if err != nil {
			t.Fatalf("cycle %d: search: %v", cycle, err)
		}
		if !slices.ContainsFunc(resp.Matches, func(s *pb.ScoredVector) bool { return s.Id == id }) {
			missed++
		}
	}
	if missed > probes/50 {
		t.Fatalf("cycle %d: %d of %d stored vectors not found by searching for themselves", cycle, missed, probes)
	}
	t.Logf("cycle %d: verified %d ids (%d live), self-search missed %d/%d", cycle, len(m.recs), live, missed, probes)
}
