package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Rakshit-gen/nucladb/internal/storage/wal"
)

// archiveLeader writes 1..4, then 5..8 and a snapshot, then 9..10 and a
// snapshot, then 11, so a replica at 4 is two snapshots behind.
func archiveLeader(t *testing.T, retention int64) (e *Engine, seq4, hist4 uint64) {
	t.Helper()
	e = histCfgEngine(t, t.TempDir())
	t.Cleanup(func() { _ = e.Close() })
	e.SetWALRetention(retention)
	for id := uint64(1); id <= 4; id++ {
		put(t, e, id)
	}
	seq4, hist4 = e.History()
	for id := uint64(5); id <= 8; id++ {
		put(t, e, id)
	}
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	put(t, e, 9)
	put(t, e, 10)
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	put(t, e, 11)
	return e, seq4, hist4
}

// replay applies a stream to a fresh copy of the first four records and
// checks the copy ends on the leader's history.
func checkStream(t *testing.T, leader *Engine, s *WALStream) {
	t.Helper()
	defer s.Close()
	var got []wal.Record
	collect := func(rec wal.Record, _ []byte) error { got = append(got, rec); return nil }
	if err := s.StreamArchives(collect); err != nil {
		t.Fatal(err)
	}
	if _, err := wal.ScanRange(s.Live, s.Through, ^uint64(0), collect); err != nil {
		t.Fatal(err)
	}
	for i, rec := range got {
		if rec.Seq != uint64(5+i) {
			t.Fatalf("record %d has seq %d, want %d", i, rec.Seq, 5+i)
		}
	}
	if len(got) != 7 {
		t.Fatalf("streamed %d records, want 5 through 11", len(got))
	}
	r := histCfgEngine(t, t.TempDir())
	defer r.Close()
	for id := uint64(1); id <= 4; id++ {
		put(t, r, id)
	}
	if err := r.ApplyReplicatedBatch(got); err != nil {
		t.Fatal(err)
	}
	ls, lh := leader.History()
	rs, rh := r.History()
	if ls != rs || lh != rh {
		t.Fatalf("replica ends at (%d, %x), leader at (%d, %x)", rs, rh, ls, lh)
	}
}

func TestCatchUpFromArchives(t *testing.T) {
	leader, seq, hist := archiveLeader(t, 1<<20)
	s, resync, err := leader.OpenWALForHistory(seq, hist)
	if err != nil {
		t.Fatal(err)
	}
	if resync {
		t.Fatal("a replica two snapshots behind needs a snapshot despite archives")
	}
	if len(s.Archives) != 2 || s.Through != 10 {
		t.Fatalf("stream uses %d archives through %d, want 2 through 10", len(s.Archives), s.Through)
	}
	checkStream(t, leader, s)
}

func TestCatchUpFallsBackToSnapshot(t *testing.T) {
	t.Run("no retention", func(t *testing.T) {
		leader, seq, hist := archiveLeader(t, 0)
		if _, resync, _ := leader.OpenWALForHistory(seq, hist); !resync {
			t.Fatal("served without archives")
		}
	})
	t.Run("diverged replica", func(t *testing.T) {
		leader, seq, hist := archiveLeader(t, 1<<20)
		if s, resync, _ := leader.OpenWALForHistory(seq, hist^1); !resync {
			s.Close()
			t.Fatal("a replica with a different history was served from archives")
		}
	})
	t.Run("pruned", func(t *testing.T) {
		leader, seq, hist := archiveLeader(t, 1) // keeps nothing
		arcs, _ := listArchives(leader.dir)
		if len(arcs) != 0 {
			t.Fatalf("%d archives kept over a 1-byte budget", len(arcs))
		}
		if _, resync, _ := leader.OpenWALForHistory(seq, hist); !resync {
			t.Fatal("served without archives")
		}
	})
	t.Run("damaged archive", func(t *testing.T) {
		leader, seq, hist := archiveLeader(t, 1<<20)
		arcs, _ := listArchives(leader.dir)
		// Cut the newer archive short, leaving a gap before the live base.
		info, _ := os.Stat(arcs[1].path)
		if err := os.Truncate(arcs[1].path, info.Size()/3); err != nil {
			t.Fatal(err)
		}
		if s, resync, _ := leader.OpenWALForHistory(seq, hist); !resync {
			s.Close()
			t.Fatal("served from a damaged archive")
		}
	})
}

// Archives survive a restart, and a snapshot installed from another
// engine removes them, since they continue a history it no longer has.
func TestArchivesAcrossRestartAndInstall(t *testing.T) {
	dir := t.TempDir()
	e := histCfgEngine(t, dir)
	e.SetWALRetention(1 << 20)
	for id := uint64(1); id <= 3; id++ {
		put(t, e, id)
	}
	seq, hist := e.History()
	put(t, e, 4)
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	e.Close()
	e = histCfgEngine(t, dir)
	defer e.Close()
	s, resync, err := e.OpenWALForHistory(seq, hist)
	if err != nil || resync {
		t.Fatalf("after restart: resync=%v err=%v", resync, err)
	}
	s.Close()

	src := histCfgEngine(t, t.TempDir())
	defer src.Close()
	put(t, src, 1)
	snap, meta, log, sseq, shash, err := src.OpenSnapshotWithHistory()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	defer log.Close()
	defer meta.Close()
	if err := e.LoadSnapshotWithHistory(snap, meta, sseq, shash); err != nil {
		t.Fatal(err)
	}
	if arcs, _ := listArchives(dir); len(arcs) != 0 {
		t.Fatalf("%d archives left after installing another history", len(arcs))
	}
	if _, err := os.Stat(filepath.Join(dir, walFile)); err != nil {
		t.Fatal(err)
	}
}
