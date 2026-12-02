package engine

import (
	"os"
	"path/filepath"
	"testing"
)

func histCfgEngine(t *testing.T, dir string) *Engine {
	t.Helper()
	e, err := Open(dir, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// crash drops e the way a killed process would: no closing snapshot.
func crash(e *Engine) {
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.w.Close()
}

func put(t *testing.T, e *Engine, id uint64) {
	t.Helper()
	v := make([]float32, testConfig().Dim)
	v[0], v[1] = float32(id), 1
	if err := e.Insert(id, v, map[string]string{"n": "x"}); err != nil {
		t.Fatal(err)
	}
}

func TestHistorySurvivesRestartAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	e := histCfgEngine(t, dir)
	if s, h := e.History(); s != 0 || h != 0 {
		t.Fatalf("new engine history (%d, %x), want (0, 0)", s, h)
	}
	for id := uint64(1); id <= 5; id++ {
		put(t, e, id)
	}
	if err := e.Snapshot(); err != nil {
		t.Fatal(err)
	}
	for id := uint64(6); id <= 8; id++ {
		put(t, e, id)
	}
	if err := e.Delete(2); err != nil {
		t.Fatal(err)
	}
	seq, hist := e.History()
	crash(e) // replays the WAL from the last snapshot's base

	e = histCfgEngine(t, dir)
	if s, h := e.History(); s != seq || h != hist {
		t.Fatalf("after crash (%d, %x), want (%d, %x)", s, h, seq, hist)
	}
	e.Close() // and from a closing snapshot's base

	e = histCfgEngine(t, dir)
	defer e.Close()
	if s, h := e.History(); s != seq || h != hist {
		t.Fatalf("after restart (%d, %x), want (%d, %x)", s, h, seq, hist)
	}
}

// Two engines given the same writes agree on history; that is what lets
// a fresh replica stream from a fresh leader without a snapshot.
func TestHistoryIsDeterministic(t *testing.T) {
	a, b := histCfgEngine(t, t.TempDir()), histCfgEngine(t, t.TempDir())
	defer a.Close()
	defer b.Close()
	for id := uint64(1); id <= 4; id++ {
		put(t, a, id)
		put(t, b, id)
	}
	if err := a.Snapshot(); err != nil { // snapshots must not change it
		t.Fatal(err)
	}
	_, ha := a.History()
	_, hb := b.History()
	if ha != hb {
		t.Fatalf("same writes, different histories: %x, %x", ha, hb)
	}
}

// Without its history file an engine can't vouch for its log, so it starts
// a history nobody else has: a leader will resync it, never trust it.
func TestLostHistoryStartsANewOne(t *testing.T) {
	dir := t.TempDir()
	e := histCfgEngine(t, dir)
	for id := uint64(1); id <= 3; id++ {
		put(t, e, id)
	}
	seq, hist := e.History()
	e.Close()
	if err := os.Remove(filepath.Join(dir, historyFile)); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	e = histCfgEngine(t, dir)
	s, h := e.History()
	if s != seq || h == hist {
		t.Fatalf("got (%d, %x), want seq %d and a history other than %x", s, h, seq, hist)
	}
	e.Close()
	// The new history is saved, so it holds across another restart.
	e = histCfgEngine(t, dir)
	defer e.Close()
	if s2, h2 := e.History(); s2 != s || h2 != h {
		t.Fatalf("new history not saved: (%d, %x) then (%d, %x)", s, h, s2, h2)
	}
}

// A history base saved for a snapshot that then never landed (a crash
// between the two writes) is still a valid base: the WAL wasn't rotated.
func TestHistoryBaseAheadOfSnapshot(t *testing.T) {
	dir := t.TempDir()
	e := histCfgEngine(t, dir)
	for id := uint64(1); id <= 4; id++ {
		put(t, e, id)
	}
	seq, hist := e.History()
	put(t, e, 5)
	_, want := e.History()
	crash(e)
	if err := saveHistoryBase(dir, historyBase{seq: seq, hash: hist}); err != nil {
		t.Fatal(err)
	}
	e = histCfgEngine(t, dir)
	defer e.Close()
	if _, h := e.History(); h != want {
		t.Fatalf("history %x, want %x", h, want)
	}
}

// A base past the end of the log (the WAL lost its tail, e.g. with
// fsync=interval) can't be continued.
func TestHistoryBasePastLogEnd(t *testing.T) {
	dir := t.TempDir()
	e := histCfgEngine(t, dir)
	put(t, e, 1)
	seq, hist := e.History()
	crash(e)
	if err := saveHistoryBase(dir, historyBase{seq: seq + 5, hash: hist}); err != nil {
		t.Fatal(err)
	}
	e = histCfgEngine(t, dir)
	defer e.Close()
	if s, h := e.History(); s != seq || h == hist {
		t.Fatalf("got (%d, %x): expected a new history at %d", s, h, seq)
	}
}

// LoadSnapshotWithHistory installs the sender's history with the files,
// and keeps it across a restart.
func TestLoadSnapshotWithHistory(t *testing.T) {
	src := histCfgEngine(t, t.TempDir())
	defer src.Close()
	for id := uint64(1); id <= 3; id++ {
		put(t, src, id)
	}
	snap, meta, seq, hash, err := src.OpenSnapshotWithHistory()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	defer meta.Close()
	if _, h := src.History(); h != hash {
		t.Fatalf("snapshot history %x, engine %x", hash, h)
	}

	dir := t.TempDir()
	dst := histCfgEngine(t, dir)
	put(t, dst, 50) // diverged state the install must discard
	if err := dst.LoadSnapshotWithHistory(snap, meta, seq, hash); err != nil {
		t.Fatal(err)
	}
	if s, h := dst.History(); s != seq || h != hash {
		t.Fatalf("after install (%d, %x), want (%d, %x)", s, h, seq, hash)
	}
	put(t, src, 4)
	put(t, dst, 4)
	_, hs := src.History()
	_, hd := dst.History()
	if hs != hd {
		t.Fatal("installed copy doesn't continue the sender's history")
	}
	dst.Close()
	dst = histCfgEngine(t, dir)
	defer dst.Close()
	if _, h := dst.History(); h != hs {
		t.Fatalf("after restart %x, want %x", h, hs)
	}
}
