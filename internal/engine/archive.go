package engine

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/Rakshit-gen/nucladb/internal/storage/wal"
)

// A WAL archive is the log a snapshot rotated out, kept so a replica that
// fell behind that snapshot can catch up from the log instead of copying
// the whole snapshot. Its name records the history base it continues
// from, so it needs no other file to be checked.
const archivePrefix = "wal.archive."

type walArchive struct {
	path string
	base historyBase
	size int64
}

func archiveName(b historyBase) string {
	return fmt.Sprintf("%s%020d.%016x", archivePrefix, b.seq, b.hash)
}

// listArchives returns dir's WAL archives, oldest base first.
func listArchives(dir string) ([]walArchive, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []walArchive
	for _, ent := range entries {
		seqStr, hashStr, ok := strings.Cut(strings.TrimPrefix(ent.Name(), archivePrefix), ".")
		if !ok || !strings.HasPrefix(ent.Name(), archivePrefix) {
			continue
		}
		seq, err1 := strconv.ParseUint(seqStr, 10, 64)
		hash, err2 := strconv.ParseUint(hashStr, 16, 64)
		info, err3 := ent.Info()
		if err1 != nil || err2 != nil || err3 != nil {
			continue
		}
		out = append(out, walArchive{
			path: filepath.Join(dir, ent.Name()),
			base: historyBase{seq: seq, hash: hash},
			size: info.Size(),
		})
	}
	slices.SortFunc(out, func(a, b walArchive) int { return int64Cmp(a.base.seq, b.base.seq) })
	return out, nil
}

func int64Cmp(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// SetWALRetention keeps up to n bytes of WAL that snapshots rotate out, for
// replicas catching up (see OpenWALForHistory). 0, the default, keeps none.
func (e *Engine) SetWALRetention(n int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.walRetention = n
}

// archiveWALLocked keeps the current WAL file under an archive name before
// a rotation replaces it. Caller holds mu, so nothing more is written to
// it. Failing to archive only costs a replica a snapshot, so it is logged,
// not returned.
func (e *Engine) archiveWALLocked() {
	if e.walRetention <= 0 {
		return
	}
	path := filepath.Join(e.dir, archiveName(e.histBase))
	_ = os.Remove(path) // same base again: the newer file holds at least as much
	if err := os.Link(filepath.Join(e.dir, walFile), path); err != nil {
		log.Printf("nucladb: archive WAL in %s: %v", e.dir, err)
	}
}

// pruneArchives removes the oldest archives until they fit in keep bytes.
func pruneArchives(dir string, keep int64) {
	arcs, err := listArchives(dir)
	if err != nil {
		return
	}
	var total int64
	for _, a := range arcs {
		total += a.size
	}
	for _, a := range arcs {
		if total <= keep {
			return
		}
		if os.Remove(a.path) == nil {
			total -= a.size
		}
	}
}

func removeArchives(dir string) {
	arcs, _ := listArchives(dir)
	for _, a := range arcs {
		_ = os.Remove(a.path)
	}
}

// WALStream is what a replica needs after its last record: the records
// From+1 through Through from Archives in order, then everything after
// Through in Live. Without archives, From and Through are equal.
type WALStream struct {
	Archives      []*os.File
	From, Through uint64
	Live          *os.File
}

// Close closes every file in s.
func (s *WALStream) Close() {
	for _, f := range s.Archives {
		_ = f.Close()
	}
	if s.Live != nil {
		_ = s.Live.Close()
	}
}

// StreamArchives calls fn for each archived record s carries, in order. It
// fails if the archives stop short of Through, which only a file damaged
// since it was checked can cause.
func (s *WALStream) StreamArchives(fn func(rec wal.Record, payload []byte) error) error {
	cur := s.From
	for _, f := range s.Archives {
		last, err := wal.ScanRange(f, cur, s.Through, fn)
		if err != nil {
			return err
		}
		cur = last
	}
	if cur != s.Through {
		return fmt.Errorf("engine: WAL archives end at %d, want %d", cur, s.Through)
	}
	return nil
}

// catchUpLocked plans a stream from archives for a replica at fromSeq with
// history hash, ending at the live history base. It returns nil if no
// chain of archives covers that range with matching history. Caller
// holds snapMu, so no rotation adds or prunes archives meanwhile.
func (e *Engine) catchUpLocked(fromSeq, hash uint64, live historyBase) []*os.File {
	arcs, err := listArchives(e.dir)
	if err != nil {
		return nil
	}
	start := -1
	for i, a := range arcs {
		if a.base.seq <= fromSeq {
			start = i
		}
	}
	if start < 0 {
		return nil
	}
	var files []*os.File
	fail := func() []*os.File {
		for _, f := range files {
			_ = f.Close()
		}
		return nil
	}
	// The replica's history must match the archive's through fromSeq.
	f, err := os.Open(arcs[start].path)
	if err != nil {
		return nil
	}
	files = append(files, f)
	h := arcs[start].base.hash
	fold := func(_ wal.Record, payload []byte) error {
		h = wal.NextHistory(h, payload)
		return nil
	}
	if last, _ := wal.ScanRange(f, arcs[start].base.seq, fromSeq, fold); last != fromSeq || h != hash {
		return fail()
	}
	// From there the archives must reach the live base with its history,
	// so the replica ends up on this engine's history.
	cur := fromSeq
	for i := start; i < len(arcs) && cur < live.seq; i++ {
		if i > start {
			if f, err = os.Open(arcs[i].path); err != nil {
				return fail()
			}
			files = append(files, f)
		}
		cur, _ = wal.ScanRange(f, cur, live.seq, fold)
	}
	if cur != live.seq || h != live.hash {
		return fail()
	}
	return files
}
