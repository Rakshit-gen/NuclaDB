package engine

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/Rakshit-gen/nucladb/internal/storage/wal"
)

// historyFile holds the WAL history (see wal.NextHistory) through one
// sequence number at or after the snapshot's, so a restart can rebuild the
// history through the last record by hashing only the WAL after it.
const historyFile = "history"

var historyMagic = [4]byte{'N', 'H', 'S', '1'}

// historyBase is the WAL history through record seq.
type historyBase struct{ seq, hash uint64 }

func encodeHistoryBase(b historyBase) []byte {
	buf := make([]byte, 24)
	copy(buf[0:4], historyMagic[:])
	binary.LittleEndian.PutUint64(buf[4:12], b.seq)
	binary.LittleEndian.PutUint64(buf[12:20], b.hash)
	binary.LittleEndian.PutUint32(buf[20:24], crc32.ChecksumIEEE(buf[:20]))
	return buf
}

// loadHistoryBase reads dir's history file. ok is false if it is missing
// or unreadable: the caller then starts a new history, which costs a
// resync from the shard leader but can never match a log it doesn't hold.
func loadHistoryBase(dir string) (b historyBase, ok bool, err error) {
	buf, err := os.ReadFile(filepath.Join(dir, historyFile))
	if errors.Is(err, os.ErrNotExist) {
		return historyBase{}, false, nil
	}
	if err != nil {
		return historyBase{}, false, err
	}
	if len(buf) != 24 || [4]byte(buf[0:4]) != historyMagic ||
		crc32.ChecksumIEEE(buf[:20]) != binary.LittleEndian.Uint32(buf[20:24]) {
		return historyBase{}, false, nil
	}
	return historyBase{
		seq:  binary.LittleEndian.Uint64(buf[4:12]),
		hash: binary.LittleEndian.Uint64(buf[12:20]),
	}, true, nil
}

func saveHistoryBase(dir string, b historyBase) error {
	return writeFileAtomic(filepath.Join(dir, historyFile), encodeHistoryBase(b))
}

// newHistory starts a history at seq that no other log shares. An empty
// log has history 0 everywhere, so two new engines agree without a resync.
func newHistory(seq uint64) historyBase {
	if seq == 0 {
		return historyBase{}
	}
	var b [8]byte
	_, _ = rand.Read(b[:])
	return historyBase{seq: seq, hash: binary.LittleEndian.Uint64(b[:])}
}

// History returns the last sequence and the WAL history through it.
func (e *Engine) History() (seq, hash uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.w.History()
}

// OpenWALForHistory finds what a follower needs after its last record,
// fromSeq, given its history through it. The follower can resume from the
// log only if this engine's history through fromSeq is the same, meaning
// both hold the same records up to it. A follower behind the latest
// snapshot is served from WAL archives (see SetWALRetention) when they
// reach back to it. needSnapshot is true when nothing can serve it.
func (e *Engine) OpenWALForHistory(fromSeq, hash uint64) (s *WALStream, needSnapshot bool, err error) {
	e.snapMu.Lock()
	defer e.snapMu.Unlock()
	e.mu.Lock()
	base := e.histBase
	lastSeq, lastHash := e.w.History()
	e.mu.Unlock()
	if fromSeq > lastSeq {
		return nil, true, nil
	}
	s = &WALStream{From: fromSeq, Through: fromSeq}
	if fromSeq < base.seq {
		if s.Archives = e.catchUpLocked(fromSeq, hash, base); s.Archives == nil {
			return nil, true, nil
		}
		s.Through = base.seq
	}
	if s.Live, err = os.Open(e.WALPath()); err != nil {
		s.Close()
		return nil, false, err
	}
	if s.Archives != nil {
		return s, false, nil
	}
	mine, found := lastHash, true
	if fromSeq != lastSeq {
		mine, found, err = wal.HistoryAtFile(s.Live, base.seq, base.hash, fromSeq)
		if err != nil {
			s.Close()
			return nil, false, err
		}
	}
	if !found || mine != hash {
		s.Close()
		return nil, true, nil
	}
	return s, false, nil
}

// OpenSnapshotWithHistory is OpenSnapshot, also returning the WAL history
// through the snapshot's sequence and the WAL that follows it. The WAL is
// opened before another snapshot can rotate it, so it still holds every
// record after seq; the caller closes it.
func (e *Engine) OpenSnapshotWithHistory() (snapshot, metadata, log *os.File, seq, hash uint64, err error) {
	e.snapMu.Lock()
	defer e.snapMu.Unlock()
	snapshot, metadata, seq, err = e.openSnapshotLocked()
	if err != nil {
		return nil, nil, nil, 0, 0, err
	}
	e.mu.Lock()
	base := e.histBase
	e.mu.Unlock()
	if base.seq != seq {
		err = fmt.Errorf("engine: history base %d does not match snapshot %d", base.seq, seq)
	} else {
		log, err = os.Open(e.WALPath())
	}
	if err != nil {
		snapshot.Close()
		metadata.Close()
		return nil, nil, nil, 0, 0, err
	}
	return snapshot, metadata, log, seq, base.hash, nil
}
