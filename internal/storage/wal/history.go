package wal

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math"
	"os"
)

// History is a running hash over a log's records: the history after record
// n is NextHistory(history after n-1, payload of n). Two logs that started
// from the same history and agree on it at seq hold the same records up
// to seq, not just the same record at seq. A replication leader compares
// it with a follower's to decide whether the follower can resume from the
// live log or has to be rebuilt from a snapshot.
//
// An empty log has history 0.
func NextHistory(h uint64, payload []byte) uint64 {
	s := sha256.New()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], h)
	s.Write(b[:])
	s.Write(payload)
	var sum [sha256.Size]byte
	return binary.LittleEndian.Uint64(s.Sum(sum[:0]))
}

// RecordHistory is NextHistory for a decoded record. Encoding is
// canonical, so it gives the same value as the payload read from disk.
func RecordHistory(h uint64, rec Record) uint64 {
	return NextHistory(h, encodePayload(rec.Seq, rec.Op, rec.ID, rec.Vector, rec.Extra))
}

// History returns the sequence of the last appended record and the log's
// history through it.
func (w *Writer) History() (seq, h uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nextSeq - 1, w.hist
}

// SetHistory sets the history through the last appended record. Callers
// set it once after opening a log whose earlier records they hashed.
func (w *Writer) SetHistory(h uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hist = h
}

// HistoryAtFile returns the history through record seq of the log in f,
// given the history baseHash through record baseSeq. found is false when
// seq comes before baseSeq or the log doesn't hold every record from
// baseSeq+1 through seq. It doesn't change f's offset.
func HistoryAtFile(f *os.File, baseSeq, baseHash, seq uint64) (h uint64, found bool, err error) {
	if seq == baseSeq {
		return baseHash, true, nil
	}
	if seq < baseSeq {
		return 0, false, nil
	}
	r := bufio.NewReader(io.NewSectionReader(f, 0, math.MaxInt64))
	header := make([]byte, 8)
	h, next := baseHash, baseSeq+1
	for {
		if _, err := io.ReadFull(r, header); err != nil {
			return 0, false, nil
		}
		length := binary.LittleEndian.Uint32(header[0:4])
		if length < 4 || length > maxRecordLen {
			return 0, false, nil
		}
		payload := make([]byte, length-4)
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, false, nil
		}
		if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(header[4:8]) {
			return 0, false, nil
		}
		if len(payload) < 8 {
			return 0, false, nil
		}
		recSeq := binary.LittleEndian.Uint64(payload[0:8])
		if recSeq < next {
			continue // at or before the base
		}
		if recSeq != next {
			return 0, false, nil // a gap: can't vouch for what's missing
		}
		h = NextHistory(h, payload)
		if recSeq == seq {
			return h, true, nil
		}
		next++
	}
}

// ScanRange calls fn, in order, for the records numbered after+1 through
// stop in the log in f, with each record's payload. It stops at the first
// record it can't read or that isn't the next number, and returns the last
// number it passed to fn (after, if none). Records at or before after are
// skipped. It doesn't change f's offset.
func ScanRange(f *os.File, after, stop uint64, fn func(rec Record, payload []byte) error) (last uint64, err error) {
	last = after
	if stop <= after {
		return last, nil
	}
	r := bufio.NewReader(io.NewSectionReader(f, 0, math.MaxInt64))
	header := make([]byte, 8)
	for {
		if _, err := io.ReadFull(r, header); err != nil {
			return last, nil
		}
		length := binary.LittleEndian.Uint32(header[0:4])
		if length < 4 || length > maxRecordLen {
			return last, nil
		}
		payload := make([]byte, length-4)
		if _, err := io.ReadFull(r, payload); err != nil {
			return last, nil
		}
		if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(header[4:8]) {
			return last, nil
		}
		if len(payload) < 8 {
			return last, nil
		}
		seq := binary.LittleEndian.Uint64(payload[0:8])
		if seq <= last {
			continue
		}
		if seq != last+1 {
			return last, nil
		}
		rec, err := decodePayload(payload)
		if err != nil {
			return last, nil
		}
		if err := fn(rec, payload); err != nil {
			return last, err
		}
		last = seq
		if last == stop {
			return last, nil
		}
	}
}
