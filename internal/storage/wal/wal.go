// Package wal implements a crash-safe, append-only write-ahead log used to
// make every insert/delete durable before it is applied to the in-memory
// HNSW graph. On restart, the log is replayed to reconstruct any writes
// made since the last snapshot (see internal/storage/segment).
//
// Record wire format (little-endian):
//
//	[4]  length   uint32  length of (crc + payload)
//	[4]  crc32    uint32  IEEE crc32 of payload
//	[..] payload
//
// payload:
//
//	[8]  seq      uint64
//	[1]  op       byte     1=insert, 2=delete
//	[8]  id       uint64
//	[4]  dim      uint32   0 for deletes
//	[dim*4]       []float32, little-endian
//	[4]  extraLen uint32   length of an opaque, caller-defined sidecar blob
//	[extraLen]    []byte   e.g. JSON-encoded metadata; the WAL never
//	                       interprets this, it just makes it durable
//	                       alongside the vector op
package wal

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sync"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/telemetry"
)

// Op identifies the kind of operation a Record represents.
type Op byte

const (
	OpInsert Op = 1
	OpDelete Op = 2
	// OpMeta replaces an id's metadata (in Extra) and leaves its vector.
	OpMeta Op = 3
)

// Record is one durable operation in the log.
type Record struct {
	Seq    uint64
	Op     Op
	ID     uint64
	Vector []float32 // nil for OpDelete and OpMeta
	Extra  []byte    // opaque caller payload, e.g. JSON metadata; nil if none
}

// ErrCorruptTail is returned internally during replay when the log ends in
// a partial record — the expected shape of a write that was interrupted by
// a crash. Replay treats it as end-of-log rather than a fatal error.
var ErrCorruptTail = errors.New("wal: corrupt final record")

var errCorruptTail = errors.New("wal: corrupt or partial tail record")

// ErrCorruptMidLog is returned by Recover (and so by OpenWriter and Replay)
// when a bad record is followed by a valid one. A crash can only tear the
// last write, so a good record after a bad one means the damage is in the
// middle of the log. Treating it as a torn tail would cut off every later
// write, all of which were acknowledged; failing loudly leaves the file
// untouched for an operator to inspect.
var ErrCorruptMidLog = errors.New("wal: corrupt record in the middle of the log")

var ErrInvalidSequence = errors.New("wal: non-contiguous sequence numbers")

// maxRecordLen bounds the on-disk length prefix. A torn or corrupt tail can
// leave arbitrary bytes there; without a cap, replay would try to allocate up
// to 4 GiB before the CRC check could reject the record.
const maxRecordLen = 256 << 20

var ErrRecordTooLarge = errors.New("wal: record exceeds maximum encoded size")

// Writer appends records to a log file, fsyncing after every write so a
// successful Append call is a durability guarantee, not just a buffering
// promise. SyncEvery trades that for speed.
type Writer struct {
	mu      sync.Mutex
	f       *os.File
	nextSeq uint64
	hist    uint64 // History through record nextSeq-1
	failed  error  // a write/sync failure makes further appends unsafe
	closed  bool

	interval time.Duration // > 0: fsync on a timer instead of per append
	dirty    bool          // written since the last fsync
	stop     chan struct{}
}

// SyncEvery makes appends return once written, with a background fsync
// every d. A crash can then lose up to about d of acknowledged writes; a
// process exit that isn't a crash loses nothing, since the OS still writes
// the data out. A failed background fsync fails the writer, as an inline
// one does. Only the first call with d > 0 has an effect.
func (w *Writer) SyncEvery(d time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if d <= 0 || w.interval > 0 || w.closed {
		return
	}
	w.interval = d
	w.stop = make(chan struct{})
	go w.syncLoop(d, w.stop)
}

// RequireSync flushes pending interval writes and enables inline syncing.
func (w *Writer) RequireSync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.readyLocked(); err != nil {
		return err
	}
	if w.dirty {
		if err := w.f.Sync(); err != nil {
			return w.failLocked(err)
		}
		w.dirty = false
	}
	if w.stop != nil {
		close(w.stop)
		w.stop = nil
	}
	w.interval = 0
	return nil
}

// SyncInterval is the interval set by SyncEvery, or 0 for fsync on every
// append.
func (w *Writer) SyncInterval() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.interval
}

func (w *Writer) syncLoop(d time.Duration, stop <-chan struct{}) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		w.mu.Lock()
		if w.dirty && !w.closed {
			if err := w.f.Sync(); err != nil {
				_ = w.failLocked(err)
			}
			w.dirty = false
		}
		w.mu.Unlock()
	}
}

// syncLocked makes what was just written durable, or in interval mode
// leaves that to syncLoop.
func (w *Writer) syncLocked(replica bool) error {
	if w.interval > 0 {
		w.dirty = true
		return nil
	}
	start := time.Now()
	err := w.f.Sync()
	observer := telemetry.WALSync
	if replica {
		observer = telemetry.FollowerWALSync
	}
	telemetry.ObserveSince(observer, start)
	return err
}

// ErrWriterFailed means a previous append had an ambiguous I/O result. The
// writer is deliberately poisoned: continuing could create duplicate or
// skipped sequence numbers, or make memory disagree with recovery state.
var ErrWriterFailed = errors.New("wal: writer unusable after I/O failure")

// OpenWriter opens (creating if necessary) the log file at path for
// appending, starting sequence numbers at startSeq+1. Callers recovering
// from a prior snapshot should pass the snapshot's LastSeq here.
func OpenWriter(path string, startSeq uint64) (*Writer, error) {
	if err := truncateTornTail(path); err != nil {
		return nil, err
	}
	return openAppend(path, startSeq)
}

// CreateWriter creates a brand-new empty WAL, replacing any stale file at
// path. It is used when installing a snapshot, where preserving a leftover
// .new file would resurrect records from a previous failed installation.
func CreateWriter(path string, startSeq uint64) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &Writer{f: f, nextSeq: startSeq + 1}, nil
}

func (w *Writer) readyLocked() error {
	if w.failed != nil {
		return fmt.Errorf("%w: %v", ErrWriterFailed, w.failed)
	}
	if w.closed {
		return os.ErrClosed
	}
	return nil
}

func (w *Writer) failLocked(err error) error {
	w.failed = err
	w.closed = true
	_ = w.f.Close()
	return err
}

// OpenWriterAt is OpenWriter for a caller that has just run Recover on path
// and knows validBytes, where its last good record ends. It cuts any torn
// tail at that offset instead of scanning the whole log a second time.
func OpenWriterAt(path string, startSeq uint64, validBytes int64) (*Writer, error) {
	if err := truncateTo(path, validBytes); err != nil {
		return nil, err
	}
	return openAppend(path, startSeq)
}

func openAppend(path string, startSeq uint64) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, nextSeq: startSeq + 1}, nil
}

// truncateTornTail cuts the file back to the end of its last valid record.
// Replay treats the first corrupt/partial record as end-of-log, so anything
// appended after a torn tail (a crash mid-write) would be unreachable on the
// next recovery, i.e. silently lost acknowledged writes.
// Recovery paths that replay the log first should use Recover plus
// OpenWriterAt, which gets the same offset without a second scan.
func truncateTornTail(path string) error {
	valid, _, err := Recover(path, func(Record) error { return nil })
	if err != nil {
		return err
	}
	return truncateTo(path, valid)
}

// truncateTo cuts path back to validBytes if it is longer.
func truncateTo(path string, validBytes int64) error {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Size() > validBytes {
		return os.Truncate(path, validBytes)
	}
	return nil
}

// Append durably writes rec's operation to the log and returns the
// sequence number assigned to it. Equivalent to AppendWithExtra with a nil
// sidecar payload.
func (w *Writer) Append(op Op, id uint64, vector []float32) (uint64, error) {
	return w.AppendWithExtra(op, id, vector, nil)
}

// AppendWithExtra is Append plus an opaque sidecar byte payload, durably
// logged alongside the operation. Used to make caller-level state (e.g.
// per-vector metadata) crash-safe without the WAL needing to understand
// its contents.
func (w *Writer) AppendWithExtra(op Op, id uint64, vector []float32, extra []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.readyLocked(); err != nil {
		return 0, err
	}

	seq := w.nextSeq
	buf := EncodeRecord(Record{Seq: seq, Op: op, ID: id, Vector: vector, Extra: extra})
	if buf == nil {
		return 0, ErrRecordTooLarge
	}
	hist := NextHistory(w.hist, buf[8:])

	if _, err := w.f.Write(buf); err != nil {
		return 0, w.failLocked(err)
	}
	if err := w.syncLocked(false); err != nil {
		return 0, w.failLocked(err)
	}
	w.nextSeq++
	w.hist = hist
	return seq, nil
}

// AppendRecord durably appends rec exactly as given — including its own
// sequence number — instead of assigning the next one itself. It's for a
// replication follower applying records streamed from a shard leader
// (see internal/cluster/replication): the sequence must match the
// leader's exactly for the two WALs to represent the same history. It
// errors if rec.Seq isn't the next expected sequence, catching a gap (a
// dropped or reordered record) rather than silently creating one.
func (w *Writer) AppendRecord(rec Record) error {
	return w.AppendRecords([]Record{rec})
}

// AppendRecords is AppendRecord for several records in a row, sharing one
// fsync the way AppendBatch does.
func (w *Writer) AppendRecords(recs []Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.readyLocked(); err != nil {
		return err
	}

	var buf []byte
	next, hist := w.nextSeq, w.hist
	for _, rec := range recs {
		if rec.Seq != next {
			return fmt.Errorf("wal: out-of-order append: got seq %d, want %d", rec.Seq, next)
		}
		frame := EncodeRecord(rec)
		if frame == nil {
			return ErrRecordTooLarge
		}
		hist = NextHistory(hist, frame[8:])
		buf = append(buf, frame...)
		next++
	}
	if _, err := w.f.Write(buf); err != nil {
		return w.failLocked(err)
	}
	if err := w.syncLocked(true); err != nil {
		return w.failLocked(err)
	}
	w.nextSeq = next
	w.hist = hist
	return nil
}

// AppendBatch durably appends every record in items, in order, sharing a
// single fsync across the whole batch instead of paying one fsync per
// record the way Append does — group commit. Each item's Seq field is
// ignored and overwritten with the next sequence number, the same
// assignment Append makes for a single record. Returns the assigned
// sequence numbers in the same order as items.
//
// Durability is all-or-nothing for the batch: if the shared Sync fails,
// none of it should be treated as durable, including records whose Write
// happened to land on disk before the failure — that's exactly what
// fsync's failure means.
func (w *Writer) AppendBatch(items []Record) ([]uint64, error) {
	if len(items) == 0 {
		return nil, nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.readyLocked(); err != nil {
		return nil, err
	}

	seqs := make([]uint64, len(items))
	var buf []byte
	nextSeq, hist := w.nextSeq, w.hist
	for i, rec := range items {
		rec.Seq = nextSeq
		seqs[i] = rec.Seq
		frame := EncodeRecord(rec)
		if frame == nil {
			return nil, ErrRecordTooLarge
		}
		hist = NextHistory(hist, frame[8:])
		buf = append(buf, frame...)
		nextSeq++
	}

	if _, err := w.f.Write(buf); err != nil {
		return nil, w.failLocked(err)
	}
	if err := w.syncLocked(false); err != nil {
		return nil, w.failLocked(err)
	}
	w.nextSeq = nextSeq
	w.hist = hist
	return seqs, nil
}

// Size returns the log's length in bytes, which is also where the next
// record will start.
func (w *Writer) Size() (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.readyLocked(); err != nil {
		return 0, err
	}
	info, err := w.f.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// Close fsyncs anything an interval-mode writer hasn't yet, and closes
// the file.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stop != nil {
		close(w.stop)
		w.stop = nil
	}
	if w.closed {
		return nil
	}
	w.closed = true
	var err error
	if w.dirty {
		err = w.f.Sync()
	}
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// EncodeRecord serializes rec into the same on-disk frame format Writer
// uses, for callers that need the raw bytes directly — e.g. streaming a
// record to a replication follower over the network instead of writing it
// to a local file.
// EncodeRecord returns a frame, or nil if it exceeds the WAL size limit.
func EncodeRecord(rec Record) []byte {
	payload := encodePayload(rec.Seq, rec.Op, rec.ID, rec.Vector, rec.Extra)
	if payload == nil {
		return nil
	}
	buf := make([]byte, 8+len(payload))
	binary.LittleEndian.PutUint32(buf[0:4], uint32(4+len(payload)))
	binary.LittleEndian.PutUint32(buf[4:8], crc32.ChecksumIEEE(payload))
	copy(buf[8:], payload)
	return buf
}

// DecodeRecord reads one frame from r using the same format Replay
// consumes, for a caller reading a raw record stream directly — e.g. a
// replication follower reading records off a network connection instead
// of a local file.
func DecodeRecord(r *bufio.Reader) (Record, error) {
	return readRecord(r)
}

func encodePayload(seq uint64, op Op, id uint64, vector []float32, extra []byte) []byte {
	const fixedPayload = 8 + 1 + 8 + 4 + 4
	const limit = maxRecordLen - 4 - fixedPayload // length includes the checksum
	if len(extra) > limit || len(vector) > (limit-len(extra))/4 {
		return nil
	}
	size := fixedPayload + len(vector)*4 + len(extra)
	buf := make([]byte, size)
	binary.LittleEndian.PutUint64(buf[0:8], seq)
	buf[8] = byte(op)
	binary.LittleEndian.PutUint64(buf[9:17], id)
	binary.LittleEndian.PutUint32(buf[17:21], uint32(len(vector)))
	off := 21
	for _, f := range vector {
		binary.LittleEndian.PutUint32(buf[off:off+4], math.Float32bits(f))
		off += 4
	}
	binary.LittleEndian.PutUint32(buf[off:off+4], uint32(len(extra)))
	off += 4
	copy(buf[off:], extra)
	return buf
}

func decodePayload(payload []byte) (Record, error) {
	if len(payload) < 21 {
		return Record{}, errCorruptTail
	}
	seq := binary.LittleEndian.Uint64(payload[0:8])
	op := Op(payload[8])
	if op != OpInsert && op != OpDelete && op != OpMeta {
		return Record{}, errCorruptTail
	}
	id := binary.LittleEndian.Uint64(payload[9:17])
	dim := binary.LittleEndian.Uint32(payload[17:21])

	off := 21
	var vec []float32
	if dim > 0 {
		if len(payload) < off+int(dim)*4 {
			return Record{}, errCorruptTail
		}
		vec = make([]float32, dim)
		for i := range vec {
			vec[i] = math.Float32frombits(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
		}
	}

	if len(payload) < off+4 {
		return Record{}, errCorruptTail
	}
	extraLen := binary.LittleEndian.Uint32(payload[off : off+4])
	off += 4
	if len(payload) != off+int(extraLen) {
		return Record{}, errCorruptTail
	}
	var extra []byte
	if extraLen > 0 {
		extra = make([]byte, extraLen)
		copy(extra, payload[off:off+int(extraLen)])
	}

	return Record{Seq: seq, Op: op, ID: id, Vector: vec, Extra: extra}, nil
}

// Replay reads every well-formed record in the log at path in order,
// invoking fn for each. If the file does not exist, Replay treats that as
// an empty log and returns (0, nil).
//
// A trailing partial record — the signature of a write interrupted by a
// crash between the length prefix and a full fsync — is not an error: it
// is silently dropped, and Replay returns the sequence number of the last
// *complete* record applied. This is the log's crash-recovery contract.
func Replay(path string, fn func(Record) error) (lastSeq uint64, err error) {
	_, lastSeq, err = Recover(path, fn)
	return lastSeq, err
}

// Recover is Replay that also reports validBytes, the file offset where
// the last complete record ends. Pass it to OpenWriterAt to start appending
// right there.
func Recover(path string, fn func(Record) error) (validBytes int64, lastSeq uint64, err error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()

	r := bufio.NewReader(f)
	for {
		rec, size, err := readFrame(r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, errCorruptTail) {
				if off, found := validFrameAfter(f, validBytes+1, lastSeq); found {
					return validBytes, lastSeq, fmt.Errorf("%w: bad record at byte %d, valid record at byte %d", ErrCorruptMidLog, validBytes, off)
				}
				if errors.Is(err, errCorruptTail) {
					return validBytes, lastSeq, fmt.Errorf("%w at byte %d", ErrCorruptTail, validBytes)
				}
				break
			}
			return validBytes, lastSeq, err
		}
		if lastSeq != 0 && rec.Seq != lastSeq+1 {
			return validBytes, lastSeq, fmt.Errorf("%w: got %d after %d", ErrInvalidSequence, rec.Seq, lastSeq)
		}
		if err := fn(rec); err != nil {
			return validBytes, lastSeq, err
		}
		validBytes += size
		lastSeq = rec.Seq
	}
	return validBytes, lastSeq, nil
}

// validFrameAfter looks for a well-formed record anywhere at or after
// offset from, with a sequence number above lastSeq. It tries every byte
// offset, so it is slow on a large tail, but it only runs when recovery
// has already hit a bad record.
func validFrameAfter(f *os.File, from int64, lastSeq uint64) (int64, bool) {
	info, err := f.Stat()
	if err != nil {
		return 0, false
	}
	remaining := max(info.Size()-from, 0)
	// Never allocate an attacker/corruption-controlled multi-gigabyte tail.
	// For a larger tail, fail closed as mid-log corruption and leave the WAL
	// untouched for operator recovery.
	const maxCorruptionScan = int64(64 << 20)
	if remaining > maxCorruptionScan {
		return from, true
	}
	rest := make([]byte, int(remaining))
	if _, err := f.ReadAt(rest, from); err != nil && !errors.Is(err, io.EOF) {
		return 0, false
	}
	for i := 0; i+8 <= len(rest); i++ {
		length := int(binary.LittleEndian.Uint32(rest[i : i+4]))
		if length < 4 || length > maxRecordLen || i+4+length > len(rest) {
			continue
		}
		payload := rest[i+8 : i+4+length]
		if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(rest[i+4:i+8]) {
			continue
		}
		if rec, err := decodePayload(payload); err == nil && rec.Seq > lastSeq {
			return from + int64(i), true
		}
	}
	return 0, false
}

func readRecord(r *bufio.Reader) (Record, error) {
	rec, _, err := readFrame(r)
	return rec, err
}

// readFrame reads one record and returns its size on disk.
func readFrame(r *bufio.Reader) (Record, int64, error) {
	header := make([]byte, 8)
	if _, err := io.ReadFull(r, header); err != nil {
		return Record{}, 0, err
	}
	length := binary.LittleEndian.Uint32(header[0:4])
	wantCRC := binary.LittleEndian.Uint32(header[4:8])
	if length < 4 || length > maxRecordLen {
		return Record{}, 0, errCorruptTail
	}

	payload := make([]byte, length-4)
	if _, err := io.ReadFull(r, payload); err != nil {
		if errors.Is(err, io.EOF) {
			return Record{}, 0, io.ErrUnexpectedEOF
		}
		return Record{}, 0, err
	}
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return Record{}, 0, errCorruptTail
	}
	rec, err := decodePayload(payload)
	return rec, 8 + int64(len(payload)), err
}

// Follow behaves like Replay but never stops at end-of-file: after
// delivering every currently-available complete record with Seq >
// fromSeq, it polls at pollInterval for more, until ctx is cancelled or
// fn returns an error. It's the leader side of WAL replication (see
// internal/cluster/replication) — a follower streams a shard's writes
// live off the leader's own WAL file, the same durable source of truth
// restart/replay already trusts, rather than a separate in-memory
// broadcast that could silently drop a record a slow or disconnected
// follower never saw.
//
// It reads via absolute-offset ReadAt on the file, not the buffered
// sequential Reader Replay uses, so it doesn't have to track how many
// bytes a bufio.Reader silently buffered ahead of what's actually been
// parsed (which would need unreading on a partial record).
//
// Engine.Snapshot rotates the WAL file when it runs (see engine.go):
// rather than truncating the file Follow already has open — which would
// race a fast truncate-then-immediate-rewrite past size-based detection,
// since the file could coincidentally be back to (or past) the same size
// before Follow's next poll ever observes it having shrunk — it writes
// the new, empty WAL to a temp path and renames it into place, giving the
// post-snapshot file a genuinely new identity at the same path. Follow
// checks path's current identity against the fd it has open every
// iteration (os.SameFile, an inode/device comparison, not a size guess);
// on a mismatch it reopens path fresh and resets its offset to 0 — the
// same non-racy rotation-following pattern `tail -F` uses, and unlike a
// size comparison it can't be fooled by the new file happening to reach
// the same length. The old, now-unlinked file stays fully readable
// through the fd Follow already had on it until that reopen happens, so
// no record in flight is ever lost, only possibly read a little late.
//
// A newly Follow-ing reader whose fromSeq predates the oldest record
// still physically present in the WAL file (the leader already
// snapshotted past it) will simply see no records for that range — those
// writes only still exist in the leader's snapshot, not its WAL, and
// getting them requires transferring that snapshot first (see
// replication.Bootstrap), not something Follow can serve from a WAL file
// alone.
//
// changed, if not nil, returns a channel that closes when the log next
// changes (see engine.Engine.WALChanged). Follow then wakes on writes right
// away and pollInterval is only a fallback.
func Follow(ctx context.Context, path string, fromSeq uint64, pollInterval time.Duration, changed func() <-chan struct{}, fn func(Record) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return FollowOpened(ctx, path, f, fromSeq, pollInterval, changed, nil, fn)
}

// FollowOpened is Follow starting from an already-open file descriptor. It
// lets a caller atomically decide that WAL streaming is sufficient and open
// that exact WAL before snapshot rotation can replace the path.
//
// idle, when set, runs each time Follow has passed every record written
// so far and is about to wait for more: a network stream flushes there,
// so a backlog goes out in large writes and a live write goes out at once.
func FollowOpened(ctx context.Context, path string, f *os.File, fromSeq uint64, pollInterval time.Duration, changed func() <-chan struct{}, idle func() error, fn func(Record) error) error {
	// A closure, not a bound method value: f is reassigned on rotation
	// below, and this must close whichever file is current when Follow
	// returns, not the one open when the defer statement ran.
	defer func() { _ = f.Close() }()

	var offset int64
	header := make([]byte, 8)
	var wake <-chan struct{}
	wait := func() error {
		if idle != nil {
			if err := idle(); err != nil {
				return err
			}
		}
		return waitOrDone(ctx, pollInterval, wake)
	}
	for {
		wake = nil
		if changed != nil {
			wake = changed()
		}
		n, err := f.ReadAt(header, offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if n < len(header) {
			// Drain the current descriptor before following a rotation. This is
			// essential when the caller atomically opened the pre-snapshot WAL:
			// switching at the top of the loop could skip its unread tail.
			if pathInfo, statErr := os.Stat(path); statErr == nil {
				if fdInfo, fdErr := f.Stat(); fdErr == nil && !os.SameFile(fdInfo, pathInfo) {
					if next, openErr := os.Open(path); openErr == nil {
						_ = f.Close()
						f = next
						offset = 0
						continue
					}
				}
			}
			if err := wait(); err != nil {
				return err
			}
			continue
		}

		length := binary.LittleEndian.Uint32(header[0:4])
		wantCRC := binary.LittleEndian.Uint32(header[4:8])
		if length < 4 || length > maxRecordLen {
			// Only reachable via a torn concurrent write of the length
			// prefix itself (the whole frame is written in one syscall,
			// so this is rare) — treated as "not written yet", same as a
			// short header read, rather than fatal: Follow always assumes
			// more may still be coming.
			if err := wait(); err != nil {
				return err
			}
			continue
		}

		payload := make([]byte, length-4)
		pn, err := f.ReadAt(payload, offset+int64(len(header)))
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if pn < len(payload) || crc32.ChecksumIEEE(payload) != wantCRC {
			if err := wait(); err != nil {
				return err
			}
			continue
		}

		rec, err := decodePayload(payload)
		if err != nil {
			if err := wait(); err != nil {
				return err
			}
			continue
		}

		offset += int64(len(header) + len(payload))
		if rec.Seq > fromSeq {
			if err := fn(rec); err != nil {
				return err
			}
			fromSeq = rec.Seq
		}
	}
}

// waitOrDone waits for d, for wake to close, or for ctx to end.
func waitOrDone(ctx context.Context, d time.Duration, wake <-chan struct{}) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-wake:
	case <-t.C:
	}
	return nil
}

// SumAt returns the frame checksum (the CRC32 of the encoded payload,
// which covers seq, op, id, vector and extra) of the record numbered seq in
// the log at path. found is false when no complete record has that
// number, for example because a snapshot already rotated it out. The log
// may be appended to while this runs; a partial frame at the end simply
// ends the scan.
func SumAt(path string, seq uint64) (sum uint32, found bool, err error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer f.Close()
	return SumAtFile(f, seq)
}

// SumAtFile is SumAt over an already-open WAL without changing its file
// offset, so it can be followed from the same descriptor afterward.
func SumAtFile(f *os.File, seq uint64) (sum uint32, found bool, err error) {
	r := bufio.NewReader(io.NewSectionReader(f, 0, math.MaxInt64))
	header := make([]byte, 8)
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
		crc := binary.LittleEndian.Uint32(header[4:8])
		if crc32.ChecksumIEEE(payload) != crc {
			return 0, false, nil
		}
		rec, err := decodePayload(payload)
		if err != nil {
			return 0, false, nil
		}
		if rec.Seq == seq {
			return crc, true, nil
		}
		if rec.Seq > seq {
			return 0, false, nil
		}
	}
}
