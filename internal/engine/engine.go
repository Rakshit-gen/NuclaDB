// Package engine wires the HNSW graph, write-ahead log, and on-disk
// snapshot together into a single durable, queryable database: every
// mutation is WAL-logged before it touches the graph, and a snapshot lets
// restart skip replaying the log from empty.
package engine

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/index/hnsw"
	"github.com/Rakshit-gen/nucladb/internal/storage/segment"
	"github.com/Rakshit-gen/nucladb/internal/storage/wal"
)

var ErrNotFound = errors.New("engine: id not found")

// Metadata limits. Quotas count vectors, not bytes, so without these one
// vector could carry megabytes of metadata.
const (
	MaxMetadataKeys  = 64
	MaxMetadataBytes = 16 << 10
)

// ErrMetadataTooLarge is returned when metadata has more than
// MaxMetadataKeys keys or more than MaxMetadataBytes of keys and values.
// ErrBadMetadata is returned for a malformed typed metadata value.
var ErrBadMetadata = errors.New("engine: bad metadata")

var ErrMetadataTooLarge = fmt.Errorf("engine: metadata is limited to %d keys and %d bytes", MaxMetadataKeys, MaxMetadataBytes)

const (
	snapshotFile = "snapshot.bin"
	metadataFile = "metadata.json"
	walFile      = "wal.log"
	installFile  = "snapshot.install.json"
)

// Engine is a single-node, durable vector database: HNSW search over an
// in-memory graph, with every write made crash-safe via the WAL before
// it's applied, and periodic snapshots to keep restart fast.
//
// mu serializes all mutating operations (Insert, Delete, Snapshot) so the
// WAL, the graph, and the metadata map can never diverge from each other —
// the graph has its own finer-grained internal lock for search
// concurrency, but write ordering across all three needs a single writer.
//
// graph is an atomic pointer, not a mu-guarded field: Search only ever
// reads it, and gating every search on the writer's Mutex just to copy a
// pointer serialized the read path under concurrency for no reason.
// LoadSnapshot (the only reassignment) still holds mu, so it can't race a
// concurrent Insert.
type Engine struct {
	mu sync.Mutex
	// snapMu serializes snapshots, which drop mu while writing files. Taken
	// before mu, never after.
	snapMu sync.Mutex
	// qmu guards queue and flushing, the group commit state for Insert and
	// Delete.
	qmu      sync.Mutex
	queue    []*pendingOp
	flushing bool

	dir string
	cfg hnsw.Config

	graph atomic.Pointer[hnsw.Graph]
	// applying is odd while a write, holding mu, changes the graph and
	// then the metadata, so Get can tell it read one write's vector and
	// another's metadata.
	applying    atomic.Uint64
	w           *wal.Writer
	syncEvery   time.Duration // > 0: the WAL fsyncs on a timer (SetSyncInterval)
	seq         uint64
	snapshotSeq uint64 // the seq the on-disk snapshot currently reflects
	// histBase is a WAL history (see history.go) at or after snapshotSeq,
	// from which the history through any later record can be computed.
	histBase historyBase
	// walRetention bounds the WAL archives kept for catching up replicas
	// (archive.go). Guarded by mu.
	walRetention int64

	metaMu   sync.RWMutex
	metadata map[uint64]map[string]string
	// filters indexes metadata for eq, in, exists and range filters, so a
	// filtered search can see how selective its filter is.
	filters *filterIndex
	// keyword indexes texts for BM25 and sparse vectors (see keyword.go).
	keyword *keywordIndex

	// named holds a graph per vector name (see named.go). namedMu guards
	// the map; each graph has its own locks.
	namedMu sync.RWMutex
	named   map[string]*hnsw.Graph

	exactFilterLimit atomic.Int64

	// walChanged is closed and replaced every time the WAL gains records
	// or is rotated, so a replication stream can wait for it instead of
	// polling the file.
	walChanged atomic.Pointer[chan struct{}]
}

// Open loads dir's snapshot (if any), replays any WAL records written
// since that snapshot, and returns a ready-to-use Engine. A brand-new,
// empty dir produces an empty database.
func Open(dir string, cfg hnsw.Config) (*Engine, error) {
	return openEngine(dir, cfg, func() error { return syncDir(dir) })
}

func openEngine(dir string, cfg hnsw.Config, syncParent func() error) (*Engine, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := recoverSnapshotInstall(dir); err != nil {
		return nil, err
	}

	if cfg.PQ || cfg.SQ {
		cfg.VectorDir = dir // full vectors in a file; see hnsw.Config
	}
	snapshotPath := filepath.Join(dir, snapshotFile)
	walPath := filepath.Join(dir, walFile)

	g, snapshotSeq, err := segment.Load(snapshotPath, cfg)
	if err != nil {
		return nil, corrupt(snapshotFile, err)
	}
	metadata, err := loadMetadata(filepath.Join(dir, metadataFile))
	if err == nil && snapshotSeq > 0 && !fileExists(filepath.Join(dir, metadataFile)) {
		// Snapshot always writes metadata.json first, so a snapshot
		// without one has lost every vector's metadata.
		err = errors.New("missing, but the snapshot needs it")
	}
	if err != nil {
		return nil, corrupt(metadataFile, err)
	}

	// Replayed inserts are queued and applied with InsertBatch, so a long
	// WAL rebuilds on every core. A delete flushes the queue first, keeping
	// the graph's operations in log order.
	var pendingIDs []uint64
	var pendingVecs [][]float32
	flush := func() error {
		err := g.InsertBatch(pendingIDs, pendingVecs)
		pendingIDs, pendingVecs = pendingIDs[:0], pendingVecs[:0]
		return err
	}

	base, haveBase, err := loadHistoryBase(dir)
	if err != nil {
		return nil, err
	}
	haveBase = haveBase && base.seq >= snapshotSeq
	hist := base.hash

	lastSeq := snapshotSeq
	walBytes, _, err := wal.Recover(walPath, func(rec wal.Record) error {
		if haveBase && rec.Seq > base.seq {
			hist = wal.RecordHistory(hist, rec)
		}
		if rec.Seq <= snapshotSeq {
			// Already reflected in the snapshot we just loaded.
			return nil
		}
		if rec.Seq != lastSeq+1 {
			return fmt.Errorf("%w: got %d after snapshot sequence %d", wal.ErrInvalidSequence, rec.Seq, lastSeq)
		}
		switch rec.Op {
		case wal.OpInsert, wal.OpMeta:
			if rec.Op == wal.OpInsert {
				pendingIDs = append(pendingIDs, rec.ID)
				pendingVecs = append(pendingVecs, rec.Vector)
			}
			if len(rec.Extra) > 0 {
				var m map[string]string
				if err := json.Unmarshal(rec.Extra, &m); err != nil {
					return err
				}
				metadata[rec.ID] = m
			} else {
				delete(metadata, rec.ID)
			}
		case wal.OpDelete:
			if err := flush(); err != nil {
				return err
			}
			_ = g.Delete(rec.ID) // idempotent: fine if already absent
			delete(metadata, rec.ID)
		}
		lastSeq = rec.Seq
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		return nil, corrupt(walFile, err)
	}
	// A metadata update logged just before a concurrent delete of the same
	// id can leave metadata for an id the graph no longer has.
	for id := range metadata {
		if _, ok := g.Get(id); !ok {
			delete(metadata, id)
		}
	}

	w, err := wal.OpenWriterAt(walPath, lastSeq, walBytes)
	if err != nil {
		return nil, err
	}
	if !haveBase || base.seq > lastSeq {
		// No history to continue (a log from before histories, or one
		// that lost its tail since the base was saved): start a new one.
		base = newHistory(lastSeq)
		hist = base.hash
		if err := saveHistoryBase(dir, base); err != nil {
			_ = w.Close()
			return nil, err
		}
		removeArchives(dir) // they continue a history this log left

	}
	w.SetHistory(hist)

	if err := syncParent(); err != nil {
		_ = w.Close()
		return nil, err
	}

	e := &Engine{
		dir:         dir,
		cfg:         cfg,
		w:           w,
		seq:         lastSeq,
		snapshotSeq: snapshotSeq,
		histBase:    base,
		metadata:    metadata,
		filters:     newFilterIndex(metadata),
		keyword:     newKeywordIndex(metadata),
	}
	e.exactFilterLimit.Store(DefaultExactFilterLimit)
	e.graph.Store(g)
	e.named = e.buildNamed(metadata)
	ch := make(chan struct{})
	e.walChanged.Store(&ch)
	return e, nil
}

// SetExactFilterLimit changes the filter size up to which Search scores the
// matching vectors directly instead of walking the graph.
func (e *Engine) SetExactFilterLimit(n int) {
	e.exactFilterLimit.Store(int64(n))
}

// SetSyncInterval makes the WAL fsync every d instead of on every write
// (see wal.Writer.SyncEvery): much faster single writes, at the cost of
// losing up to about d of acknowledged writes if the machine crashes.
func (e *Engine) SetSyncInterval(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.syncEvery = d
	e.w.SyncEvery(d)
}

// Insert durably upserts id -> (vector, metadata). metadata may be nil.
//
// Concurrent Inserts are group committed: the first caller becomes the
// leader and logs every insert queued behind it with one shared fsync (the
// same path InsertBatch takes). A caller still returns only once its own
// record is durable and applied. Under one writer this is one fsync per
// insert, same as before; under N concurrent writers it is roughly one per
// round instead of N.
var ErrSequenceChanged = errors.New("tenant sequence changed; read the vector again")

func (e *Engine) Insert(id uint64, vector []float32, metadata map[string]string) error {
	return e.insert(id, vector, metadata, nil)
}

func (e *Engine) insert(id uint64, vector []float32, metadata map[string]string, expected *uint64) error {
	if err := validateStoredVector(vector, e.cfg); err != nil {
		return err
	}
	if err := validateMetadata(metadata); err != nil {
		return err
	}
	if err := e.checkNamed(metadata); err != nil {
		return err
	}
	if err := e.checkOwner(id, metadata); err != nil {
		return err
	}
	var extra []byte
	if len(metadata) > 0 {
		b, err := json.Marshal(metadata)
		if err != nil {
			return err
		}
		extra = b
	}

	if expected != nil {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.seq != *expected {
			return ErrSequenceChanged
		}
		return e.commitLocked([]wal.Record{{Op: wal.OpInsert, ID: id, Vector: vector, Extra: extra}}, []map[string]string{metadata})
	}

	return e.group(&pendingOp{
		rec:  wal.Record{Op: wal.OpInsert, ID: id, Vector: vector, Extra: extra},
		meta: cloneMetadata(metadata),
		done: make(chan groupResult, 1),
	})
}

// group queues p for the next group commit and returns once it is durable
// and applied. The first caller in becomes the leader and commits every op
// queued behind it with one shared fsync.
func (e *Engine) group(p *pendingOp) error {
	e.qmu.Lock()
	e.queue = append(e.queue, p)
	lead := !e.flushing
	e.flushing = true
	e.qmu.Unlock()

	if !lead {
		r := <-p.done
		if !r.lead {
			return r.err
		}
	}

	e.qmu.Lock()
	group := e.queue
	e.queue = nil
	e.qmu.Unlock()

	records := make([]wal.Record, 0, len(group))
	metas := make([]map[string]string, 0, len(group))
	e.mu.Lock()
	// UpdateMetadata checked its id before queueing. A delete committed
	// since, or earlier in this group, means there is nothing to update.
	g := e.graph.Load()
	stored := map[uint64]bool{}
	gone := map[*pendingOp]bool{}
	for _, q := range group {
		id := q.rec.ID
		if q.rec.Op == wal.OpMeta {
			has, seen := stored[id]
			if !seen {
				_, has = g.Get(id)
			}
			if !has {
				gone[q] = true
				continue
			}
		} else {
			stored[id] = q.rec.Op == wal.OpInsert
		}
		records, metas = append(records, q.rec), append(metas, q.meta)
	}
	var err error
	if len(records) > 0 {
		err = e.commitLocked(records, metas)
	}
	e.mu.Unlock()
	result := func(q *pendingOp) error {
		if gone[q] {
			return ErrNotFound
		}
		return err
	}

	for _, q := range group {
		if q != p {
			q.done <- groupResult{err: result(q)}
		}
	}

	// Hand leadership to the next waiter instead of looping here, so one
	// caller never gets stuck flushing everyone else's writes.
	e.qmu.Lock()
	if len(e.queue) == 0 {
		e.flushing = false
	} else {
		e.queue[0].done <- groupResult{lead: true}
	}
	e.qmu.Unlock()
	return result(p)
}

type pendingOp struct {
	rec  wal.Record
	meta map[string]string // inserts and metadata updates
	done chan groupResult  // buffered, receives exactly one value
}

// groupResult is either a finished insert's error, or lead=true telling a
// waiter to flush the queue itself.
type groupResult struct {
	err  error
	lead bool
}

// InsertItem is one vector in an InsertBatch call, the same shape Insert
// takes for a single record.
type InsertItem struct {
	ID       uint64
	Vector   []float32
	Metadata map[string]string
}

// InsertBatch durably upserts every item as one group: the WAL records share
// a single fsync (see wal.Writer.AppendBatch) instead of one each. The
// durability guarantee is the same as calling Insert per item. An fsync per
// record is why building the 10K SIFT benchmark took 44s.
//
// The whole batch is made durable before any item touches the graph, so if
// the shared fsync fails nothing in the batch is applied.
func (e *Engine) InsertBatch(items []InsertItem) error {
	if len(items) == 0 {
		return nil
	}

	// Validate everything before logging anything. A record the graph
	// rejects would also be rejected on replay, and Open would fail forever.
	sizes := map[string]int{} // a batch starting a name must agree on its size
	for _, it := range items {
		if err := validateStoredVector(it.Vector, e.cfg); err != nil {
			return err
		}
		if err := validateMetadata(it.Metadata); err != nil {
			return err
		}
		if err := e.checkNamed(it.Metadata); err != nil {
			return err
		}
		for name, v := range namedVectors(it.Metadata) {
			n := len(v) // base64 of a fixed number of floats has a fixed length
			if was, ok := sizes[name]; ok && was != n {
				return fmt.Errorf("%w: %q vectors of different sizes in one batch", ErrBadNamedVector, name)
			}
			sizes[name] = n
		}
		if err := e.checkOwner(it.ID, it.Metadata); err != nil {
			return err
		}
	}

	records := make([]wal.Record, len(items))
	metas := make([]map[string]string, len(items))
	for i, it := range items {
		metas[i] = cloneMetadata(it.Metadata)
		var extra []byte
		if len(it.Metadata) > 0 {
			b, err := json.Marshal(it.Metadata)
			if err != nil {
				return err
			}
			extra = b
		}
		records[i] = wal.Record{Op: wal.OpInsert, ID: it.ID, Vector: it.Vector, Extra: extra}
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	return e.commitLocked(records, metas)
}

// commitLocked logs records with one fsync, then applies them to the graph
// in the same order. Runs of inserts go through InsertBatch; a delete ends
// the run so the graph sees operations in log order. metas[i] is record
// i's metadata. Records must already be validated. Caller holds e.mu.
func (e *Engine) commitLocked(records []wal.Record, metas []map[string]string) error {
	seqs, err := e.w.AppendBatch(records)
	if err != nil {
		return err
	}
	e.notifyWAL()
	e.applying.Add(1)
	defer e.applying.Add(1)

	g := e.graph.Load()
	var ids []uint64
	var vectors [][]float32
	flush := func() error {
		err := g.InsertBatch(ids, vectors)
		ids, vectors = ids[:0], vectors[:0]
		return err
	}
	for _, rec := range records {
		switch rec.Op {
		case wal.OpInsert:
			ids = append(ids, rec.ID)
			vectors = append(vectors, rec.Vector)
		case wal.OpDelete:
			if err := flush(); err != nil {
				return err
			}
			_ = g.Delete(rec.ID)
		}
	}
	if err := flush(); err != nil {
		return err
	}
	for i, rec := range records {
		if _, ok := g.Get(rec.ID); ok || rec.Op == wal.OpDelete {
			e.setMeta(rec.ID, metas[i])
		}
	}
	e.seq = seqs[len(seqs)-1]
	return nil
}

// UpdateMetadata durably replaces id's metadata without touching its
// vector. nil or empty clears it. Returns ErrNotFound if id isn't stored.
func (e *Engine) UpdateMetadata(id uint64, metadata map[string]string) error {
	if err := validateMetadata(metadata); err != nil {
		return err
	}
	if e.CountNew([]uint64{id}) == 1 {
		return ErrNotFound
	}
	if err := e.checkOwner(id, metadata); err != nil {
		return err
	}
	// Replacing metadata keeps the text, sparse and named vectors.
	// Known limit: read before the write is queued, like checkOwner, so an
	// insert of the same id racing this can have them replaced.
	e.metaMu.RLock()
	for k, v := range e.metadata[id] {
		if _, set := metadata[k]; !set && separatelyIndexed(k) {
			metadata = withKey(metadata, k, v)
		}
	}
	e.metaMu.RUnlock()
	// The kept fields count too: the merged record must fit as an insert
	// of it would.
	if err := validateMetadata(metadata); err != nil {
		return err
	}
	if err := e.checkNamed(metadata); err != nil {
		return err
	}
	var extra []byte
	if len(metadata) > 0 {
		b, err := json.Marshal(metadata)
		if err != nil {
			return err
		}
		extra = b
	}
	return e.group(&pendingOp{
		rec:  wal.Record{Op: wal.OpMeta, ID: id, Extra: extra},
		meta: cloneMetadata(metadata),
		done: make(chan groupResult, 1),
	})
}

// applyMeta applies a replicated OpMeta record. Caller holds e.mu.
func (e *Engine) applyMeta(rec wal.Record) error {
	var m map[string]string
	if len(rec.Extra) > 0 {
		if err := json.Unmarshal(rec.Extra, &m); err != nil {
			return err
		}
	}
	if _, ok := e.graph.Load().Get(rec.ID); ok {
		e.setMeta(rec.ID, m)
	}
	return nil
}

// Delete durably removes id. It is not an error to delete an id that was
// already deleted or never existed; nothing is logged for one, so it costs
// no fsync. Concurrent deletes and inserts share group commits.
func (e *Engine) Delete(id uint64) error {
	_, err := e.DeleteIfPresent(id)
	return err
}

// DeleteIfPresent is Delete that also reports whether id was stored. Two
// concurrent deletes of the same id can both report true.
func (e *Engine) DeleteIfPresent(id uint64) (bool, error) {
	if e.CountNew([]uint64{id}) == 1 {
		return false, nil
	}
	return true, e.group(&pendingOp{
		rec:  wal.Record{Op: wal.OpDelete, ID: id},
		done: make(chan groupResult, 1),
	})
}

// LastSeq returns the sequence number of the most recently applied
// operation — where a replication follower should resume from after a
// reconnect (see internal/cluster/replication).
func (e *Engine) LastSeq() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.seq
}

// RecordSum returns the WAL checksum of the record numbered seq, if it is
// still in this Engine's WAL. Replication compares it between leader and
// follower to catch two logs that agree on length but not on content.
// Known limit: scans the WAL from the start, fine at connect time; keep a
// seq -> offset index if reconnects over large WALs get slow.
func (e *Engine) RecordSum(seq uint64) (sum uint32, found bool, err error) {
	return wal.SumAt(e.WALPath(), seq)
}

// OpenWALForReplication atomically checks whether a follower can resume
// from the live WAL and, when it can, opens that exact WAL before releasing
// the snapshot-rotation lock. needSnapshot is true when the follower must
// receive a fresh snapshot instead.
func (e *Engine) OpenWALForReplication(fromSeq uint64, hasSum bool, sum uint32) (f *os.File, needSnapshot bool, err error) {
	e.snapMu.Lock()
	defer e.snapMu.Unlock()
	e.mu.Lock()
	snapshotSeq, lastSeq := e.snapshotSeq, e.seq
	e.mu.Unlock()
	if fromSeq < snapshotSeq || fromSeq > lastSeq {
		return nil, true, nil
	}
	f, err = os.Open(e.WALPath())
	if err != nil {
		return nil, false, err
	}
	if fromSeq == 0 {
		return f, false, nil
	}
	leaderSum, found, err := wal.SumAtFile(f, fromSeq)
	if err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if !found || !hasSum || leaderSum != sum {
		_ = f.Close()
		return nil, true, nil
	}
	return f, false, nil
}

// SnapshotSeq returns the sequence number the current on-disk snapshot
// reflects. A replication leader uses this to decide whether a follower
// requesting a given sequence can be served from the live WAL alone, or
// needs a full snapshot transfer first — see wal.Follow's doc comment on
// exactly where that boundary is.
func (e *Engine) SnapshotSeq() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.snapshotSeq
}

// WALChanged returns a channel that is closed the next time the WAL gains
// records or is rotated. Take it before reading the WAL, then wait on it
// if the read found nothing new.
func (e *Engine) WALChanged() <-chan struct{} {
	return *e.walChanged.Load()
}

func (e *Engine) notifyWAL() {
	ch := make(chan struct{})
	close(*e.walChanged.Swap(&ch))
}

// WALPath returns the path to this Engine's current WAL file, for a
// replication leader to stream via wal.Follow. The path itself is stable
// for the Engine's lifetime even though Snapshot rotates the file it
// points to (see wal.Follow's doc comment on how it handles that).
func (e *Engine) WALPath() string {
	return filepath.Join(e.dir, walFile)
}

// ApplyReplicated durably applies rec — a WAL record produced by another
// Engine, typically the leader of this shard — to this Engine's own WAL
// and graph, preserving its original sequence number rather than
// assigning a new one. This is how a replica follower stays in sync: it
// never originates writes, only ever applies what the leader already
// committed, in the same order and under the same sequence numbers, so a
// promoted-to-leader replica's WAL is byte-for-byte continuable.
func (e *Engine) ApplyReplicated(rec wal.Record) error {
	return e.ApplyReplicatedBatch([]wal.Record{rec})
}

// ApplyReplicatedBatch is ApplyReplicated for consecutive records, with one
// WAL fsync for all of them.
func (e *Engine) ApplyReplicatedBatch(recs []wal.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.w.AppendRecords(recs); err != nil {
		return err
	}
	e.notifyWAL()
	e.applying.Add(1)
	defer e.applying.Add(1)
	// Runs of inserts go through InsertBatch, as a local group commit
	// does, so a replica applies a burst on every core instead of one
	// insert at a time. Anything else ends the run, keeping log order.
	run := 0
	flush := func(end int) error {
		if run == end {
			return nil
		}
		ids := make([]uint64, 0, end-run)
		vecs := make([][]float32, 0, end-run)
		for _, rec := range recs[run:end] {
			ids = append(ids, rec.ID)
			vecs = append(vecs, rec.Vector)
		}
		if err := e.graph.Load().InsertBatch(ids, vecs); err != nil {
			return err
		}
		for _, rec := range recs[run:end] {
			var m map[string]string
			if len(rec.Extra) > 0 {
				if err := json.Unmarshal(rec.Extra, &m); err != nil {
					return err
				}
			}
			e.setMeta(rec.ID, m)
			e.seq = rec.Seq
		}
		run = end
		return nil
	}
	for i, rec := range recs {
		if rec.Op == wal.OpInsert {
			continue
		}
		if err := flush(i); err != nil {
			return err
		}
		if err := e.applyReplicatedLocked(rec); err != nil {
			return err
		}
		run = i + 1
	}
	return flush(len(recs))
}

// applyReplicatedLocked applies one record already in the WAL. Caller
// holds mu.
func (e *Engine) applyReplicatedLocked(rec wal.Record) error {
	switch rec.Op {
	case wal.OpInsert:
		if err := e.graph.Load().Insert(rec.ID, rec.Vector); err != nil {
			return err
		}
		var m map[string]string
		if len(rec.Extra) > 0 {
			if err := json.Unmarshal(rec.Extra, &m); err != nil {
				return err
			}
		}
		e.setMeta(rec.ID, m)
	case wal.OpDelete:
		_ = e.graph.Load().Delete(rec.ID)
		e.setMeta(rec.ID, nil)
	case wal.OpMeta:
		if err := e.applyMeta(rec); err != nil {
			return err
		}
	}

	e.seq = rec.Seq
	return nil
}

// OpenSnapshot forces a fresh Snapshot and opens the resulting
// snapshot.bin and metadata.json for reading, plus the sequence number
// they reflect. The caller streams and closes both. Used by
// internal/cluster/replication to bootstrap a follower that's too far
// behind for WAL streaming alone (see wal.Follow's doc comment on that
// boundary), the same role a base backup plays before streaming
// replication in Postgres. The open files stay readable even if a later
// snapshot replaces them on disk, since that is a rename over the path.
func (e *Engine) OpenSnapshot() (snapshot, metadata *os.File, seq uint64, err error) {
	// Holding snapMu keeps another snapshot from replacing the files
	// between the two opens.
	e.snapMu.Lock()
	defer e.snapMu.Unlock()
	return e.openSnapshotLocked()
}

// openSnapshotLocked is OpenSnapshot. Caller holds snapMu.
func (e *Engine) openSnapshotLocked() (snapshot, metadata *os.File, seq uint64, err error) {
	if err := e.snapshotLocked(); err != nil {
		return nil, nil, 0, err
	}

	snapshot, err = os.Open(filepath.Join(e.dir, snapshotFile))
	if err != nil {
		return nil, nil, 0, err
	}
	metadata, err = os.Open(filepath.Join(e.dir, metadataFile))
	if err != nil {
		snapshot.Close()
		return nil, nil, 0, err
	}
	return snapshot, metadata, e.SnapshotSeq(), nil
}

// LoadSnapshot replaces this Engine's entire state (graph, metadata and
// WAL) with the snapshot read from snapshotR and then metadataR, in that
// order. It's the follower side of OpenSnapshot: once loaded, WAL
// replication can resume live from seq, the same as if this Engine had
// just restarted from a local snapshot at that point. Both readers are
// copied to disk first without holding e.mu, so searches keep running
// during a large transfer; only the swap itself blocks them.
func (e *Engine) LoadSnapshot(snapshotR, metadataR io.Reader, seq uint64) error {
	// A leader that sent no history: start one only this copy has, so
	// the next history check resyncs it rather than trusting it.
	return e.LoadSnapshotWithHistory(snapshotR, metadataR, seq, newHistory(seq).hash)
}

// LoadSnapshotWithHistory is LoadSnapshot for a snapshot whose WAL history
// through seq is hash, so this copy continues the sender's history.
func (e *Engine) LoadSnapshotWithHistory(snapshotR, metadataR io.Reader, seq, hash uint64) error {
	e.snapMu.Lock()
	defer e.snapMu.Unlock()

	snapshotPath := filepath.Join(e.dir, snapshotFile)
	metadataPath := filepath.Join(e.dir, metadataFile)
	snapshotIn, metadataIn := snapshotPath+".incoming", metadataPath+".incoming"
	defer os.Remove(snapshotIn)
	defer os.Remove(metadataIn)
	if err := writeFileFrom(snapshotIn, snapshotR); err != nil {
		return err
	}
	if err := writeFileFrom(metadataIn, metadataR); err != nil {
		return err
	}

	// Fully validate both incoming files before they can replace known-good
	// state. A CRC-valid snapshot is also checked for graph invariants by the
	// segment loader.
	g, gotSeq, err := segment.Load(snapshotIn, e.cfg)
	if err != nil {
		return err
	}
	if gotSeq != seq {
		return fmt.Errorf("engine: loaded snapshot seq %d does not match expected %d", gotSeq, seq)
	}
	metadata, err := loadMetadata(metadataIn)
	if err != nil {
		return err
	}
	for id := range metadata {
		if _, ok := g.Get(id); !ok {
			delete(metadata, id)
		}
	}

	walPath := filepath.Join(e.dir, walFile)
	walIn := walPath + ".incoming"
	defer os.Remove(walIn)
	w, err := wal.CreateWriter(walIn, gotSeq)
	if err != nil {
		return err
	}
	w.SetHistory(hash)
	base := historyBase{seq: gotSeq, hash: hash}
	historyPath := filepath.Join(e.dir, historyFile)
	historyIn := historyPath + ".incoming"
	defer os.Remove(historyIn)
	if err := writeFileAtomic(historyIn, encodeHistoryBase(base)); err != nil {
		_ = w.Close()
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	targets := []installTarget{
		{live: snapshotPath, incoming: snapshotIn},
		{live: metadataPath, incoming: metadataIn},
		{live: walPath, incoming: walIn},
		{live: historyPath, incoming: historyIn},
	}
	if err := beginSnapshotInstall(e.dir, targets); err != nil {
		_ = w.Close()
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = w.Close()
			_ = recoverSnapshotInstall(e.dir)
		}
	}()
	for _, target := range targets {
		if target.original {
			if err := os.Rename(target.live, target.backup()); err != nil {
				return err
			}
		}
		if err := os.Rename(target.incoming, target.live); err != nil {
			return err
		}
	}
	if err := syncDir(e.dir); err != nil {
		return err
	}
	// Removing and syncing the marker is the commit point. Backups are only
	// cleaned afterward, so startup can always roll back a partial install.
	if err := os.Remove(filepath.Join(e.dir, installFile)); err != nil {
		return err
	}
	committed = true
	syncErr := syncDir(e.dir)
	if syncErr == nil {
		for _, target := range targets {
			_ = os.Remove(target.backup())
		}
	}

	_ = e.w.Close()
	e.applying.Add(1)
	defer e.applying.Add(1)
	e.graph.Store(g)
	e.w = w
	w.SyncEvery(e.syncEvery)
	e.seq = gotSeq
	e.snapshotSeq = gotSeq
	e.histBase = base
	removeArchives(e.dir) // another history's log
	e.metaMu.Lock()
	e.metadata = metadata
	e.filters = newFilterIndex(metadata)
	e.keyword = newKeywordIndex(metadata)
	e.metaMu.Unlock()
	named := e.buildNamed(metadata)
	e.namedMu.Lock()
	e.named = named
	e.namedMu.Unlock()
	e.notifyWAL()
	return syncErr
}

type installTarget struct {
	live, incoming string
	original       bool
}

func (t installTarget) backup() string { return t.live + ".install-backup" }

type installMarker struct {
	Original map[string]bool `json:"original"`
}

func beginSnapshotInstall(dir string, targets []installTarget) error {
	m := installMarker{Original: make(map[string]bool, len(targets))}
	for i := range targets {
		_, err := os.Stat(targets[i].live)
		targets[i].original = err == nil
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		m.Original[filepath.Base(targets[i].live)] = targets[i].original
		_ = os.Remove(targets[i].backup())
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(filepath.Join(dir, installFile), b); err != nil {
		return err
	}
	return nil
}

// recoverSnapshotInstall rolls back an install whose durable commit marker
// still exists. If no marker exists, leftover backups are harmless and are
// removed after the committed live files have won.
func recoverSnapshotInstall(dir string) error {
	markerPath := filepath.Join(dir, installFile)
	b, err := os.ReadFile(markerPath)
	if errors.Is(err, os.ErrNotExist) {
		for _, name := range []string{snapshotFile, metadataFile, walFile, historyFile} {
			_ = os.Remove(filepath.Join(dir, name) + ".install-backup")
			_ = os.Remove(filepath.Join(dir, name) + ".incoming")
		}
		return nil
	}
	if err != nil {
		return err
	}
	var m installMarker
	if err := json.Unmarshal(b, &m); err != nil {
		return fmt.Errorf("engine: invalid snapshot install marker: %w", err)
	}
	for _, name := range []string{snapshotFile, metadataFile, walFile, historyFile} {
		live := filepath.Join(dir, name)
		backup := live + ".install-backup"
		if m.Original[name] {
			if _, err := os.Stat(backup); err == nil {
				_ = os.Remove(live)
				if err := os.Rename(backup, live); err != nil {
					return fmt.Errorf("engine: restore %s: %w", name, err)
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		} else {
			_ = os.Remove(live)
			_ = os.Remove(backup)
		}
		_ = os.Remove(live + ".incoming")
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	if err := os.Remove(markerPath); err != nil {
		return err
	}
	return syncDir(dir)
}

// writeFileFrom copies r into a new file at path and fsyncs it.
func writeFileFrom(path string, r io.Reader) error {
	dir, name := filepath.Split(path)
	root, err := os.OpenRoot(filepath.Clean(dir))
	if err != nil {
		return err
	}
	defer root.Close()
	if err := root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// writeFileAtomic replaces path with data so that after a crash the file
// holds either the old contents or the new, never a torn or empty mix: the
// temp file is fsynced before the rename, and the directory after it so the
// rename itself is durable.
func writeFileAtomic(path string, data []byte) error {
	dir, name := filepath.Split(path)
	root, err := os.OpenRoot(filepath.Clean(dir))
	if err != nil {
		return err
	}
	defer root.Close()
	return writeRootFileAtomic(root, name, data)
}

func writeRootFileAtomic(root *os.Root, name string, data []byte) error {
	tmp := name + ".tmp-" + rand.Text()
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := root.Rename(tmp, name); err != nil {
		return err
	}
	return syncRoot(root)
}

func syncDir(dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return syncRoot(root)
}

func syncRoot(root *os.Root) error {
	d, err := root.Open(".")
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Result is one scored match from Search, including its metadata payload.
type Result struct {
	ID       uint64
	Distance float32
	Metadata map[string]string
}

// DefaultExactFilterLimit is the most filter matches Search scores by brute
// force up front. Below it, scanning the matches is exact and costs about as
// much as a graph walk; above it, the filter is broad enough that
// post-filtering the graph's candidates usually finds topK matches.
const DefaultExactFilterLimit = 4096

// DefaultEf is the search beam width used when a caller doesn't pick one.
// In the SIFT benchmark at topK=10, ef=10 gave recall 0.93 and ef=50 gave
// 0.996 at about 75% of the QPS.
const DefaultEf = 64

// Search returns up to topK nearest neighbors of query, optionally
// restricted to vectors whose metadata matches every filter.
//
// With a filter, Search first uses the filter index to count the vectors
// an eq, in, exists or range filter allows. A selective filter (up to the
// exact filter limit) is answered exactly by scoring just those vectors, so it can't come back
// short. A broad filter post-filters an overfetched graph search, widening
// ef and retrying a bounded number of times; if that still finds fewer
// than topK matches, it scores every match exactly.
func (e *Engine) Search(query []float32, topK, ef int, filters []Filter) ([]Result, error) {
	return e.SearchContext(context.Background(), query, topK, ef, filters)
}

// SearchContext is Search with cooperative cancellation in graph and exact
// scans, used by the network API when a client disconnects or times out.
func (e *Engine) SearchContext(ctx context.Context, query []float32, topK, ef int, filters []Filter) ([]Result, error) {
	// LoadSnapshot is the only thing that ever reassigns e.graph (Insert and
	// Delete mutate the existing graph in place under its own lock), so an
	// atomic load keeps Search off the writer's mutex.
	return e.searchGraph(ctx, e.graph.Load(), query, topK, ef, filters)
}

// searchGraph is SearchContext on graph, the main one or a named one.
func (e *Engine) searchGraph(ctx context.Context, graph *hnsw.Graph, query []float32, topK, ef int, filters []Filter) ([]Result, error) {
	if err := validateFiniteVector(query, graph.Config()); err != nil {
		return nil, err
	}
	if len(filters) > MaxFilters {
		return nil, fmt.Errorf("%w: at most %d filters per search", ErrBadFilter, MaxFilters)
	}
	for _, f := range filters {
		if err := f.validate(); err != nil {
			return nil, err
		}
	}
	if ef <= 0 {
		ef = DefaultEf
	}
	ef = max(ef, topK)

	pool := 0
	if len(filters) > 0 {
		// A filter matching much of the graph is cheaper to walk than to
		// scan: most nodes the walk visits match.
		limit := min(int(e.exactFilterLimit.Load()), graph.Len()/2)
		ids, n, ok := e.filterCandidates(graph, filters, limit)
		if ok {
			return e.exactSearch(ctx, graph, query, ids, topK)
		}
		pool = n
	}

	if len(filters) > 0 && !graph.Config().PQ {
		// Filter inside the graph walk: results take only matching nodes,
		// and the walk goes on through the others until it has ef matches.
		// When the matches sit far from the query, that walk can cover
		// much of the graph, so once it has cost about what an exact scan
		// of the filter's matches would, it stops and the scan runs
		// instead: never much more than twice the cheaper of the two.
		walk, stop := context.WithCancelCause(ctx)
		defer stop(nil)
		checked := 0
		e.metaMu.RLock()
		res, err := graph.SearchFilterContext(walk, query, topK, ef, func(id uint64) bool {
			if checked++; checked > pool/walkCostRatio {
				stop(errWalkTooLong)
			}
			return matchesFilters(e.metadata[id], filters)
		})
		e.metaMu.RUnlock()
		if errors.Is(context.Cause(walk), errWalkTooLong) {
			ids, _, _ := e.filterCandidates(graph, filters, math.MaxInt)
			return e.exactSearch(ctx, graph, query, ids, topK)
		}
		if err != nil {
			return nil, err
		}
		return e.withMetadata(res), nil
	}

	// The pq index can't filter during its search: overfetch, filter the
	// candidates, and widen until enough match.
	overfetch := ef
	if len(filters) > 0 {
		overfetch = ef * 4
	}
	const maxAttempts = 3
	var candidates []hnsw.SearchResult
	for attempt := 0; attempt < maxAttempts; attempt++ {
		res, err := graph.SearchContext(ctx, query, overfetch, overfetch)
		if err != nil {
			return nil, err
		}
		candidates = res

		matched := e.filterMatches(candidates, filters, topK)
		if len(matched) >= topK || len(candidates) < overfetch {
			// Either we have enough, or we've exhausted the whole graph
			// (fewer candidates returned than requested) so widening
			// further can't help.
			return matched, nil
		}
		overfetch *= 4
	}
	// The filter matched few of the graph's nearest vectors. Score all of
	// its matches instead, so the caller still gets topK when they exist.
	ids, _, _ := e.filterCandidates(graph, filters, math.MaxInt)
	return e.exactSearch(ctx, graph, query, ids, topK)
}

// errWalkTooLong stops a filtered graph walk that has cost more than an
// exact scan would; see SearchContext.
// walkCostRatio is roughly how many exact-scan checks one filter check
// in the graph walk costs, since each walked node also scores its
// neighbors. Measured on 80K clustered vectors: 4 kept recall at 1.0 and
// cost within 1.3x of the faster path, for filters both clustered away
// from the query and spread through it.
const walkCostRatio = 4

var errWalkTooLong = errors.New("filtered walk passed the exact-scan cost")

func (e *Engine) exactSearch(ctx context.Context, g *hnsw.Graph, query []float32, ids []uint64, topK int) ([]Result, error) {
	res, err := g.ExactSearchContext(ctx, query, ids, topK)
	if err != nil {
		return nil, err
	}
	return e.withMetadata(res), nil
}

// filterCandidates returns the ids matching every filter, if the most
// selective indexed filter allows at most limit ids. ok is false when the
// filters are too broad for an exact scan. With no usable index, only an
// unlimited call scans, and it checks every stored id. pool is how many
// ids an exact scan would check: the smallest indexed filter's size, or
// every stored id.
//
// eq, in and exists are sized in full. A range filter is sized only up to
// the smaller of limit and the best so far, and gives up at once when it
// spans more distinct values than that, so a broad range costs a binary
// search rather than a walk over its values.
func (e *Engine) filterCandidates(g *hnsw.Graph, filters []Filter, limit int) (ids []uint64, pool int, ok bool) {
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()

	var best []map[uint64]struct{}
	bestSize, bestFilter := -1, -1
	consider := func(i int, cap int) {
		if sets, size, ok := e.filters.sets(filters[i], cap); ok && (bestSize < 0 || size < bestSize) {
			best, bestSize, bestFilter = sets, size, i
		}
	}
	for i, f := range filters {
		if f.Op == OpEq || f.Op == OpIn || f.Op == OpExists {
			consider(i, math.MaxInt)
		}
	}
	for i, f := range filters {
		if f.Op >= OpGt && f.Op <= OpLte {
			cap := g.Len()
			if bestSize >= 0 {
				cap = bestSize
			}
			consider(i, min(cap, limit))
		}
	}

	pool = bestSize
	if pool < 0 {
		pool = g.Len()
	}
	var check []uint64
	switch {
	case bestSize >= 0 && bestSize <= limit:
		check = make([]uint64, 0, bestSize)
		var seen map[uint64]struct{}
		if len(best) > 1 { // a list value can sit in several sets
			seen = make(map[uint64]struct{}, bestSize)
		}
		for _, set := range best {
			for id := range set {
				if seen != nil {
					if _, dup := seen[id]; dup {
						continue
					}
					seen[id] = struct{}{}
				}
				check = append(check, id)
			}
		}
	case bestSize < 0 && limit == math.MaxInt:
		check = g.IDs()
		bestFilter = -1
	default:
		return nil, pool, false
	}
	// An eq, in or exists set holds exactly the ids its filter matches, so
	// only the other filters need each id's metadata.
	rest := filters
	if bestFilter >= 0 && slices.Contains([]FilterOp{OpEq, OpIn, OpExists}, filters[bestFilter].Op) {
		rest = slices.Delete(slices.Clone(filters), bestFilter, bestFilter+1)
	}
	if len(rest) == 0 {
		return check, pool, true
	}
	ids = check[:0]
	for _, id := range check {
		if matchesFilters(e.metadata[id], rest) {
			ids = append(ids, id)
		}
	}
	return ids, pool, true
}

func (e *Engine) withMetadata(res []hnsw.SearchResult) []Result {
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	out := make([]Result, len(res))
	for i, r := range res {
		out[i] = Result{ID: r.ID, Distance: r.Distance, Metadata: cloneMetadata(e.metadata[r.ID])}
	}
	return out
}

func (e *Engine) filterMatches(candidates []hnsw.SearchResult, filters []Filter, topK int) []Result {
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()

	if topK <= 0 {
		return nil
	}
	// Filters can discard most candidates. Grow only as matches are found.
	out := []Result{}
	for _, c := range candidates {
		md := e.metadata[c.ID]
		if !matchesFilters(md, filters) {
			continue
		}
		out = append(out, Result{ID: c.ID, Distance: c.Distance, Metadata: cloneMetadata(md)})
		if len(out) == topK {
			break
		}
	}
	return out
}

// setMeta replaces id's metadata (nil or empty clears it) and keeps the
// filter and keyword indexes in step.
func (e *Engine) setMeta(id uint64, md map[string]string) {
	e.metaMu.Lock()
	old := e.metadata[id]
	e.keyword.remove(id, old)
	e.filters.remove(id, old)
	if len(md) == 0 {
		delete(e.metadata, id)
	} else {
		e.metadata[id] = cloneMetadata(md)
		e.keyword.add(id, md)
		e.filters.add(id, md)
	}
	e.metaMu.Unlock()
	e.setNamed(id, old, md)
}

// Snapshot writes the current graph and metadata to disk and rotates the
// WAL, since everything in it up to the snapshot's sequence number is now
// captured in the snapshot. Called periodically in the background (see
// cmd/nucladbd) and once more on clean shutdown.
//
// Writes are blocked only while the state is copied and while the WAL is
// rotated, not while the snapshot is written and fsynced.
func (e *Engine) Snapshot() error {
	e.snapMu.Lock()
	defer e.snapMu.Unlock()
	return e.snapshotLocked()
}

// snapshotLocked is Snapshot. Caller holds snapMu, not mu.
// Known limit: the copy under mu is O(vectors); copy-on-write graph pages if
// that pause starts to matter for very large tenants.
func (e *Engine) snapshotLocked() error {
	e.mu.Lock()
	if err := e.compactLocked(); err != nil {
		e.mu.Unlock()
		return err
	}
	g := e.graph.Load()
	seq := e.seq
	walSeq, hist := e.w.History()
	if walSeq != seq {
		e.mu.Unlock()
		return fmt.Errorf("engine: WAL is at %d but the graph at %d", walSeq, seq)
	}
	nodes, entryPoint, maxLevel, hasEntry := g.Snapshot()
	e.metaMu.RLock()
	metaJSON, err := encodeMetadata(e.metadata)
	e.metaMu.RUnlock()
	var walOffset int64
	if err == nil {
		walOffset, err = e.w.Size()
	}
	e.mu.Unlock()
	if err != nil {
		return err
	}

	// Metadata goes first. Replay skips every WAL record at or below the
	// snapshot's seq, so if the graph snapshot landed and a crash hit before
	// metadata.json did, the metadata for those records was gone for good.
	// In this order a crash in between leaves metadata newer than the graph,
	// and replaying the WAL on top of it is harmless: each record sets or
	// clears its id's metadata outright.
	if err := writeFileAtomic(filepath.Join(e.dir, metadataFile), metaJSON); err != nil {
		return err
	}
	// The history base goes before the graph: a base newer than the
	// snapshot is still valid on restart, since the WAL isn't rotated yet.
	base := historyBase{seq: seq, hash: hist}
	if err := saveHistoryBase(e.dir, base); err != nil {
		return err
	}
	if err := segment.SaveState(filepath.Join(e.dir, snapshotFile), g.Config(), nodes, entryPoint, maxLevel, hasEntry, seq); err != nil {
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.rotateWALLocked(seq, walOffset); err != nil {
		return err
	}
	e.histBase = base
	return nil
}

// rotateWALLocked replaces the WAL with one holding only what was appended
// after byte offset from, i.e. the records after seq, which the snapshot
// just written doesn't cover. Caller holds mu.
func (e *Engine) rotateWALLocked(seq uint64, from int64) error {
	walPath := filepath.Join(e.dir, walFile)
	tmpPath := walPath + ".new"
	if err := copyTail(walPath, tmpPath, from); err != nil {
		return err
	}
	w, err := wal.OpenWriter(tmpPath, e.seq)
	if err != nil {
		return err
	}
	_, hist := e.w.History()
	w.SetHistory(hist)
	e.archiveWALLocked()
	// Rename, not truncate-in-place: a replication follower (see
	// internal/storage/wal.Follow) may have this file open mid-tail, and
	// a same-path truncate can race its size-based staleness check. A
	// rename gives the post-snapshot WAL a genuinely new file identity at
	// the same path. A follower detects that via os.SameFile and reopens
	// cleanly, while its existing fd on the old (now unlinked) file stays
	// valid and fully readable until it does.
	if err := os.Rename(tmpPath, walPath); err != nil {
		_ = w.Close()
		return err
	}
	syncErr := syncDir(e.dir)
	_ = e.w.Close()
	e.w = w
	w.SyncEvery(e.syncEvery)
	e.snapshotSeq = seq
	e.notifyWAL()
	if e.walRetention > 0 {
		pruneArchives(e.dir, e.walRetention)
	}
	return syncErr
}

// copyTail writes src's bytes from offset on into a new, fsynced dst.
func copyTail(src, dst string, offset int64) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, io.NewSectionReader(in, offset, math.MaxInt64-offset)); err != nil {
		out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// compactLocked rebuilds the graph without its deleted nodes once they
// outnumber the live ones. Caller holds e.mu.
// Known limit: a full rebuild with writes blocked, fine while rebuilds take
// well under a second; an incremental repair (hnswlib's markDelete plus
// slot reuse) if they stop being rare or quick.
func (e *Engine) compactLocked() error {
	g := e.graph.Load()
	if dead := g.Tombstones(); dead < minCompact || dead <= g.Len() {
		return nil
	}
	ng, err := g.Compact()
	if err != nil {
		return err
	}
	e.graph.Store(ng)
	return nil
}

// minCompact keeps small graphs from being rebuilt over a few deletes.
const minCompact = 256

// discard releases the WAL file handle without snapshotting, for an engine
// whose files are about to be deleted.
func (e *Engine) discard() error {
	e.snapMu.Lock()
	defer e.snapMu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.w.Close()
}

// Close snapshots the current state and releases the WAL file handle.
func (e *Engine) Close() error {
	e.snapMu.Lock()
	defer e.snapMu.Unlock()
	if err := e.snapshotLocked(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.w.Close()
}

// Get returns id's stored vector and metadata. ok is false if id isn't
// stored.
func (e *Engine) Get(id uint64) (vector []float32, metadata map[string]string, ok bool) {
	if n := e.applying.Load(); n%2 == 0 {
		vector, metadata, ok = e.get(id)
		if e.applying.Load() == n {
			return vector, metadata, ok
		}
	}
	// A write was applying: wait it out, writes apply holding mu.
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.get(id)
}

func (e *Engine) get(id uint64) (vector []float32, metadata map[string]string, ok bool) {
	vector, ok = e.graph.Load().Get(id)
	if !ok {
		return nil, nil, false
	}
	e.metaMu.RLock()
	defer e.metaMu.RUnlock()
	return vector, cloneMetadata(e.metadata[id]), true
}

func cloneMetadata(md map[string]string) map[string]string {
	if len(md) == 0 {
		return nil
	}
	out := make(map[string]string, len(md))
	for k, v := range md {
		out[k] = v
	}
	return out
}

func validateMetadata(md map[string]string) error {
	if len(md) > MaxMetadataKeys {
		return ErrMetadataTooLarge
	}
	n := 0
	for k, v := range md {
		if strings.HasPrefix(k, NamedPrefix) {
			continue // checked by checkNamed, outside the metadata limit
		}
		if k == SparseKey {
			continue // bounded by MaxSparseEntries instead
		}
		n += len(k) + len(v)
		if err := checkValue(k, v); err != nil {
			return err
		}
	}
	if n > MaxMetadataBytes {
		return ErrMetadataTooLarge
	}
	return nil
}

func validateFiniteVector(v []float32, cfg hnsw.Config) error {
	if len(v) != cfg.Dim {
		return fmt.Errorf("%w: this tenant's vectors have %d numbers, got %d", hnsw.ErrDimensionMismatch, cfg.Dim, len(v))
	}
	for _, x := range v {
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return hnsw.ErrNonFiniteVector
		}
	}
	return nil
}

// validateStoredVector is validateFiniteVector for a vector about to be
// stored, which in a cosine tenant also can't be all zeros: it has no
// direction, so it would sit at distance 1 from everything. It is usually
// an embedding call that failed and returned zeros. A zero query is
// allowed, since it stores nothing.
func validateStoredVector(v []float32, cfg hnsw.Config) error {
	if err := validateFiniteVector(v, cfg); err != nil {
		return err
	}
	if cfg.Metric != nil && cfg.Metric.Name() == "cosine" && !slices.ContainsFunc(v, func(x float32) bool { return x != 0 }) {
		return ErrZeroVector
	}
	return nil
}

// ErrZeroVector is returned for an all-zero vector in a cosine tenant.
var ErrZeroVector = errors.New("engine: an all-zero vector has no direction, so cosine distance can't rank it")

// List returns up to limit stored ids that are >= start, in ascending
// order, and whether more follow.
// Known limit: sorts every id per page, O(n log n); keep a sorted index if
// paging through big tenants gets slow.
func (e *Engine) List(start uint64, limit int) (ids []uint64, more bool) {
	all := e.graph.Load().IDs()
	slices.Sort(all)
	i, _ := slices.BinarySearch(all, start)
	all = all[i:]
	if len(all) > limit {
		return all[:limit], true
	}
	return all, false
}

// validFilters checks filters as a search does.
func validFilters(filters []Filter) error {
	if len(filters) > MaxFilters {
		return fmt.Errorf("%w: at most %d filters per call", ErrBadFilter, MaxFilters)
	}
	for _, f := range filters {
		if err := f.validate(); err != nil {
			return err
		}
	}
	return nil
}

// Matching returns the ids whose metadata matches every filter, in
// ascending order. An indexed filter narrows the check to its ids;
// otherwise (only ne and not_in) every stored id is checked.
func (e *Engine) Matching(filters []Filter) ([]uint64, error) {
	if err := validFilters(filters); err != nil {
		return nil, err
	}
	ids, _, _ := e.filterCandidates(e.graph.Load(), filters, math.MaxInt)
	slices.Sort(ids)
	return ids, nil
}

// ListMatching is List restricted to ids matching filters.
// Known limit: each page re-runs the filter, O(matches) per page (O(n)
// for only ne and not_in); keep a cursor over the index if that matters.
func (e *Engine) ListMatching(start uint64, limit int, filters []Filter) (ids []uint64, more bool, err error) {
	if len(filters) == 0 {
		ids, more = e.List(start, limit)
		return ids, more, nil
	}
	all, err := e.Matching(filters)
	if err != nil {
		return nil, false, err
	}
	i, _ := slices.BinarySearch(all, start)
	all = all[i:]
	if len(all) > limit {
		return all[:limit], true, nil
	}
	return all, false, nil
}

// DeleteMatching durably deletes every vector whose metadata matches all
// filters, with one fsync, and returns how many it deleted. At least one
// filter is required, so a mistake can't empty the tenant. Writes that
// land while it runs are applied after it.
func (e *Engine) DeleteMatching(filters []Filter) (int, error) {
	if len(filters) == 0 {
		return 0, fmt.Errorf("%w: delete by filter needs at least one filter", ErrBadFilter)
	}
	if err := validFilters(filters); err != nil {
		return 0, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	ids, _, _ := e.filterCandidates(e.graph.Load(), filters, math.MaxInt)
	if len(ids) == 0 {
		return 0, nil
	}
	records := make([]wal.Record, len(ids))
	for i, id := range ids {
		records[i] = wal.Record{Op: wal.OpDelete, ID: id}
	}
	if err := e.commitLocked(records, make([]map[string]string, len(ids))); err != nil {
		return 0, err
	}
	return len(ids), nil
}

// CountNew returns how many distinct ids are not stored yet.
func (e *Engine) CountNew(ids []uint64) int {
	return e.graph.Load().CountNew(ids)
}

// Len returns the number of live (non-deleted) vectors.
func (e *Engine) Len() int {
	return e.graph.Load().Len()
}

// ErrCorrupt means a tenant's files on disk are damaged, so it can't be
// opened. The error names the file and what's wrong with it.
var ErrCorrupt = errors.New("engine: tenant data is damaged")

// corrupt wraps a load error from one of a tenant's files as ErrCorrupt.
// I/O errors such as permission problems are passed through unchanged.
func corrupt(file string, err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return err
	}
	return fmt.Errorf("%w: %s: %w", ErrCorrupt, file, err)
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func loadMetadata(path string) (map[uint64]map[string]string, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return make(map[uint64]map[string]string), nil
	}
	if err != nil {
		return nil, err
	}
	m := make(map[uint64]map[string]string)
	if len(b) == 0 {
		return m, nil
	}
	var file metadataJSON
	if err := json.Unmarshal(b, &file); err == nil && file.CRC32 != nil {
		if crc32.ChecksumIEEE(file.Metadata) != *file.CRC32 {
			return nil, errors.New("checksum mismatch")
		}
		b = file.Metadata
	}
	// Otherwise it's the plain map written before 0.3.
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return m, nil
}

// metadataJSON is metadata.json's layout: the id -> metadata map, and the
// CRC32 of its bytes, so a damaged or truncated file is caught on open
// rather than loading with vectors' metadata missing.
type metadataJSON struct {
	CRC32    *uint32         `json:"crc32"`
	Metadata json.RawMessage `json:"metadata"`
}

func encodeMetadata(metadata map[uint64]map[string]string) ([]byte, error) {
	b, err := json.Marshal(metadata)
	if err != nil {
		return nil, err
	}
	sum := crc32.ChecksumIEEE(b)
	return json.Marshal(metadataJSON{CRC32: &sum, Metadata: b})
}

func saveMetadata(path string, metadata map[uint64]map[string]string) error {
	b, err := encodeMetadata(metadata)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, b)
}
