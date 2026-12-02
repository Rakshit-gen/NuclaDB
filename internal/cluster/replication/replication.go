// Package replication streams a shard leader's WAL to follower replicas
// over a plain TCP connection, keeping each replica's Engine durably in
// sync without going through Raft — see internal/cluster/raft's own
// package doc for why Raft here governs cluster *metadata*, not the
// high-throughput vector write path.
//
// Wire protocol, deliberately minimal:
//
//  0. The client sends a mode byte, 'F' to follow or 'P' to ask for
//     progress, then names the engine: one length byte, then that many
//     bytes of name (a shard's tenant id on a cluster node, or empty for
//     a listener that serves a single engine). For 'P' the server answers
//     with the engine's last applied sequence (8 bytes, big-endian) and
//     closes. 'C' is the same, but for a checked copy: the server
//     answers only if its Current hook says the copy is in step with the
//     shard's leader, and otherwise closes without answering. The steps
//     below are for 'F'. 'H' follows like 'F' but compares histories
//     instead of single records; see the note after step 5.
//  1. The follower then sends its current sequence number (8
//     bytes, big-endian; 0 for a brand-new replica), then one byte that is
//     1 if it still has that record in its WAL, then that record's WAL
//     checksum (4 bytes, big-endian; zero when the flag is 0).
//  2. The leader replies with one marker byte: 'S' if a snapshot transfer
//     follows, or 'N' if the follower can be served directly from the
//     live WAL. It sends a snapshot when the follower is too far behind
//     for WAL streaming alone (its sequence predates the oldest record
//     still on disk, see wal.Follow's doc comment on that boundary), and
//     also when the follower may have diverged: it is ahead of the leader
//     (an old leader's writes that never replicated), or its record at
//     that sequence has a different checksum, or either side no longer
//     has the record to compare. Resyncing from a snapshot throws the
//     follower's divergent tail away.
//  3. If 'S': an 8-byte sequence number the snapshot reflects, then the
//     snapshot and metadata blobs, each an 8-byte big-endian length
//     followed by that many bytes. Both are streamed from and to disk,
//     never held whole in memory.
//  4. Either way, the connection then carries a live stream of raw WAL
//     record frames (internal/storage/wal's own on-disk frame format) for
//     every record after the sequence point established above, continuing
//     as the leader accepts new writes, until the connection closes.
//  5. Meanwhile the follower sends acks the other way: the sequence it has
//     durably applied (8 bytes, big-endian), after a snapshot loads and
//     whenever it has caught up with what it was sent.
//
// 'H' differs in steps 1 and 3. The follower sends its last sequence and
// its WAL history through it (wal.NextHistory, 8 bytes, big-endian), and
// the leader streams from there only if its own history through that
// sequence is the same. A single record can match while an earlier one
// differs; the history can't. A snapshot sent in step 3 carries the
// leader's history through its sequence (8 more bytes after it), which
// the follower adopts. A follower uses 'H' when the leader answers the
// "replication-capabilities" request with "history", and 'F' when the
// leader replies that it doesn't know that request (a version from before
// 'H').
//
// With TLS set on both ends, every connection is mutual TLS and the
// listener may bind to any address; without it, only loopback.
package replication

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/Rakshit-gen/nucladb/internal/engine"
	"github.com/Rakshit-gen/nucladb/internal/storage/wal"
)

// pollInterval is a fallback: the stream wakes on e.WALChanged as soon as
// a write lands, and only re-checks the file this often if it somehow
// misses one.
const pollInterval = time.Second

// headerLen is the follower's opening message: seq, has-sum flag, sum.
const headerLen = 8 + 1 + 4

// historyHeaderLen is the 'H' follower's opening message: seq, history.
const historyHeaderLen = 8 + 8

// RemoteError is an error the server returned in reply to a request, as
// opposed to a failure to reach it or read its answer.
type RemoteError struct{ Msg string }

func (e *RemoteError) Error() string { return e.Msg }

const (
	markerSnapshotFollows byte = 'S'
	markerNoSnapshot      byte = 'N'

	modeFollow   byte = 'F'
	modeProgress byte = 'P'
	modeCurrent  byte = 'C'
	modeRequest  byte = 'Q'
	modeHistory  byte = 'H'

	// opCapabilities asks which follow modes a server supports.
	opCapabilities = "replication-capabilities"
	capHistory     = "history"

	maxRequest = 16 << 20
)

// Server serves replication connections.
type Server struct {
	// Lookup resolves the name a client sends to the engine it reads. A
	// client whose name Lookup rejects is disconnected.
	Lookup func(name string) (*engine.Engine, error)
	// TLS, when set, makes every connection mutual TLS. It needs
	// ClientAuth tls.RequireAndVerifyClientCert. Without it the listener
	// must be loopback.
	TLS *tls.Config
	// OnAck, when set, is called with each sequence a follower of name
	// reports it has durably applied.
	OnAck func(name string, seq uint64)
	// Current, when set, says whether the copy called name is in step
	// with its leader, for Client.CurrentProgress. Unset, every copy is.
	Current func(name string) bool
	// Handle, when set, answers Client.Request calls; the name is the op.
	Handle func(ctx context.Context, op string, payload []byte) ([]byte, error)

	// legacy makes the server act like a version from before history
	// checks, for tests of mixed-version clusters.
	legacy bool
}

// Client connects to a Server. Its zero value dials plain TCP and keeps
// no connections; NewClient keeps idle ones for Query.
type Client struct {
	TLS  *tls.Config
	idle *idleConns
}

// NewClient returns a Client that reuses connections for Query.
func NewClient(tlsConfig *tls.Config) Client {
	return Client{TLS: tlsConfig, idle: &idleConns{m: make(map[idleKey][]idleConn)}}
}

// maxIdlePerOp caps the idle connections kept per server and op.
const maxIdlePerOp = 16

// idleReuse is how long an idle connection may be reused. It is shorter
// than the server's requestIdle, so the client gives up first.
const idleReuse = 30 * time.Second

// requestIdle is how long a server waits for the next request on a
// connection before closing it.
const requestIdle = 60 * time.Second

type idleKey struct{ addr, op string }

type idleConn struct {
	conn net.Conn
	at   time.Time
}

type idleConns struct {
	mu sync.Mutex
	m  map[idleKey][]idleConn
}

func (p *idleConns) get(k idleKey) net.Conn {
	p.mu.Lock()
	defer p.mu.Unlock()
	for list := p.m[k]; len(list) > 0; list = p.m[k] {
		c := list[len(list)-1]
		p.m[k] = list[:len(list)-1]
		if time.Since(c.at) < idleReuse {
			return c.conn
		}
		_ = c.conn.Close()
	}
	return nil
}

func (p *idleConns) put(k idleKey, conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.m[k]) >= maxIdlePerOp {
		_ = conn.Close()
		return
	}
	p.m[k] = append(p.m[k], idleConn{conn, time.Now()})
}

// CloseIdle closes the connections Query kept.
func (c Client) CloseIdle() {
	if c.idle == nil {
		return
	}
	c.idle.mu.Lock()
	defer c.idle.mu.Unlock()
	for k, list := range c.idle.m {
		for _, ic := range list {
			_ = ic.conn.Close()
		}
		delete(c.idle.m, k)
	}
}

func (c Client) dial(ctx context.Context, addr string, mode byte, name string) (net.Conn, error) {
	if len(name) > 255 {
		return nil, fmt.Errorf("replication: name %q is longer than 255 bytes", name)
	}
	var conn net.Conn
	var err error
	if c.TLS != nil {
		conn, err = (&tls.Dialer{Config: c.TLS}).DialContext(ctx, "tcp", addr)
	} else {
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("replication: dial %s: %w", addr, err)
	}
	if _, err := conn.Write(append([]byte{mode, byte(len(name))}, name...)); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("replication: send name: %w", err)
	}
	return conn, nil
}

// Request sends op and payload to the server's Handle and returns its
// answer. An error Handle returns comes back as an error here. It uses a
// new connection, so a broken one never leaves it unsure whether to resend.
func (c Client) Request(ctx context.Context, addr, op string, payload []byte) ([]byte, error) {
	conn, err := c.dial(ctx, addr, modeRequest, op)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	reply, err, _ := exchange(ctx, conn, payload)
	return reply, err
}

// Query is Request for an op that can safely run twice: one with no side
// effects, or one whose effect is the same when repeated. It reuses idle connections: opening one per call ran a busy
// node out of local ports. If a reused connection turns out to be
// closed, Query sends the op again on a new one.
func (c Client) Query(ctx context.Context, addr, op string, payload []byte) ([]byte, error) {
	if c.idle == nil {
		return c.Request(ctx, addr, op, payload)
	}
	k := idleKey{addr, op}
	if conn := c.idle.get(k); conn != nil {
		reply, err, ok := exchange(ctx, conn, payload)
		if ok {
			c.idle.put(k, conn)
			return reply, err
		}
		_ = conn.Close()
		if ctx.Err() != nil {
			return nil, err
		}
	}
	conn, err := c.dial(ctx, addr, modeRequest, op)
	if err != nil {
		return nil, err
	}
	reply, err, ok := exchange(ctx, conn, payload)
	if ok {
		c.idle.put(k, conn)
	} else {
		_ = conn.Close()
	}
	return reply, err
}

// exchange sends one request on conn and reads its answer. ok reports
// whether conn read a whole answer and can carry another request.
func exchange(ctx context.Context, conn net.Conn, payload []byte) (reply []byte, err error, ok bool) {
	d, _ := ctx.Deadline() // zero clears any earlier deadline
	_ = conn.SetDeadline(d)
	if err := writeFrame(conn, payload); err != nil {
		return nil, fmt.Errorf("replication: send request: %w", err), false
	}
	var status [1]byte
	if _, err := io.ReadFull(conn, status[:]); err != nil {
		return nil, fmt.Errorf("replication: read reply: %w", err), false
	}
	reply, err = readFrame(conn)
	if err != nil {
		return nil, err, false
	}
	_ = conn.SetDeadline(time.Time{})
	if status[0] != 1 {
		return nil, &RemoteError{Msg: string(reply)}, true
	}
	return reply, nil, true
}

// serveRequests answers op requests on conn until the client closes it or
// stays idle for requestIdle. Request sends one; Query may send many.
func (s *Server) serveRequests(ctx context.Context, conn net.Conn, op string) error {
	for {
		payload, err := readFrame(conn)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil // the client is done
			}
			return err
		}
		_ = conn.SetReadDeadline(time.Time{})
		var reply []byte
		status := byte(1)
		if op == opCapabilities && !s.legacy {
			reply = []byte(capHistory)
		} else if s.Handle == nil {
			status, reply = 0, []byte("replication: no request handler")
		} else if reply, err = s.Handle(ctx, op, payload); err != nil {
			status, reply = 0, []byte(err.Error())
		}
		if _, err := conn.Write([]byte{status}); err != nil {
			return err
		}
		if err := writeFrame(conn, reply); err != nil {
			return err
		}
		_ = conn.SetReadDeadline(time.Now().Add(requestIdle))
	}
}

func writeFrame(w io.Writer, b []byte) error {
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(b)))
	_, err := w.Write(append(n[:], b...))
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	var n [4]byte
	if _, err := io.ReadFull(r, n[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(n[:])
	if size > maxRequest {
		return nil, fmt.Errorf("replication: %d-byte frame is too large", size)
	}
	b := make([]byte, size)
	_, err := io.ReadFull(r, b)
	return b, err
}

// Progress asks the server at addr for the last sequence its engine name
// has applied.
func (c Client) Progress(ctx context.Context, addr, name string) (uint64, error) {
	return c.progress(ctx, addr, name, modeProgress)
}

// CurrentProgress is Progress for a copy known to be in step with its
// leader: a replica streaming from the shard's current leader past the
// handshake, or the leader itself. Any other copy fails, since its
// sequence may count writes that never reached the leader.
func (c Client) CurrentProgress(ctx context.Context, addr, name string) (uint64, error) {
	return c.progress(ctx, addr, name, modeCurrent)
}

func (c Client) progress(ctx context.Context, addr, name string, mode byte) (uint64, error) {
	conn, err := c.dial(ctx, addr, mode, name)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	if d, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(d)
	}
	var buf [8]byte
	if _, err := io.ReadFull(conn, buf[:]); err != nil {
		return 0, fmt.Errorf("replication: read progress: %w", err)
	}
	return binary.BigEndian.Uint64(buf[:]), nil
}

// Serve accepts replication connections on ln, streaming e to each
// connected follower per the protocol above, whatever name it asks for.
// It blocks until ln is closed or ctx is cancelled, at which point it
// returns nil.
func Serve(ctx context.Context, ln net.Listener, e *engine.Engine) error {
	return ServeNamed(ctx, ln, func(string) (*engine.Engine, error) { return e, nil })
}

// ServeNamed is Serve for a listener shared by several engines: lookup
// resolves the name each follower sends to the engine it streams. A
// follower whose name lookup rejects is disconnected.
func ServeNamed(ctx context.Context, ln net.Listener, lookup func(name string) (*engine.Engine, error)) error {
	return (&Server{Lookup: lookup}).Serve(ctx, ln)
}

// Serve accepts connections on ln until ln is closed or ctx is
// cancelled, at which point it returns nil.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if s.TLS != nil {
		if s.TLS.ClientAuth != tls.RequireAndVerifyClientCert {
			return errors.New("replication: TLS config must require client certificates")
		}
		ln = tls.NewListener(ln, s.TLS)
	} else if tcp, ok := ln.Addr().(*net.TCPAddr); ok && (tcp.IP == nil || tcp.IP.IsUnspecified() || !tcp.IP.IsLoopback()) {
		return fmt.Errorf("replication: refusing unauthenticated non-loopback listener %s", ln.Addr())
	}
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				return err
			}
		}
		go func() {
			_ = s.serveConn(ctx, conn)
		}()
	}
}

func (s *Server) serveConn(ctx context.Context, conn net.Conn) error {
	defer func() { _ = conn.Close() }()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()

	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	var open [2]byte
	if _, err := io.ReadFull(conn, open[:]); err != nil {
		return fmt.Errorf("replication: read name: %w", err)
	}
	name := make([]byte, open[1])
	if _, err := io.ReadFull(conn, name); err != nil {
		return fmt.Errorf("replication: read name: %w", err)
	}
	if open[0] == modeRequest {
		return s.serveRequests(ctx, conn, string(name))
	}
	e, err := s.Lookup(string(name))
	if err != nil {
		return fmt.Errorf("replication: %q: %w", name, err)
	}
	switch open[0] {
	case modeProgress, modeCurrent:
		if open[0] == modeCurrent && s.Current != nil && !s.Current(string(name)) {
			return nil
		}
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], e.LastSeq())
		_, err := conn.Write(buf[:])
		return err
	case modeFollow:
	case modeHistory:
		if s.legacy {
			return fmt.Errorf("replication: unknown mode %q", open[0])
		}
	default:
		return fmt.Errorf("replication: unknown mode %q", open[0])
	}
	n := headerLen
	if open[0] == modeHistory {
		n = historyHeaderLen
	}
	header := make([]byte, n)
	if _, err := io.ReadFull(conn, header); err != nil {
		return fmt.Errorf("replication: read from-seq: %w", err)
	}
	_ = conn.SetReadDeadline(time.Time{})
	go func() {
		var buf [8]byte
		for {
			if _, err := io.ReadFull(conn, buf[:]); err != nil {
				return
			}
			if s.OnAck != nil {
				s.OnAck(string(name), binary.BigEndian.Uint64(buf[:]))
			}
		}
	}()
	fromSeq := binary.BigEndian.Uint64(header[0:8])
	var walFile *os.File
	w := bufio.NewWriter(conn)
	if open[0] == modeHistory {
		var stream *engine.WALStream
		fromSeq, stream, err = sendSnapshotIfDiverged(conn, e, fromSeq, binary.BigEndian.Uint64(header[8:16]))
		if err != nil {
			return err
		}
		if stream != nil {
			walFile = stream.Live
			stream.Live = nil
			err = stream.StreamArchives(func(rec wal.Record, _ []byte) error {
				_, err := w.Write(wal.EncodeRecord(rec))
				return err
			})
			fromSeq = stream.Through
			stream.Close()
			if err != nil {
				_ = walFile.Close()
				return err
			}
		}
	} else {
		hasSum := header[8] == 1
		sum := binary.BigEndian.Uint32(header[9:13])
		fromSeq, walFile, err = sendSnapshotIfNeeded(conn, e, fromSeq, hasSum, sum)
	}
	if err != nil {
		return err
	}

	if walFile == nil {
		walFile, err = os.Open(e.WALPath())
		if err != nil {
			return err
		}
	}
	// Flush only once caught up with the log: a backlog then reaches the
	// follower in large writes it applies with one fsync per batch, where a
	// flush per record would cost it one fsync per record.
	return wal.FollowOpened(ctx, e.WALPath(), walFile, fromSeq, pollInterval, e.WALChanged, w.Flush, func(rec wal.Record) error {
		frame := wal.EncodeRecord(rec)
		if frame == nil {
			return wal.ErrRecordTooLarge
		}
		_, err := w.Write(frame)
		return err
	})
}

// sendSnapshotIfNeeded implements steps 2-3 of the protocol, returning the
// sequence number the caller should now wal.Follow from — either fromSeq
// unchanged, or the snapshot's sequence if one was sent.
func sendSnapshotIfNeeded(conn net.Conn, e *engine.Engine, fromSeq uint64, hasSum bool, sum uint32) (uint64, *os.File, error) {
	walFile, resync, err := e.OpenWALForReplication(fromSeq, hasSum, sum)
	if err != nil {
		return 0, nil, err
	}
	if !resync {
		if _, err := conn.Write([]byte{markerNoSnapshot}); err != nil {
			_ = walFile.Close()
			return 0, nil, fmt.Errorf("replication: send no-snapshot marker: %w", err)
		}
		return fromSeq, walFile, nil
	}

	snapshot, metadata, seq, err := e.OpenSnapshot()
	if err != nil {
		return 0, nil, fmt.Errorf("replication: snapshot for bootstrap: %w", err)
	}
	defer snapshot.Close()
	defer metadata.Close()

	if _, err := conn.Write([]byte{markerSnapshotFollows}); err != nil {
		return 0, nil, fmt.Errorf("replication: send snapshot marker: %w", err)
	}
	seqBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(seqBuf, seq)
	if _, err := conn.Write(seqBuf); err != nil {
		return 0, nil, fmt.Errorf("replication: send snapshot seq: %w", err)
	}
	if err := writeBlob(conn, snapshot); err != nil {
		return 0, nil, fmt.Errorf("replication: send snapshot blob: %w", err)
	}
	if err := writeBlob(conn, metadata); err != nil {
		return 0, nil, fmt.Errorf("replication: send metadata blob: %w", err)
	}
	return seq, nil, nil
}

// sendSnapshotIfDiverged is sendSnapshotIfNeeded for an 'H' follower whose
// history through fromSeq is hist.
// It returns the stream to send when no snapshot was needed.
func sendSnapshotIfDiverged(conn net.Conn, e *engine.Engine, fromSeq, hist uint64) (uint64, *engine.WALStream, error) {
	stream, resync, err := e.OpenWALForHistory(fromSeq, hist)
	if err != nil {
		return 0, nil, err
	}
	if !resync {
		if _, err := conn.Write([]byte{markerNoSnapshot}); err != nil {
			stream.Close()
			return 0, nil, fmt.Errorf("replication: send no-snapshot marker: %w", err)
		}
		return fromSeq, stream, nil
	}

	snapshot, metadata, seq, hash, err := e.OpenSnapshotWithHistory()
	if err != nil {
		return 0, nil, fmt.Errorf("replication: snapshot for bootstrap: %w", err)
	}
	defer snapshot.Close()
	defer metadata.Close()

	var head [1 + 8 + 8]byte
	head[0] = markerSnapshotFollows
	binary.BigEndian.PutUint64(head[1:9], seq)
	binary.BigEndian.PutUint64(head[9:17], hash)
	if _, err := conn.Write(head[:]); err != nil {
		return 0, nil, fmt.Errorf("replication: send snapshot header: %w", err)
	}
	if err := writeBlob(conn, snapshot); err != nil {
		return 0, nil, fmt.Errorf("replication: send snapshot blob: %w", err)
	}
	if err := writeBlob(conn, metadata); err != nil {
		return 0, nil, fmt.Errorf("replication: send metadata blob: %w", err)
	}
	return seq, nil, nil
}

// needsSnapshot reports whether the follower at fromSeq has to be rebuilt
// from a snapshot rather than streamed the WAL after fromSeq.
func needsSnapshot(e *engine.Engine, fromSeq uint64, hasSum bool, sum uint32) (bool, error) {
	// SnapshotSeq only ever advances, and is 0 for a brand-new Engine, so a
	// fresh follower joining a fresh leader streams without a snapshot.
	if fromSeq < e.SnapshotSeq() || fromSeq > e.LastSeq() {
		return true, nil
	}
	if fromSeq == 0 {
		return false, nil
	}
	leaderSum, found, err := e.RecordSum(fromSeq)
	if err != nil {
		return false, fmt.Errorf("replication: read record %d: %w", fromSeq, err)
	}
	// Known limit: a record either side can't compare (rotated out by a
	// snapshot) counts as diverged, so a follower reconnecting right after
	// a snapshot pays a full resync. Carry the snapshot's last checksum if
	// that gets expensive.
	return !found || !hasSum || leaderSum != sum, nil
}

// writeBlob sends f's length and then its contents.
func writeBlob(w io.Writer, f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	lenBuf := make([]byte, 8)
	binary.BigEndian.PutUint64(lenBuf, uint64(info.Size()))
	if _, err := w.Write(lenBuf); err != nil {
		return err
	}
	_, err = io.CopyN(w, f, info.Size())
	return err
}

// blobReader reads one length-prefixed blob. The length is read on the
// first Read, so two blobs sent back to back can be handed to one consumer
// that reads them in order. It fails with io.ErrUnexpectedEOF if the
// stream ends early, so a dropped connection can't load as a short,
// valid-looking snapshot.
type blobReader struct {
	r       io.Reader
	n       uint64
	started bool
}

const maxSnapshotBlob = uint64(64 << 30)

var errBlobTooLarge = errors.New("replication: snapshot blob too large")

func (b *blobReader) Read(p []byte) (int, error) {
	if !b.started {
		lenBuf := make([]byte, 8)
		if _, err := io.ReadFull(b.r, lenBuf); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		b.n, b.started = binary.BigEndian.Uint64(lenBuf), true
		if b.n > maxSnapshotBlob {
			return 0, fmt.Errorf("%w: %d", errBlobTooLarge, b.n)
		}
	}
	if b.n == 0 {
		return 0, io.EOF
	}
	if uint64(len(p)) > b.n {
		p = p[:b.n]
	}
	n, err := b.r.Read(p)
	b.n -= uint64(n)
	if err == io.EOF && b.n > 0 {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

// Follow connects to a leader's replication listener at addr and applies
// every streamed record to e in order, resuming from e's own last applied
// sequence (or bootstrapping from a leader-sent snapshot first, if e is
// too far behind — see the package doc). A reconnect after a network blip
// or leader failover picks up exactly where it left off: never
// re-applying or skipping a record, since Engine.ApplyReplicated's own
// out-of-order check catches any gap that would otherwise be silent.
// Blocks until ctx is cancelled or the connection drops, returning the
// resulting error either way.
func Follow(ctx context.Context, addr string, e *engine.Engine) error {
	return FollowNamed(ctx, addr, "", e)
}

// FollowNamed is Follow against a ServeNamed listener, asking for the
// engine called name (at most 255 bytes).
func FollowNamed(ctx context.Context, addr, name string, e *engine.Engine) error {
	return Client{}.Follow(ctx, addr, name, e)
}

// Follow is FollowNamed through c.
func (c Client) Follow(ctx context.Context, addr, name string, e *engine.Engine) error {
	return c.FollowReady(ctx, addr, name, e, nil)
}

// FollowReady is Follow, calling ready once e is in step with the leader:
// the handshake has passed (and any snapshot loaded) and the first ack
// is sent. From then until FollowReady returns, e holds a prefix of the
// leader's log.
func (c Client) FollowReady(ctx context.Context, addr, name string, e *engine.Engine, ready func()) error {
	mode := modeHistory
	caps, err := c.Query(ctx, addr, opCapabilities, nil)
	var remote *RemoteError
	switch {
	case err == nil && string(caps) == capHistory:
	case err == nil || errors.As(err, &remote):
		mode = modeFollow // a leader from before history checks
	default:
		return fmt.Errorf("replication: ask capabilities: %w", err)
	}

	conn, err := c.dial(ctx, addr, mode, name)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	var header []byte
	if mode == modeHistory {
		seq, hist := e.History()
		header = make([]byte, historyHeaderLen)
		binary.BigEndian.PutUint64(header[0:8], seq)
		binary.BigEndian.PutUint64(header[8:16], hist)
	} else if header, err = sumHeader(e); err != nil {
		return err
	}
	if _, err := conn.Write(header); err != nil {
		return fmt.Errorf("replication: send from-seq: %w", err)
	}

	r := bufio.NewReader(conn)
	marker, err := r.ReadByte()
	if err != nil {
		return fmt.Errorf("replication: read marker: %w", err)
	}
	if marker == markerSnapshotFollows {
		n := 8
		if mode == modeHistory {
			n = 16
		}
		head := make([]byte, n)
		if _, err := io.ReadFull(r, head); err != nil {
			return fmt.Errorf("replication: read snapshot seq: %w", err)
		}
		seq := binary.BigEndian.Uint64(head[0:8])
		if mode == modeHistory {
			err = e.LoadSnapshotWithHistory(&blobReader{r: r}, &blobReader{r: r}, seq, binary.BigEndian.Uint64(head[8:16]))
		} else {
			err = e.LoadSnapshot(&blobReader{r: r}, &blobReader{r: r}, seq)
		}
		if err != nil {
			return fmt.Errorf("replication: load snapshot: %w", err)
		}
	}
	return streamFollow(conn, r, e, ready)
}

// sumHeader is the 'F' follower's opening message: its last sequence and
// that record's checksum.
func sumHeader(e *engine.Engine) ([]byte, error) {
	fromSeq := e.LastSeq()
	header := make([]byte, headerLen)
	seqHeader := header
	binary.BigEndian.PutUint64(seqHeader[0:8], fromSeq)
	if fromSeq > 0 {
		sum, found, err := e.RecordSum(fromSeq)
		if err != nil {
			return nil, fmt.Errorf("replication: read own record %d: %w", fromSeq, err)
		}
		if found {
			seqHeader[8] = 1
			binary.BigEndian.PutUint32(seqHeader[9:13], sum)
		}
	}
	return header, nil
}

// streamFollow applies the live record stream after the handshake.
func streamFollow(conn net.Conn, r *bufio.Reader, e *engine.Engine, ready func()) error {
	ack := func() error {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], e.LastSeq())
		_, err := conn.Write(buf[:])
		return err
	}
	if err := ack(); err != nil {
		return fmt.Errorf("replication: ack: %w", err)
	}
	if ready != nil {
		ready()
	}

	// Apply everything that has already arrived as one batch, so a burst
	// of records costs one fsync and one ack, not one each.
	const maxBatch = 1024
	batch := make([]wal.Record, 0, maxBatch)
	for {
		rec, err := wal.DecodeRecord(r)
		if err != nil {
			return err
		}
		batch = append(batch, rec)
		if r.Buffered() > 0 && len(batch) < maxBatch {
			continue
		}
		if err := e.ApplyReplicatedBatch(batch); err != nil {
			return fmt.Errorf("replication: apply seq %d-%d: %w", batch[0].Seq, batch[len(batch)-1].Seq, err)
		}
		batch = batch[:0]
		if err := ack(); err != nil {
			return fmt.Errorf("replication: ack: %w", err)
		}
	}
}
