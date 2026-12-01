# Crash-safe writes

Source: [`internal/storage/wal`](../../internal/storage/wal)

## The promise

When NuclaDB answers OK to a write, that write is on disk. If the process
is killed, the machine loses power, or the operating system crashes a
moment later, the write is still there after restart.

## How it keeps that promise

Every insert, update and delete goes through the same steps, in this order:

1. Write the change to the end of a log file, called the write-ahead log
   (WAL).
2. Ask the operating system to flush that file to the physical disk
   (`fsync`), and wait until it confirms.
3. Apply the change to the in-memory search graph.
4. Answer OK.

Because the log is written before anything else, a crash at any point
leaves either a complete record (which is replayed on restart) or a
half-written one at the very end, which was never acknowledged and is
safely dropped.

Each record carries a CRC32 checksum, and so does the snapshot, so a
torn or damaged record is always caught. If damage shows up in the middle
of the log rather than at the end, or the snapshot or `metadata.json`
doesn't check out, NuclaDB won't open that tenant instead of quietly
throwing away the writes after the damage. It leaves the files untouched
for you to inspect.

### When a tenant is damaged

The server keeps serving every other tenant. Tenants open on first use,
so the damage shows up the first time the tenant is used after a start:

- every call to it fails with `FailedPrecondition` (HTTP 409) and a
  message naming the file and the byte where the damage starts;
- the server log has a line starting `nucladbd: can't open tenant`;
- `GET /v1/tenants` lists the tenant with an `open_error`;
- `GET /healthz` answers 200, instead of the usual 204, with a JSON body
  naming the damaged tenants.

To recover, stop the server and either restore the tenant's directory
from a [backup](../deploy.md#backups), or, to keep everything before the
damage, cut `wal.log` at the byte the message names
(`truncate -s 675 data/p/wal.log`) and start again. The writes after that
byte are lost.

## What it costs, and how that cost was cut

Waiting for the disk is slow. The first version flushed once per vector,
and building a 10,000-vector index took 43.9 seconds, about 4.4 ms per
write.

The fix is group commit: when many writes arrive together, they share a
single flush. Batch uploads use one flush per batch, and separate clients
writing at the same time share flushes automatically. Nobody gets an OK
before their write is on disk, so the promise is unchanged.

| Version | Time to load 10,000 vectors |
|---|---|
| One flush per vector | 43.9 s |
| One flush per batch of 500 | 3.2 s |
| Plus faster distance code and a parallel graph build | 416 ms |
| Qdrant, for comparison | 557 ms |

Use `batch-upsert` (CLI), `POST /v1/vectors:batch` (REST) or `BatchUpsert`
(gRPC) when loading a lot of data.

### Faster single writes

One client sending one write at a time still waits for a flush per
write. For data you can afford to lose a few milliseconds of, such as a
cache or a stream you can replay, create the tenant with `fsync`
set to `interval`:

```
nucladb-cli create-tenant events -dim 128 -fsync interval
```

Writes to it are answered as soon as they are written to the log, and
the log is flushed every 10 ms (`nucladbd -fsync-interval`). If the
process is killed, nothing is lost, because the operating system still
writes the data out. If the machine loses power or the operating system
crashes, up to the last 10 ms of confirmed writes can be lost. Every
other promise on this page holds. The setting is per tenant and can't be
changed after creation; the default is `always`.

| fsync | Single inserts per second, one client, 128 dimensions |
|---|---|
| `always` | 258 |
| `interval` | 6,386 |

Measured with `go test -bench BenchmarkSingleInsert ./internal/engine`
on an Apple M4 laptop SSD, 2026-11-29.

## How it is tested

- `test/chaos/kill_test.go` starts the real server, writes 50 vectors,
  kills it with `kill -9` (no clean shutdown), and repeats 4 times. After
  the last restart, all 200 acknowledged vectors must be found.
- `test/chaos/recovery_test.go` runs 8 concurrent writers. They add
  batches, upsert vectors, delete, and change metadata while snapshots
  are taken every 300 ms. The test kills the server mid-write and
  restarts it. It runs at GOMAXPROCS 1, 4, 8 and 16. After each restart,
  every acknowledged vector, id and metadata value must match. A write
  still in flight at the kill may land or not, but whichever state comes
  back must then stay. Searching for a stored vector must find its own
  id. Set `NUCLADB_CHAOS_RACE=1` to run the server under the race
  detector.
- The WAL tests cut records in half, flip checksum bytes and write
  impossible length values, then check that recovery keeps every good
  record and stops safely at the bad one.
- `internal/engine` tests crash between steps: in the middle of a batch,
  during a snapshot, and between saving metadata and the graph.

More detail: [Why WAL-then-snapshot](../writeups/01-wal-then-snapshot.md).
