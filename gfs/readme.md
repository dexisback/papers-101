# GFS — Google File System in Go

A Go implementation of the [Google File System (GFS)](https://research.google/pubs/the-google-file-system/) using only the standard library (`go 1.27.1`). It implements the control/data plane split, lease-serialized writes, atomic record appends, copy-on-write snapshots, operation-log durability with checkpoints, synchronous shadow-master replication, per-file replication targets, lazy garbage collection with undelete, 64 KiB block checksums with background scrubbing, and cluster diagnostics.

## Architecture

```text
                    +---------------------+
   metadata RPCs    |   Primary Master    |--- sync oplog / checkpoint --->+-----------------+
  +---------------->|  (in-memory state,  |                                |  Shadow Master  |
  |                 |   oplog, leases)    |<-- heartbeats ---------------->|   (read-only)   |
  v                 +---------------------+                                +-----------------+
+--------+                     ^                                                    ^
| Client |                     | heartbeats (locations, corrupt reports,            | fallback
+--------+                     | lease extensions; replies carry Clone/Delete)    | reads
  |                            v                                                    |
  |  data push +    +---------------------+   chain push +                          |
  +---------------->|  ChunkServer (Prim) |---------------->+---------------------+ |
  |  write/append   +---------------------+   ApplyMutation | ChunkServer (Sec)   |-+
  |  direct reads                                           +---------------------+
  +------------------------------------------------------------------->^
```

- **Single master, chunkserver-hosted data**: the master owns the namespace, file-to-chunk mappings, chunk versions, leases, and placement decisions (`internal/master`). Chunk data flows directly between clients and chunkservers (`internal/client`, `internal/chunkserver`).
- **Ephemeral chunk locations**: the master never persists which chunkserver holds which chunk; it reconstructs locations from periodic chunkserver heartbeats (`internal/master/heartbeat.go`).
- **Custom RPC layer**: length-prefixed `encoding/gob` frames over persistent TCP connections (`4-byte` big-endian length header, `256 MiB` max frame, `30s` call timeout) in `internal/rpc/wire.go` and `internal/rpc/messages.go`.

---

## Quick Start

### 1. Run a full local cluster

```bash
go run ./cmd/cluster -test
```

Starts a primary master (`127.0.0.1:7000`), a shadow master (`127.0.0.1:7001`), and 4 chunkservers (`127.0.0.1:7010`–`7013`) spread across 3 racks with data stored under `./data/cluster`.

<details>
<summary>Manual multi-process startup (master, shadow, chunkservers)</summary>

```bash
# 1. Shadow master
go run ./cmd/master -test -addr 127.0.0.1:7001 -dir ./data/shadow -shadow-of 127.0.0.1:7000

# 2. Primary master
go run ./cmd/master -test -addr 127.0.0.1:7000 -dir ./data/master -replicas 127.0.0.1:7001

# 3. Chunkservers (repeat with unique -addr, -dir, -rack)
go run ./cmd/chunkserver -test -addr 127.0.0.1:7010 -master 127.0.0.1:7000 -shadows 127.0.0.1:7001 -dir ./data/cs0 -rack rack0
go run ./cmd/chunkserver -test -addr 127.0.0.1:7011 -master 127.0.0.1:7000 -shadows 127.0.0.1:7001 -dir ./data/cs1 -rack rack1
go run ./cmd/chunkserver -test -addr 127.0.0.1:7012 -master 127.0.0.1:7000 -shadows 127.0.0.1:7001 -dir ./data/cs2 -rack rack2
```

</details>

### 2. Interact with the CLI

Pass `-test` when talking to a cluster started with `-test` so chunk sizes and timeouts match.

```bash
go run ./cmd/gfs -test -shadows 127.0.0.1:7001 create /hello
go run ./cmd/gfs -test write /hello 0 "hello gfs"
go run ./cmd/gfs -test read /hello
go run ./cmd/gfs -test append /hello "!"
go run ./cmd/gfs -test snapshot /hello /hello.snap
go run ./cmd/gfs -test setrep /hello 4
go run ./cmd/gfs -test rm /hello
go run ./cmd/gfs -test ls /.deleted/
go run ./cmd/gfs -test undelete /.deleted/<ts>/hello
go run ./cmd/gfs -test -shadows 127.0.0.1:7001 status
```

| Binary | Key Flags | Purpose |
| :--- | :--- | :--- |
| `cmd/cluster` | `-dir`, `-n`, `-racks`, `-port`, `-shadow`, `-test`, `-v` | Runs primary master, shadow, and `n` chunkservers in one process |
| `cmd/master` | `-addr`, `-dir`, `-shadow-of`, `-replicas`, `-test`, `-v`, `-log` | Runs a primary or read-only shadow master |
| `cmd/chunkserver` | `-addr`, `-master`, `-shadows`, `-dir` (req), `-rack`, `-capacity`, `-test`, `-v`, `-log` | Runs a chunkserver storing chunks in `-dir` |
| `cmd/gfs` | `-master`, `-shadows`, `-test` + `create\|ls\|rm\|write\|append\|read\|put\|get\|snapshot\|undelete\|setrep\|status` | CLI client |
| `cmd/bench` | `-master`, `-test`, `-clients`, `-mb` | Multi-client throughput benchmark (`1 MiB` writes, `4 MiB` random reads, shared appends) |

---

## Implemented Paper Features

### 1. Chunking, Location Cache & Reads
- **How it works**: Files are split into fixed-size chunks (`64 MiB` default, `1 MiB` in `-test`). `Client.Read` maps byte offsets to `(chunkIndex, inChunk)`, looks up `(handle, replicas)` via `Master.GetChunkLocations` (cached for `cacheTTL = 1m`), shuffles replicas, and falls back across replicas on read errors before dropping the cached entry (`forget`). Zero-filled gaps inside sparse multi-chunk files are padded when reading non-final short chunks.
- **Files**: [`internal/client/client.go`](internal/client/client.go), [`internal/client/read.go`](internal/client/read.go), [`internal/master/chunks.go`](internal/master/chunks.go), [`internal/chunkserver/store.go`](internal/chunkserver/store.go).

### 2. Leases, Versioning & Decoupled Data/Control Flow
- **How it works**:
  - `Master.findLeaseHolder` allocates missing chunks (`allocateChunk`), triggers copy-on-write if shared (`copyOnWrite`), and serializes lease grants per chunk via `chunk.grantMu`. If no lease is active (and the post-restart `leaseGraceUntil` window has elapsed), the master increments `version`, calls `ChunkServer.UpdateVersion` on secondaries and `ChunkServer.GrantLease` on the chosen primary, and persists `opVersion` before returning `FindLeaseHolderResp`.
  - `Client.tryWrite` separates data transfer from mutation ordering: it calls `ChunkServer.PushData` down the replica chain (`pushBuffer`, `pushTTL = 1m`), then calls `ChunkServer.WriteChunk` on the primary. The primary assigns a monotonically increasing `serial`, writes locally, and forwards `ChunkServer.ApplyMutation` in parallel (`forward`) to secondaries, which enforce strict serial ordering (`applied[handle]`).
  - Active primaries request renewals via `HeartbeatReq.ExtendLease`. The master only extends leases when `leaseReplicasHealthy` confirms the primary and all secondaries are alive and still hold valid copies—preventing infinite client retry stalls when a secondary develops a corrupt replica.
  - Heartbeats detect stale replicas (`info.Version < c.version`) for deletion and adopt higher versions (`info.Version > c.version`) left from mid-grant master crashes.
- **Files**: [`internal/master/lease.go`](internal/master/lease.go), [`internal/master/heartbeat.go`](internal/master/heartbeat.go), [`internal/client/write.go`](internal/client/write.go), [`internal/chunkserver/write.go`](internal/chunkserver/write.go).

### 3. Atomic Record Append & Client Record Framing
- **How it works**:
  - `Client.Append` enforces GFS's `MaxAppendSize()` (`ChunkSize / 4`) and sends `ChunkServer.AppendChunk` without an offset. The primary picks the append offset from its own chunk length.
  - If `offset + len(data) > ChunkSize`, the primary pads the remainder of the chunk with zeros, sends `ApplyMutationReq{Pad: true}` to secondaries, and returns `ChunkFull: true` so the client retries cleanly on `chunkIndex + 1`.
  - `Client.AppendRecord` and `Client.ReadRecords` implement application-level `GFSR` record framing (20-byte header: `"GFSR"` magic, 4-byte payload length, 4-byte IEEE CRC32 over `id+payload`, 8-byte unique record ID) to skip padding/torn fragments and deduplicate retried appends.
- **Files**: [`internal/chunkserver/append.go`](internal/chunkserver/append.go), [`internal/client/write.go`](internal/client/write.go), [`internal/client/record.go`](internal/client/record.go).

### 4. Namespace Locking & Copy-on-Write Snapshots
- **How it works**:
  - `nsLocks` provides hierarchical path-prefix reader/writer locking (`ancestors` acquire read locks, target paths acquire write locks) sorted by `(depth, lexicographical)` order to prevent deadlocks and cleaned up once `refs == 0`.
  - `Master.takeSnapshot` locks source and destination paths, revokes all active chunk leases on the affected files (`ChunkServer.RevokeLease`, waiting out `leaseExpiry` if a primary is unreachable), verifies the chunk list has not changed (`maxSnapshotTries = 5`), and logs `opSnap` so source and destination share chunk handles with incremented `refs`.
  - The first write or append to a shared chunk (`c.refs > 1`) triggers `copyOnWrite`: the master reserves a new handle, sends `ChunkServer.SnapshotChunk` to copy the chunk locally on each live replica without network data movement, commits `opCOW`, and clients invalidate cached old handles via `noteHandle`.
- **Files**: [`internal/master/namespace.go`](internal/master/namespace.go), [`internal/master/snapshot.go`](internal/master/snapshot.go), [`internal/chunkserver/maintenance.go`](internal/chunkserver/maintenance.go).

### 5. Placement, Re-Replication, Rebalancing & Per-File Replication
- **How it works**:
  - **Rack-aware placement**: `pickServers` sorts live chunkservers by `freeBytes` descending and selects one server per unused rack in pass 1 before reusing racks in pass 2.
  - **Background maintenance loop**: Every `HeartbeatInterval`, `maintenanceLoop` runs `noticeDeadServers`, `collectGarbage`, `replicate`, and `rebalance`. `replicate()` skips chunks with active leases, prioritizes chunks with the fewest live replicas, and schedules `CloneTask` orders; `rebalance()` moves one chunk at a time from the fullest to the emptiest live server when free-space skew exceeds `ChunkSize`; `removeExtraReplica` trims over-replicated chunks from the server with the least free space.
  - **Per-file replication**: `Master.setReplication` persists `opSetRepl` for a file (`file.replication`), and `computeWanted()` computes each chunk's target as the maximum factor across all files referencing it (supporting shared snapshot chunks).
  - **Chunkserver execution**: `handleOrders` executes `Delete` and `Clone` lists from `HeartbeatResp`; `clone()` reads from `task.Source` through checksum verification and withholds in-flight handles (`cs.cloning`) from `reportable()` until finished.
- **Files**: [`internal/master/replicas.go`](internal/master/replicas.go), [`internal/master/heartbeat.go`](internal/master/heartbeat.go), [`internal/chunkserver/maintenance.go`](internal/chunkserver/maintenance.go).

### 6. Lazy Deletion, Garbage Collection & Undelete
- **How it works**: `Master.deleteFile` does not drop metadata immediately; it commits `opHide`, renaming `/path` to `/.deleted/<unix_nanos>/path`. `collectGarbage` permanently deletes hidden files older than `GCRetention` (`opDelete`) and forgets unreferenced non-pending chunks (`opForget`). Chunkservers delete orphaned chunks when the master returns them in `HeartbeatResp.Delete`. Before GC removes a hidden file, `Master.undelete` renames it back (`opRename`) provided the original name is unoccupied.
- **Files**: [`internal/master/gc.go`](internal/master/gc.go), [`internal/master/namespace.go`](internal/master/namespace.go).

### 7. Master Durability: Operation Log & Checkpoints
- **How it works**: Every persistent metadata change passes through `Master.commit` -> `persist` -> `opLog.append`, writing length- and CRC32-framed JSON `logRecord` entries (`opCreate`, `opDelete`, `opHandle`, `opChunk`, `opVersion`, `opHide`, `opForget`, `opSnap`, `opCOW`, `opRename`, `opSetRepl`) followed by `fsync`. Every `defaultCheckpointEvery` (`10000`) records (or via `Master.Checkpoint`), `checkpoint()` switches to a new log generation, atomically writes `checkpoint` (`writeCheckpoint` -> `.tmp` + `fsync` + `os.Rename` + `syncDir`), and deletes older logs. On startup, `recover()` restores the latest checkpoint, replays newer logs (truncating cleanly at torn tails), rebuilds `refs`, and writes a fresh checkpoint.
- **Files**: [`internal/master/oplog.go`](internal/master/oplog.go), [`internal/master/master.go`](internal/master/master.go).

### 8. High Availability: Log Shipping & Shadow Masters
- **How it works**:
  - `Master.ReplicateTo` registers shadow addresses and synchronizes state via `syncShadow` (`Master.InstallState`). At runtime, `commit` calls `shipLog` to synchronously push each sequenced record (`Seq`) via `Master.ReplicateLog`; if a shadow reports a log gap or fails, the primary falls back to `syncShadow`.
  - Shadows (`Master.NewShadow`) accept chunkserver heartbeats (`shadowHeartbeat`) to track chunk locations, serve read RPCs (`ListFiles`, `GetFileInfo`, `GetChunkLocations`, `Status`), and reject mutations with `errReadOnly`.
  - Chunkservers send heartbeats to `-shadows` in parallel (`sendHeartbeat`), and clients fall back across shadow addresses (`askForRead`) when the primary master is unreachable.
- **Files**: [`internal/master/ha.go`](internal/master/ha.go), [`internal/client/client.go`](internal/client/client.go), [`internal/chunkserver/chunkserver.go`](internal/chunkserver/chunkserver.go).

### 9. Data Integrity: 64 KiB Checksums & Scrubber
- **How it works**: Chunks on disk are stored as `<handle>.chunk`, `<handle>.ver`, and `<handle>.crc` (big-endian IEEE CRC32 per `64 KiB` block). Every read (`readVerified`) verifies all touched blocks before returning data; partial overwrites (`sumsAfterWrite`) verify surviving bytes of partially overwritten blocks before writing and updating `.crc`. Background `scrubLoop` verifies all idle chunks every `ScrubInterval`. Corrupt chunks are flagged `m.corrupt = true`, omitted from `store.list()`, reported in `HeartbeatReq.Corrupt`, and deleted once the master observes `>= want(h)` healthy replicas.
- **Files**: [`internal/chunkserver/integrity.go`](internal/chunkserver/integrity.go), [`internal/chunkserver/store.go`](internal/chunkserver/store.go).

### 10. Diagnostics, Logging & Status
- **How it works**: `noticeDeadServers` logs chunkserver down transitions after `3 * HeartbeatInterval` of silence (`heartbeat.go` logs initial registration and recovery). `Master.Status` (`gfs status`) returns primary/shadow role, oplog `Seq`, live/deleted file counts, chunk/under-replicated/lost counts, and per-server rack, liveness, chunk count, and free space. Both `cmd/master` and `cmd/chunkserver` support `-v` (including `slog.Debug` RPC logs with `req_bytes`, `resp_bytes`, `took`, and `err` excluding payload data in `internal/rpc/wire.go`) and `-log <path>` for JSON-lines output.
- **Files**: [`internal/master/diagnostics.go`](internal/master/diagnostics.go), [`internal/rpc/wire.go`](internal/rpc/wire.go), [`cmd/gfs/main.go`](cmd/gfs/main.go), [`cmd/master/main.go`](cmd/master/main.go), [`cmd/chunkserver/main.go`](cmd/chunkserver/main.go).

---

## Configuration

Defined in [`internal/common/config.go`](internal/common/config.go):

| Setting | `DefaultConfig()` | `TestConfig()` (`-test`) | Notes |
| :--- | :--- | :--- | :--- |
| `ChunkSize` | `64 MiB` | `1 MiB` | Max append record size is `ChunkSize / 4` |
| `BlockSize` | `64 KiB` | `64 KiB` | Checksum granularity per `.crc` entry |
| `ReplicationFactor` | `3` | `3` | Overridable per file via `SetReplication` |
| `LeaseDuration` | `60 s` | `2 s` | Also used as post-restart master grace window |
| `HeartbeatInterval` | `5 s` | `200 ms` | Server considered dead after `3 * HeartbeatInterval` |
| `GCRetention` | `72 h` (`3 days`) | `2 s` | Time hidden deleted files stay recoverable |
| `ScrubInterval` | `1 h` | `500 ms` | Background chunk checksum verification period |

---

## Repository Layout

```text
.
├── cmd/
│   ├── bench/          # Multi-client write/read/append throughput benchmark
│   ├── chunkserver/    # Chunkserver daemon
│   ├── cluster/        # All-in-one local cluster runner
│   ├── gfs/            # CLI client
│   └── master/         # Primary / shadow master daemon
├── internal/
│   ├── chunkserver/    # Chunk store, leases, mutations, append, CRC32 integrity, scrubber, clone/GC
│   ├── client/         # Location cache, shadow read fallback, write/append retry loops, GFSR records
│   ├── common/         # Shared types (ChunkHandle, ChunkVersion, ServerAddr) and Config presets
│   ├── master/         # Namespace locks, chunk allocation, leases, snapshots/CoW, oplog, HA, GC, replicas, status
│   └── rpc/            # Length-prefixed gob TCP wire protocol and RPC message definitions
└── tests/              # End-to-end cluster, snapshot, maintenance, corruption, and chaos tests
```

---

## Testing

Run the full unit and integration suite (note: `TestChaos` runs for ~10s injecting concurrent failures):

```bash
go test ./...
```

Skip the long-running chaos test or replay a specific chaos seed:

```bash
go test -short ./...
GFS_CHAOS_SEED=<seed> go test ./tests -run TestChaos -v
```

| Suite | Coverage |
| :--- | :--- |
| `internal/rpc` | Round-trip calls, large payloads, remote errors, unknown methods, dead servers |
| `internal/client` | `GFSR` record parsing across padding/corruption/duplicates |
| `internal/chunkserver` | Store persistence, writes, serial ordering, appends/chunk-full padding, 64 KiB checksums, partial overwrites, scrubber |
| `internal/master` | Namespace CRUD, ancestor locking, leases/extensions/version adoption, oplog/checkpoint/torn-tail recovery, shadow sync & failover recovery, undelete rules, `Status` |
| `tests/` | Multi-chunk read/write, dead replica & primary failover, master restart, CoW snapshots & GC retention, corrupt replica healing & corrupt-secondary lease recovery, per-file replication (`2`–`5`), undelete, and concurrent `TestChaos` |

---

## Intentional Scope & Simplifications

- **Single primary + manual shadow failover**: log replication (`shipLog` / `InstallState`) and read-only shadow fallback are implemented, while automatic leader election / DNS cutover is out of scope (promotion starts a primary on the shadow's log directory).
- **RPC-buffered data push**: `PushData` forwards the full byte slice along the replica chain (`pushBuffer` in memory) rather than streaming pipelined raw TCP sockets.
- **Simulated disk capacity**: `ChunkServer` uses `Options.Capacity` (defaulting to `100 GiB` when `0`) minus stored chunk bytes to report `FreeBytes`, rather than reading filesystem `statfs` counters.
