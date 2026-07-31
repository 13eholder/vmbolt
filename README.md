# vmbolt

`vmbolt` is a **pure-memory** key/value store — a fork of
[bbolt][bbolt] rebuilt around an in-memory node graph instead of an mmap'd file.

- **Module:** `github.com/13eholder/vmbolt` · **package:** `vmbolt`
- Top-level buckets stay **flat** and keep their own B+tree structure, but the
  database publishes **one globally consistent view per transaction commit**.
- **No on-disk persistence** by default: the whole database lives in process
  memory. A snapshot can be written/read back on demand (BMSP format), but there
  is no per-commit `fsync`, no WAL, and no file lock.
- The bbolt transaction/bucket/cursor API shape is preserved (`Update`, `View`,
  `Batch`, `Bucket`, `Cursor`, …), so existing call sites port with minimal
  changes.

> vmbolt is for workloads that want bbolt-style atomic/isolation transaction
> semantics and ordered B+tree access **without a disk** — caches, transient
> indexes, session stores, test doubles, or a non-durable etcd-like store. If
> you need durability across restarts, use upstream bbolt.

[bbolt]: https://github.com/etcd-io/bbolt

---

## Table of contents

- [Install](#install)
- [Quick start](#quick-start)
- [The model](#the-model)
  - [Flat top-level buckets](#flat-top-level-buckets)
  - [Read snapshot isolation](#read-snapshot-isolation)
  - [Single writer](#single-writer)
- [Snapshots & restore (BMSP)](#snapshots--restore-bmsp)
- [Testing](#testing)
- [API reference](#api-reference)
- [Differences from bbolt](#differences-from-bbolt)
- [Caveats & limitations](#caveats--limitations)
- [etcd backend notes](#etcd-backend-notes)

---

## Install

```sh
go get github.com/13eholder/vmbolt@latest
```

```go
import "github.com/13eholder/vmbolt"

db, err := vmbolt.Open("", 0600, nil) // path is ignored for storage
if err != nil {
	return err
}
defer db.Close()
```

`Open(path, …)` does **not** create or read a regular bbolt file. Missing,
empty, unreadable, and non-BMSP paths start empty. If `path` begins with a BMSP
snapshot, vmbolt restores from it and returns any restore error.

---

## Quick start

```go
db, err := vmbolt.Open("", 0600, nil)
if err != nil { log.Fatal(err) }
defer db.Close()

// Write
err = db.Update(func(tx *vmbolt.Tx) error {
	bucket, err := tx.CreateBucketIfNotExists([]byte("MyBucket"))
	if err != nil { return err }
	return bucket.Put([]byte("answer"), []byte("42"))
})

// Read
_ = db.View(func(tx *vmbolt.Tx) error {
	v := tx.Bucket([]byte("MyBucket")).Get([]byte("answer"))
	fmt.Printf("The answer is: %s\n", v) // 42
	return nil
})

// Range scan
_ = db.View(func(tx *vmbolt.Tx) error {
	c := tx.Bucket([]byte("MyBucket")).Cursor()
	for k, v := c.Seek([]byte("a")); k != nil; k, v = c.Next() {
		fmt.Printf("%s = %s\n", k, v)
	}
	return nil
})
```

---

## The model

### Flat top-level buckets

The database is a directory of named top-level buckets held inside one
published database state:

```
DB.state -> dbState{ buckets []bucketDirectoryEntry }
```

- Each top-level bucket is a B+tree whose branch entries hold direct `*node`
  child pointers — the tree itself is the index; there is no flat node-id map.
- Readers observe all buckets through one globally published `dbState`, so a
  transaction sees one consistent database view across all buckets.
- Writes use **path-copy COW**: a write transaction copies only the root-to-leaf
  path it touches; unchanged subtrees are shared by pointer. Commit publishes one
  new root pointer per touched bucket — **O(log N)**, not a rebuilt index — so
  per-commit cost stays nearly flat as a bucket grows.

### Read snapshot isolation

A read transaction pins the current `dbState` at `Begin` time and holds that
global view for the transaction's lifetime. Reads are therefore consistent both
within a bucket and across buckets.

### Single writer

There is one global write lock (`db.Update`/`Begin(true)`). Commit is
**path-copy-then-publish**: each touched bucket gets a new root (built by
copying only the modified path), then one new `dbState` is atomically
published, so a failed commit publishes nothing.

---

## Snapshots & restore (BMSP)

vmbolt is non-durable, but it can serialize the whole database to a **BMSP**
stream on demand and read it back:

```go
// Save
_ = db.View(func(tx *vmbolt.Tx) error {
	return tx.CopyFile("/tmp/snap.bmsp", 0600) // or tx.WriteTo(w)
})

// Save with checkpoint metadata
_ = db.View(func(tx *vmbolt.Tx) error {
	_, err := tx.WriteCheckpoint(w, vmbolt.SnapshotMeta{
		RaftIndex: index,
		RaftTerm:  term,
		ClusterID: clusterID,
	})
	return err
})

// Restore into a fresh DB
db2, _ := vmbolt.Open("/tmp/snap.bmsp", 0600, nil) // Open auto-restores a BMSP file
// or explicitly: db2.Restore(file)

// Restore with expected metadata and a size limit
_, err := db2.RestoreCheckpoint(file, vmbolt.RestoreOptions{
	ExpectedMeta: vmbolt.SnapshotMeta{RaftIndex: index, RaftTerm: term, ClusterID: clusterID},
	MaxBytes:     maxSnapshotBytes,
})
```

BMSP is a compact, fully-ordered, streaming format (buckets in sorted name
order via `Tx.Cursor`, keys sorted within each bucket), so the emitted snapshot
stream is **deterministic** for the same logical bucket/key/value contents.
Restore preserves data and ordering, but it may rebuild a different in-memory
tree shape because restore uses bulk insert settings. Snapshots are written
**only when you ask** (`WriteTo`/`CopyFile`/`WriteCheckpoint`); there is no
background persistence. Between snapshots, data is volatile.

---

## Testing

The test suite is split by visibility boundary:

- Black-box tests live in `tests/` as `package vmbolt_test` and exercise the
  public API from a caller's perspective.
- White-box tests stay at the repository root as `package vmbolt` when they need
  unexported state, node structure, or BMSP format constants.

Run the full suite with:

```sh
go test ./...
```

Use focused commands for heavier paths:

```sh
ENABLE_RACE=true make test
go test -bench . ./...
```

---

## API reference

Database:

| Method | Notes |
|--------|-------|
| `Open(path, mode, opts)` | Open (empty) or rehydrate from a BMSP file at `path` |
| `Close()` | Release resources |
| `Update(fn)` / `View(fn)` / `Batch(fn)` | Managed read-write / read-only / batched tx |
| `Begin(writable)` | Manual transaction (remember to `Commit`/`Rollback`) |
| `Restore(r)` / `RestoreCheckpoint(r, opts)` | Rehydrate from a BMSP reader |
| `Stats()`, `Logger()`, `IsReadOnly()` | Diagnostics and state |

Options:

| Field | Notes |
|-------|-------|
| `ReadOnly` | Reject `Update` and writable `Begin` calls |
| `Logger` | Optional logger implementation |
| `NoStatistics` | Disable DB stats collection |

Transaction:

| Method | Notes |
|--------|-------|
| `Bucket(name)` | Open a top-level bucket (nil if absent) |
| `CreateBucket` / `CreateBucketIfNotExists` / `DeleteBucket` | Bucket lifecycle |
| `ForEach(fn)` | Iterate top-level buckets in sorted name order |
| `Cursor()` | Sorted cursor over top-level **bucket names** (deterministic) |
| `Size()` | Whole-DB logical size estimate |
| `Check(options...)` | Validate the committed snapshot pinned by the transaction |
| `WriteTo(w)` / `Copy(w)` / `CopyFile(path, mode)` / `WriteCheckpoint(w, meta)` | Emit a BMSP snapshot |
| `OnCommit(fn)` | Post-commit hook |

Bucket:

| Method | Notes |
|--------|-------|
| `Put` / `Get` / `Delete` | Key/value ops |
| `ForEach(fn)` / `Cursor()` | Sorted iteration / point lookup |
| `Stats()` | Per-bucket statistics |

---

## Differences from bbolt

Removed (disk-era machinery the pure-memory engine does not need):

- mmap'd file, `fdatasync`/`msync`, WAL, file lock, `Mlock`, `grow`.
- The on-disk freelist package and the node-id allocator — nodes are linked by
  direct `*node` child pointers, so there are no node ids to allocate or recycle.
- The `cmd/bbolt` CLI and disk/page-oriented internal tooling and test helpers.
- Nested buckets — only **flat top-level** buckets are supported.
- Disk-oriented `Options` fields (`NoSync`, `MmapFlags`, `InitialMmapSize`,
  `FreelistType`, `Mlock`, `Timeout`, …) and `DB.Sync`/`grow`/`loadFreelist`.
- Disk/page diagnostic compatibility shims such as `DB.Info`/`Info.Data` and
  `WithPageId`.
- `Tx.Page` (removed); `Tx.Check` now validates the in-memory committed
  snapshot rather than checking disk pages.

Added:

- Global in-memory publication via `dbState`; structurally-shared persistent
  B+tree (branch inodes hold `*node` child pointers, path-copy COW on write).
- BMSP snapshot format + `Open` auto-restore.
- Snapshot checkpoint metadata, checksum validation, and strict restore limits.
- `Tx.Cursor()` over sorted top-level bucket names.
- `Tx.Check()` over the published in-memory node graph.

---

## Caveats & limitations

- **Volatile by design.** A process crash/exit loses everything not captured in a
  snapshot. vmbolt is *not* a replacement for a durable store.
- **Single writer.** One write transaction at a time (global lock). Reads are
  concurrent with the writer.
- **Flat top-level buckets only.** Nested bucket APIs were removed.
- **Byte slices from `Get`/`Cursor` are valid only for the transaction's
  lifetime** (they reference shared immutable storage). Copy them if you need
  them beyond the tx.
- **`Tx.Check` is structural, not durable-storage validation.** It checks the
  committed in-memory snapshot pinned by the transaction; it does not validate a
  disk file or crash-recovery state.

---

## etcd backend notes

vmbolt's API was shaped with [etcd][etcd]'s `backend` package in mind (etcd uses
only flat top-level buckets, never nested). The pieces etcd depends on are
present:

- sorted `Tx.Cursor()` (deterministic `Hash`/snapshot),
- `Tx.WriteTo`/snapshot streaming (BMSP),
- `Tx.Size()`,
- one globally consistent transaction view, so `meta` + `key` advance together.

The fundamental gap is **durability**: etcd requires a durable, recoverable
backend, while vmbolt is memory-only (snapshot-on-demand, volatile between
snapshots). vmbolt can serve as a **non-durable / in-memory etcd** (testing,
caching, ephemeral sidecars), not as a drop-in for production etcd storage.

[etcd]: https://github.com/etcd-io/etcd
