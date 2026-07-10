# Vmbolt Size Cache and Append Compaction Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make committed `Tx.Size()` lookup constant-time and compact sparse append-mode trees after deletion while preserving exact size, snapshot isolation, and append split behavior.

**Architecture:** Published nodes cache exact subtree sizes; bucket and database states cache their totals, while modified writable transactions retain the current recursive exact-size path. Split policy is unified as ordinary BTree splitting (append configuration selects fill=1.0 only), while deletion-triggered rebalance uses node-specific underfill thresholds and bounded merges.

> Revision after benchmark: dedicated append splitting produced no stable tree-shape or throughput benefit versus `FillPercent=1.0`; the implementation therefore removes the dedicated split path while retaining configuration markers as no-op compatibility helpers.

**Tech Stack:** Go 1.23, colocated white-box and black-box tests, Go benchmarks, race detector, `gofmt`, git, fresh context-free review subagents.

## Global Constraints

- Do not change exported APIs.
- Preserve exact `Tx.Size()` behavior for writable transactions with uncommitted changes.
- Preserve snapshot isolation and path-copy COW publication.
- Preserve append-oriented right-edge splitting.
- Write and observe a failing behavior test before each production change.
- Add and run the benchmark before each production change, then rerun it unchanged afterward.
- Use a new `fork_turns=none` reviewer after each improvement.
- Append implementation and benchmark evidence to `.docs/update.md` after each improvement.
- Commit each improvement separately and stage only its files.

---

### Task 1: Cached Published Size

**Files:**
- Modify: `db.go`
- Modify: `tx.go`
- Modify: `bucket.go`
- Modify: `node.go`
- Modify: `db_whitebox_test.go`
- Create: `tx_size_internal_test.go`
- Modify: `snapshot_test.go`
- Modify: `.docs/update.md`
- Create: `.docs/review-cached-size.md`

**Interfaces:**
- Consumes: existing `dbState`, `bucketState`, path-copy `node`, `Bucket.spill()`, `Bucket.publishRoot()`, and `Tx.Size()`.
- Produces: internal `node.subtreeSize int64`, `bucketState.size int64`, `dbState.size int64`, and dirty-only published-size refresh. Exported signatures remain unchanged.

- [x] **Step 1: Add a failing committed-cache behavior test**

Add a white-box test in the internal-package `tx_size_internal_test.go`. It pins a read transaction,
records its size, temporarily hides the pinned bucket root, and verifies that
`Size()` still returns the pinned committed total rather than traversing the
tree. Restore the root before cleanup.

```go
func TestTxSizeUsesPinnedPublishedTotal(t *testing.T) {
	db, err := Open("", 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		for i := 0; i < 128; i++ {
			if err := b.Put([]byte(fmt.Sprintf("%08d", i)), bytes.Repeat([]byte{byte(i)}, 64)); err != nil {
				return err
			}
		}
		return nil
	}))

	tx, err := db.Begin(false)
	require.NoError(t, err)
	defer tx.Rollback()

	want := tx.Size()
	state := tx.base.buckets["data"]
	root := state.root
	state.root = nil
	t.Cleanup(func() { state.root = root })

	require.Equal(t, want, tx.Size())
}
```

- [x] **Step 2: Run the focused test and record RED**

Run:

```bash
go test -run '^TestTxSizeUsesPinnedPublishedTotal$' -count=1 -v
```

Expected before implementation: assertion failure because the second `Size()`
walks the now-hidden root and returns zero.

- [x] **Step 3: Add the size-scaling benchmark before production changes**

Add `BenchmarkTxSizeScaling` to `db_whitebox_test.go`. Populate the database
outside the timed section, pin one read transaction, and benchmark only
`tx.Size()` for `1K` and `100K` keys.

```go
func BenchmarkTxSizeScaling(b *testing.B) {
	for _, count := range []int{1_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", count), func(b *testing.B) {
			db, err := bolt.Open("", 0600, nil)
			require.NoError(b, err)
			defer db.Close()
			require.NoError(b, db.Update(func(tx *bolt.Tx) error {
				bucket, err := tx.CreateBucket([]byte("data"))
				if err != nil {
					return err
				}
				for i := 0; i < count; i++ {
					if err := bucket.Put(testKey(i), []byte("value")); err != nil {
						return err
					}
				}
				return nil
			}))
			tx, err := db.Begin(false)
			require.NoError(b, err)
			defer tx.Rollback()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = tx.Size()
			}
		})
	}
}
```

Use existing benchmark helpers where available; do not add a production test
hook solely for this benchmark.

- [x] **Step 4: Run and preserve the baseline benchmark**

Run:

```bash
go test -run '^$' -bench '^BenchmarkTxSizeScaling$' -benchmem -benchtime=1s -count=5
```

Save the complete output for the `.docs/update.md` comparison.

- [x] **Step 5: Implement cached subtree and state sizes**

In `node.go`, add the internal field:

```go
subtreeSize int64
```

In `bucket.go`, copy it in `copyNode` and add a dirty-only refresh performed
after spill finalizes the root:

```go
func (b *Bucket) refreshDirtySubtreeSize(n *node) int64 {
	sz := int64(n.size())
	if !n.isLeaf {
		for i := range n.inodes {
			child := n.inodes[i].child
			if b.dirty[child] {
				sz += b.refreshDirtySubtreeSize(child)
			} else {
				sz += child.subtreeSize
			}
		}
	}
	n.subtreeSize = sz
	return sz
}
```

After `b.rootNode = b.rootNode.root()` in `spill()`, refresh from the finalized
root. Extend published state:

```go
type bucketState struct {
	root   *node
	layout bucketLayout
	size   int64
}

type dbState struct {
	buckets map[string]*bucketState
	size    int64
}
```

`publishRoot()` sets `bucketState.size` from `root.subtreeSize`, or reuses the
base size for a layout-only/unchanged bucket. Initialize the empty DB total to
zero.

- [x] **Step 6: Make committed `Tx.Size()` O(1) and commit totals incremental**

Add a private pending-change check:

```go
func (tx *Tx) hasPendingChanges() bool {
	if len(tx.created) != 0 || len(tx.deleted) != 0 {
		return true
	}
	for _, b := range tx.bctx {
		if b.rootNode != nil || b.layoutDirty {
			return true
		}
	}
	return false
}
```

At the start of `Tx.Size()`:

```go
if !tx.hasPendingChanges() {
	return tx.base.size
}
```

Keep the existing recursive transaction-view calculation as the exact fallback.
During commit, start from `tx.base.size`; subtract deleted/replaced bucket sizes
and add each newly published bucket size before storing the new `dbState`.

- [x] **Step 7: Verify GREEN and add exactness coverage**

Run the focused test until it passes. Then extend tests one behavior at a time:

- committed cached total equals the existing recursive oracle;
- overwrite/delete/bucket-delete update the next committed total;
- rollback leaves the published total unchanged;
- a pre-commit read transaction retains its old total;
- snapshot restore publishes a correct cached total.

After each added test, run it before adding any additional implementation needed.

Commands:

```bash
go test -run 'TestTxSize|TestTx_Size|TestSnapshot' -count=1 -v
go test ./...
```

- [x] **Step 8: Rerun benchmark and analyze before/after**

Run the exact Step 4 benchmark command. Compare median `ns/op`, allocations,
and the `100K/1K` scaling ratio. Do not change benchmark setup between runs.

- [x] **Step 9: Run full verification before review**

```bash
gofmt -w db.go tx.go bucket.go node.go db_whitebox_test.go tx_size_internal_test.go snapshot_test.go
go test ./...
go test -race ./...
make fmt
git diff --check
```

- [x] **Step 10: Request a fresh read-only code review**

Spawn a reviewer with `fork_turns=none`. Give it the design document, this task,
base commit `5c5508e`, and the current working-tree diff. Require file:line
findings classified as Critical, Important, or Minor. Fix all Critical and
Important findings, then rerun Step 9.

- [x] **Step 11: Document implementation, benchmark, and review**

Create `.docs/review-cached-size.md` with reviewer strengths, findings,
resolution, and final verdict. Append a section to `.docs/update.md` containing:

- rationale and data flow;
- exact files and behavior changed;
- RED and GREEN commands;
- baseline and post-change benchmark table;
- full verification commands;
- review conclusion and resolved findings.

- [ ] **Step 12: Commit Improvement 1**

Stage only Task 1 files, inspect the staged diff, then commit:

```bash
git add db.go tx.go bucket.go node.go db_whitebox_test.go tx_size_internal_test.go snapshot_test.go \
  .docs/update.md .docs/review-cached-size.md \
  docs/superpowers/plans/2026-07-10-vmbolt-size-append-compaction.md
git diff --cached --check
git diff --cached --stat
git commit -m "perf: cache published database size"
```

---

### Task 2: Hybrid Append Compaction

**Files:**
- Modify: `node.go`
- Modify: `node_test.go`
- Modify: `etcd_regression_test.go`
- Modify: `memory_bench_test.go`
- Modify: `.docs/update.md`
- Create: `.docs/review-append-compaction.md`

**Interfaces:**
- Consumes: `BucketModeAppend`, `node.rebalance()`, `node.maxNodeSize()`, existing append split policy, `Tx.Check()`.
- Produces: deletion-triggered merge behavior shared by BTree and append modes, using `n.maxNodeSize()/4` underfill threshold. No exported signature changes.

- [ ] **Step 1: Add failing append-compaction behavior test**

Add a white-box test that appends monotonic keys with small nodes, records leaf
count, deletes all but every Nth key, commits, verifies retained keys and
`Tx.Check()`, then asserts sparse leaves were merged.

```go
func TestAppendModeCompactionMergesSparseLeaves(t *testing.T) {
	const total = 2_000
	db := mustOpenMem(t)
	defer db.Close()

	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		b.SetAppendOptimized()
		b.SetLeafNodeSize(512)
		b.SetBranchNodeSize(512)
		for i := 0; i < total; i++ {
			if err := b.Put(testKey(i), bytes.Repeat([]byte{byte(i)}, 32)); err != nil {
				return err
			}
		}
		return nil
	}))

	before := countLeaves(t, db, "key")
	require.NoError(t, db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		for i := 0; i < total; i++ {
			if i%50 != 0 {
				require.NoError(t, b.Delete(testKey(i)))
			}
		}
		return nil
	}))
	after := countLeaves(t, db, "key")
	require.Less(t, after, before)
	require.Less(t, after, total/50)
	assertRetainedKeysAndCheck(t, db, total, 50)
}
```

Keep counting and verification helpers in test files. Adjust only constants if
the observed pre-change shape proves a tighter deterministic bound is needed.

- [ ] **Step 2: Run the focused test and record RED**

```bash
go test -run '^TestAppendModeCompactionMergesSparseLeaves$' -count=1 -v
```

Expected before implementation: retained sparse append leaves are not merged,
so `after < total/50` fails.

- [ ] **Step 3: Add the append-compaction scan benchmark before implementation**

Add `BenchmarkAppendCompactionScan` to `memory_bench_test.go`. Setup outside the
timed section:

- append 50,000 monotonic keys;
- use a production-shaped value and bounded node sizes;
- delete all but every 97th revision;
- report `leaves`, `depth`, allocations, and scan time;
- time only repeated full cursor scans of the compacted view.

```go
b.ReportMetric(float64(leaves), "leaves")
b.ReportMetric(float64(stats.Depth), "depth")
b.ResetTimer()
for i := 0; i < b.N; i++ {
	require.NoError(b, db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte("key")).Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
		}
		return nil
	}))
}
```

- [ ] **Step 4: Run and preserve baseline benchmark**

```bash
go test -run '^$' -bench '^BenchmarkAppendCompactionScan$' \
  -benchmem -benchtime=1s -count=5
```

- [ ] **Step 5: Implement hybrid append delete rebalance**

In `node.rebalance()`, remove the append-mode early return. Replace the fixed
threshold with the node-specific threshold:

```go
threshold := n.maxNodeSize() / 4
if n.size() > threshold && len(n.inodes) > n.minKeys() {
	return
}
```

Retain empty-node removal and root collapse before this threshold. Do not alter
`splitIndex()` or `appendSplitIndex()`.

- [ ] **Step 6: Verify GREEN and add node-size regression coverage**

Run the focused test. Add one test at a time to verify:

- retained keys remain visible;
- `Tx.Check()` remains clean;
- no reachable node exceeds its configured size after commit;
- append-only incremental insertion still has the expected bounded right split;
- branch deletion does not merge solely because of the old leaf-derived 256 KiB
  threshold.

Run after each test/implementation cycle:

```bash
go test -run 'TestAppendMode|TestEtcdKeyBucket|Test.*Rebalance' -count=1 -v
```

- [ ] **Step 7: Rerun benchmark and analyze before/after**

Run the exact Step 4 command. Compare scan `ns/op`, allocations, leaf count, and
depth. Explain any trade-off in delete/commit work versus subsequent scan cost.

- [ ] **Step 8: Run full verification before review**

```bash
gofmt -w node.go node_test.go etcd_regression_test.go memory_bench_test.go
go test ./...
go test -race ./...
make fmt
git diff --check
```

- [ ] **Step 9: Request a second fresh read-only code review**

Spawn a new reviewer with `fork_turns=none`, distinct from Task 1. Give it the
Task 1 commit as base plus the current working-tree diff, and require particular
attention to COW pointer identity, map iteration during rebalance, oversized
merge/split behavior, append split regressions, and missing tests. Resolve all
Critical and Important findings and rerun Step 8.

- [ ] **Step 10: Document implementation, benchmark, and review**

Create `.docs/review-append-compaction.md`. Append the Task 2 design, RED/GREEN
evidence, benchmark table, scan/delete trade-off, full verification, and review
resolution to `.docs/update.md`.

- [ ] **Step 11: Commit Improvement 2**

```bash
git add node.go node_test.go etcd_regression_test.go memory_bench_test.go \
  .docs/update.md .docs/review-append-compaction.md
git diff --cached --check
git diff --cached --stat
git commit -m "perf: compact sparse append-mode trees"
```

---

## Final Verification

After both commits:

```bash
go test ./...
go test -race ./...
make fmt
git log -3 --oneline
git status --short
```

The final report must include both commit SHAs, before/after benchmark results,
review verdicts, remaining Minor findings, and any unrelated pre-existing
untracked files left untouched.
