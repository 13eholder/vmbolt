# Cached Size and Append Compaction Design

## Goal

Implement two independent performance improvements without changing the public
API or transaction semantics:

1. Make `Tx.Size()` O(1) for committed read views and untouched writable
   transactions.
2. Keep append-oriented splitting while allowing deletion-heavy append buckets
   to reclaim sparse nodes safely.

Each improvement is developed test-first, benchmarked before and after, reviewed
by a fresh context-free subagent, documented in `.docs/update.md`, and committed
separately.

## Constraints

- Preserve the current exact `Tx.Size()` result for a writable transaction that
  has uncommitted changes.
- Preserve snapshot isolation and path-copy COW publication.
- Preserve `BucketModeAppend` right-edge split behavior.
- Do not change exported APIs.
- Do not modify kube-meta as part of these changes.
- Reuse existing Go tests, white-box structural tests, and benchmarks; do not add
  mocks or test-only production APIs.
- Preserve unrelated untracked and modified workspace files.

## Improvement 1: Cached Published Size

### Problem

`Tx.Size()` currently walks every bucket and every node. etcd calls `Tx.Size()`
after beginning both the new write transaction and the new read transaction for
each backend commit interval, so the cost is paid twice while backend locks are
held. bbolt provides the equivalent committed size in O(1).

### Chosen Approach

Published nodes cache their exact subtree size. `bucketState` caches the root
subtree size and `dbState` caches the sum of all published bucket sizes.

After rebalance and spill have finalized a writable bucket, size refresh walks
only reachable dirty nodes. For a branch node, the refresh sums its own encoded
node size plus each child subtree size. Dirty children are refreshed recursively;
shared immutable children reuse their published cached size. This preserves exact
structural-size semantics without walking unchanged subtrees.

Commit derives the new database total from the previous `dbState.size`:

- deleted bucket: subtract the previous `bucketState.size`;
- created bucket: add the new `bucketState.size`;
- changed bucket: subtract the old size and add the new size;
- opened but unchanged bucket: zero delta.

### `Tx.Size()` Behavior

- Read-only transaction: return `tx.base.size` in O(1).
- Writable transaction with no pending bucket mutation: return `tx.base.size` in
  O(1).
- Writable transaction with uncommitted changes: retain an exact calculation of
  the current transaction view. This path may inspect changed buckets because it
  is not the etcd `backend.begin()` hot path.

### Correctness Tests

Tests will verify:

- cached committed size equals an independent recursive oracle;
- size remains correct across create, insert, overwrite, delete, bucket delete,
  split, merge, rollback, and subsequent read transactions;
- an untouched writable transaction returns the committed cached size;
- snapshots restored into a new DB publish correct cached sizes;
- read transactions pinned before a commit retain the old cached size.

### Benchmark

Add `BenchmarkTxSizeScaling` with multiple database sizes and report `ns/op` and
allocations. Record the baseline before production changes, then rerun unchanged
after implementation. The committed read-view cost should remain approximately
flat as key count increases.

## Improvement 2: Hybrid Append Split and Delete Rebalance

### Problem

`BucketModeAppend` returns before merging any non-empty underfilled node. etcd
revision keys append monotonically, but MVCC compaction deletes old revisions.
Sparse historical leaves and branches can therefore remain reachable and degrade
scan locality and memory use.

The existing merge threshold is also a fixed leaf-derived value. It is too large
for the default 16 KiB branch node and can cause unnecessary branch merge/split
churn.

### Chosen Approach

Append mode continues to affect split placement only. Deletion-triggered
rebalance uses the same merge path as BTree mode.

The underfill threshold becomes `n.maxNodeSize()/4`, based on whether the node is
a leaf or branch. Empty-node removal and root collapse retain their current
behavior. Since insertion does not mark nodes unbalanced, the small right append
target is not merged merely because it is intentionally underfilled.

### Correctness Tests

Tests will exercise an etcd-shaped lifecycle:

1. append monotonically increasing revision keys;
2. commit the append-optimized tree;
3. delete most historical revisions in batches;
4. verify all retained revisions through the public transaction API;
5. run `Tx.Check()`;
6. use white-box node counts and node-size checks to confirm sparse nodes were
   reclaimed without producing oversized leaf or branch nodes.

A focused branch-node test will verify that the merge decision uses branch size,
not the default leaf threshold.

### Benchmark

Add an append-compaction benchmark with setup outside the timed section. It will
report scan time after deleting most historical revisions, allocations, retained
leaf count, and tree depth. The same benchmark is run before and after the
production change.

## Review and Documentation Workflow

For each improvement:

1. Add the focused test and benchmark before production changes.
2. Run the test and observe the expected failure.
3. Run the benchmark and preserve the baseline result.
4. Implement the smallest production change that satisfies the test.
5. Run focused tests, full tests, race tests, formatting, and relevant benchmarks.
6. Spawn a new reviewer with no forked conversation context. The review is
   read-only and receives the requirements plus the exact git diff range or
   working-tree diff.
7. Resolve all Critical and Important findings; rerun verification.
8. Save the review conclusion under `.docs/` and append the implementation,
   reasoning, and benchmark comparison to `.docs/update.md`.
9. Commit only the files belonging to that improvement and its documentation.

## Commit Boundaries

- Design specification: one preliminary documentation commit.
- Improvement 1: tests, benchmark, size cache implementation, review conclusion,
  and `.docs/update.md` entry in one scoped commit.
- Improvement 2: tests, benchmark, hybrid rebalance implementation, review
  conclusion, and `.docs/update.md` entry in one scoped commit.

## Success Criteria

- All existing and new tests pass under normal and race execution.
- Formatting checks pass.
- Committed `Tx.Size()` results remain exact and read snapshot isolation is
  unchanged.
- `BenchmarkTxSizeScaling` shows approximately constant committed-view lookup
  cost across tested key counts.
- Append compaction removes sparse historical nodes while preserving retained
  keys, tree validity, append split behavior, and node-size limits.
- Fresh-agent reviews contain no unresolved Critical or Important findings.
- `.docs/update.md` contains the design, code changes, test evidence, benchmark
  comparison, and review outcome for both improvements.
