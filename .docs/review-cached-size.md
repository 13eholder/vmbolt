# Cached Published Size 代码审查

日期：2026-07-10

审查方式：全新 `fork_turns=none`、无会话上下文、只读子 Agent

基线提交：`5c5508e`

## 审查范围

- `db.go`、`tx.go`、`bucket.go`、`node.go`
- `db_whitebox_test.go`、`tx_size_internal_test.go`
- 已发布 size 的增量计算、dirty/shared COW 子树、事务与 snapshot 语义、benchmark 计时边界

## 初次结论

### Critical

无。

### Important

1. `tx_size_internal_test.go` 缺少 bucket 目录状态组合的回归覆盖：同一事务 create-then-delete，以及删除已发布 bucket 后同名重建。静态审计未发现实现算错，但这些组合是提交时旧 size 减法与新 size 加法最容易漏算或重复计算的边界。

### Minor

1. `BenchmarkTxSizeScaling` 在计时循环后未立即调用 `StopTimer`，全局 sink 写入和 deferred cleanup 会落在计时区间内。固定成本很小，但与“只计时 `Size()`”不完全一致。

## 审查确认的实现性质

- `treeDirty` 使只读、仅触碰 bucket、layout-only 和未修改写事务的 `Size()` 为 O(1)。
- finalize/split/rebalance 完成后，从最终 root 只刷新 dirty 路径；共享 immutable 子树复用其 `subtreeSize`。
- layout-only 发布复用旧 root 和旧 size。
- Restore 经正常写入/提交路径重建缓存。
- 旧读事务持有旧 `dbState.size`，不受后续提交影响。
- 未发现缓存漏算、重复计算、发布后可变性或 COW 隔离问题。

## 处理结果

- 新增 `TestTxSizeCacheHandlesBucketDirectoryMutationEdges`，覆盖 create-then-delete、delete-then-same-name-recreate、新发布视图递归 oracle，以及 replacement 后旧读事务保持原 size。
- 在 benchmark 最后一次 `tx.Size()` 后立即调用 `b.StopTimer()`，排除 sink 写入和 deferred cleanup。
- 修改后重新通过 Size 目标测试、全量测试、全量 race、格式与 diff 检查。

## 最终复核

原审查 Agent 对两项修改做了只读复核，两项 finding 均关闭。

最终 verdict：**可以提交**。
