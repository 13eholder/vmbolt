# Unified BTree Split and Append Compaction 代码审查

日期：2026-07-10

审查方式：全新 `fork_turns=none`、无会话上下文、只读子 Agent；基线提交 `db6335a`。

## 初次 findings

- Important：合并前只检查触发节点大小，可能与大 sibling 合并后超过 node 上限。
- Critical（待验证）：合并左 sibling 时可能直接修改共享节点，需确认 COW 与旧快照隔离。
- Important：`SetAppendOptimized` 仍设置 `FillPercent=1.0`，需要明确这是统一 split 后的有意语义。

## 处理

- `node.rebalance` 在合并前检查组合节点大小，超限时跳过合并，避免生成 oversized node。
- 增加 parent 只有一个 child 时的向上 rebalance/root collapse 分支；随机模型 fuzz 已覆盖通过。
- 新增 oversized sibling 回归测试。
- `nextSibling`/`prevSibling` 通过 `parent.childAt`，而 `childAt` 会经 `childForWrite` 对共享 sibling 做 COW；新增 pinned read transaction 测试确认 compaction 后旧快照仍完整。
- append 配置保留为标记/便捷入口，但不再选择 `appendSplitIndex`；`SetAppendOptimized` 设置 `FillPercent=1.0`，统一 split 行为。`SetAppendRightMinKeys` 不再影响 split。
- 新增统一 split index 测试，原专用 append split 与普通 split 的差异测试先 RED，移除专用路径后 GREEN。

## 最终结论

最终复核无 Critical、Important 或 Minor finding。`go test ./...` 通过，verdict：可接受。
