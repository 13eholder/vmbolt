# 方案 1 重构进度（直接子指针 / 持久化 B+tree）

> 目标：把 `bucketState.nodes map[Nid]*snapNode` 这张「每代重建 O(N)」的扁平索引去掉，
> 让分支 inode 直接持有 `*snapNode` 子指针，B+tree 自身成为结构共享的持久化树。
> commit 从 **O(N)** 降到 **O(log N)**，并顺带删除整套 Nid 分配器/freelist。
> 外部 API（`DB`/`Tx`/`Bucket`/`Cursor`）保持不变。

## 总体计划

- **Phase 0 — 基线**：确认当前测试全绿，记录待修的 O(N)。
- **Phase 1 — 核心改造**：分支 inode 改 `*snapNode` 子指针；`bucketState` 持 `root *snapNode`；`pageNode`/`nodeForWrite`/`childAt`/cursor 下钻/`put`/`del`/`split`/`finalize`/`rebalance`/`buildPublishedState`/`forEachNode`/`Stats`/`Size` 全部改指针语义；dirty cache 按 `*snapNode` 键；`tx.Check` 改指针身份图校验。编译 + 测试绿。
- **Phase 2 — 删除死代码**：Nid 不再用于寻址后，移除 `dbState.nextNid/freeNid`、`tx.nextNid/freeNids`、`allocateNid/freeNid`、`Bucket.allocate`、`Inode.nid`、`common.Nid`。编译 + 测试绿。
- **Phase 3 — 收尾**：`tx.Check` 注入测试改为指针语义；加 commit 延迟 vs 节点数 benchmark 验证 O(N)→O(log N)；更新 README/CLAUDE.md 模型描述。

---

## Phase 0 — 基线 ✅

- HEAD：`9abe275 bugFix: replace errwriter to io.Writer`
- `go test ./` → `ok`（3.8s），全绿。
- 待修的根因（确认仍在）：`bucket.go` `buildPublishedState` 每次提交对大 bucket 做 `make(map, N)` + 全量拷贝 → O(N) commit；每代 `bucketState` 各持一张 N 项 map → 内存/GC 压力。

---

## Phase 1 — 核心改造 ✅

**统一节点类型 + 直接子指针 + 路径拷贝 COW。** 外部 API（`DB`/`Tx`/`Bucket`/`Cursor`）不变。

### 做了什么
- 删除 `snapNode`/`workNode` 双类型，合并为单一 `node`（`snapshot_node.go`）；`inode` 内聚到 vmbolt：叶子用 `key/value`，分支用 `key/child *node`（取代 `Nid`）。
- 分支 inode 直接持 `*node` 子指针 —— 树本身就是结构共享的持久化 B+tree。读路径纯指针下钻（不再 `map` 查找）。
- `bucketState` 从 `{root Nid, nodes map[Nid]*snapNode}` 变为 `{root *node}`：扁平索引整体删除。
- 写路径改为**路径拷贝**：`writableRoot()`/`childForWrite()` 按需 COW（`copyNode` 浅拷 + inode-slice 拷贝，子指针仍指原发布节点，惰性物化），用 `dirty map[*node]bool` 去重。提交发布新根指针 = **O(log N)**（路径拷贝），不再是 O(N) map 重建。
- `finalize` 递归改走 `inodes.child`（不再需要 `children` 临时表），不再分配 Nid，改为接线父子指针。
- `cursor` 下钻改指针（`rootView()` 读视图 / `writableRoot()` 写视图）。
- `tx.Check` 改为按指针身份遍历发布树：可达性、无 nil/悬空子、单棵树内无重复访问、key 升序、分隔键 == 子首键、leaf/branch 形态。

### 顺带删除（因 `unused` lint 强制，原本属 Phase 2）
Nid 寻址消失后分配器整体失效，故一并移除：`dbState.nextNid/freeNid`、`tx.nextNid/freeNids`、`tx.allocateNid/freeNid`、`Bucket.allocate`、`Bucket.obsolete/markObsolete/dropNode`、`buildPublishedState`、`releaseWorkNode`/`workNodePool`/`inodesPool`，以及 `allocate_test.go`。
（`internal/common` 的 `Nid`/`Inode` 仍保留——已导出、无 lint 报错；Phase 2 清理。）

### 文件
`snapshot_node.go`（重写）· `node.go`（重写，指针语义）· `bucket.go`（重写）· `cursor.go`（重写）· `bucket_state.go`（`bucketState{root *node}`、`dbState{buckets}`）· `tx.go`（Commit 发布新根、删分配器、`Size` 走树）· `db.go`（`init`/`beginRWTx` 删 nid 快照）· `tx_check.go`（重写，指针树校验）· `tx_check_test.go`/`node_test.go`（适配新形态）· 删 `allocate_test.go`。

### 验证
- `go build ./...` ✓
- `make fmt` ✓（exit 0）
- `make lint` ✓（0 issues）
- `go test -race ./...` ✓（9.6s，全绿；并发读路径无竞争——发布树不可变、共享子树）
- 修复了 Check 里一处回归（误把所有子节点标 visited → 假报 "multiple parents"），已删该行。

### 待 Phase 3 度量
结构上 commit 已是 O(log N) 路径拷贝、每代发布 O(1) 根指针（不再每代一张 N 项 map）。具体延迟曲线（commit vs 节点数）由 Phase 3 benchmark 量化。

---

## Phase 2 — 删除残余死代码（Nid/Inode）✅

Phase 1 已移除 vmbolt 对 Nid 的全部使用；`internal/common` 里残留的 `Nid` 类型与 `Inode`/`Inodes`/`NewInode`（`inode.go`）已无人引用。

### 做了什么
- 删除 `internal/common/inode.go`（`Inode`/`Inodes`/`NewInode`）。
- 从 `internal/common/types.go` 移除 `Nid` 类型（保留 `DefaultMaxBatchSize`/`DefaultMaxBatchDelay`）。
- `internal/common` 现仅剩 `types.go`（defaults）+ `verify.go`（`Assert`），二者仍在用。

### 验证
`go build` ✓ · `make fmt` ✓ · `make lint` 0 issues ✓ · `go test` ✓。Nid 概念从代码库彻底消失。

---

## Phase 3 — benchmark + 文档 ✅

### benchmark（`cow_commit_bench_test.go`）
`BenchmarkCommitScaling` 在 bucket=1k/10k/100k 下测「单 key 写 + commit」延迟，验证路径拷贝的 O(log N)：

| bucket | ns/op | allocs/op |
|---|---|---|
| 1,000 | ~42µs | 20 |
| 10,000 | ~61µs | 20 |
| 100,000 | ~58µs | 20 |

节点数 100×（1k→100k），单次提交仅 ~1.4×、allocs 恒定 20（= 根到叶路径拷贝）——**亚线性**，达成目标。旧的 O(N) 全量 map 重建会是 ~100×。（旧实现已不在树上，无法 A/B；此表为新的绝对曲线，平缓即证 O(log N)。）

### 文档
- `README.md`：「The model」改为直接子指针 + 路径拷贝 COW；删除「Global Nid allocator」小节与目录项；「Single writer」改为 path-copy-then-publish；「Differences from bbolt」更新（无 nid/freelist）。
- `CLAUDE.md`：Architecture 改为「Persistent B+tree by pointer」(统一 `node`、路径拷贝、`dirty map[*node]bool`)；Key packages 去掉 `snapNode`/`workNode`/`Nid`/`Inode`。

### 验证
`go build` ✓ · `make fmt` ✓ · `make lint` 0 issues ✓ · `go test -race` ✓（25.4s）。

---

## 完成

方案 1（直接子指针 / 持久化 B+tree）三阶段全部落地：
- commit 复杂度 **O(N) → O(log N)**（路径拷贝 + 发布新根）；
- 每代发布 **O(1) 根指针**（不再每代一张 N 项 map）→ 内存/GC 压力下降；
- 读路径纯指针下钻（无 map 查找）；
- 删除整套 Nid 分配器/freelist（复杂度净降，代码净减 ~1000 行）；
- 外部 API 不变；`tx.Check` 改为指针身份图校验。


---

## 追加修复 — 大 value 场景下的 inode 引用保持与 split 边界 ✅

### 背景

在 2000 虚拟 K8s 节点、每节点 20 Pod、Pod 对象约 50KB 的 etcd backend 替换场景下，系统在更大规模节点数时出现不稳定/崩溃。当前版本已经移除了旧版 `bucketState.nodes map[Nid]*snapNode` 的 O(N) commit 重建问题，因此继续从新的指针持久化 B+tree 模型排查内存保持和大 value split 边界。

### 发现的三个问题

1. **删除 inode 后 backing array 仍保留旧引用。**
   `node.del` 原先使用 `append(n.inodes[:index], n.inodes[index+1:]...)` 删除元素，但没有清空尾部槽位。底层数组仍可能保留已删除或被移动 inode 的 `key/value/child` 引用；在 50KB value、大量 Pod delete/update 场景下，会延长大对象在 Go heap 上的可达时间。

2. **split 后左节点仍可能通过 slice capacity 持有右半边引用。**
   `splitTwo` 原先直接执行 `next.inodes = n.inodes[splitIndex:]`、`n.inodes = n.inodes[:splitIndex]`。左节点的 slice capacity 仍覆盖旧底层数组的右半区，可能继续持有右半边大 value 引用，导致拆分后的节点之间出现不必要的内存保持。

3. **大 value 叶子节点 split 边界不合理。**
   代码中 `node.minKeys()` 对 leaf 返回 1，但 `splitTwo`/`splitIndex` 使用固定 `minKeysPerNode=2`。因此 leaf 至少需要超过 4 个 inode 才能拆分。对于 50KB value、128KB max node 的场景，3 个 value 的 leaf 已经超过阈值，但会因为 `len(inodes) <= 4` 被禁止 split。

### 新增测试

新增 `node_memory_retention_test.go`，用白盒测试锁定这三个问题：

- `TestNodeDeleteDropsRemovedInodeReference`
  验证删除 inode 后，slice backing array 中超出 `len` 的槽位不再保留 `key/value/child` 引用。

- `TestNodeSplitDoesNotRetainRightHalfInLeftBackingArray`
  验证 `splitTwo` 后左节点不会通过 backing array capacity 保留右半边 inode/value 引用。

- `TestNodeSplitAllowsOversizeLeafWithThreeLargeValues`
  验证 3 个大 value 组成的超阈值 leaf 可以 split，不会被固定 `minKeysPerNode=2` 错误拦住。

这些测试在修复前均失败，分别暴露：

```text
deleted inode reference retained at backing slot 2
right-half inode reference retained by left backing slot 2
oversized leaf with 3 keys did not split
```

### 修复内容

文件：`node.go`

- `node.del`
  改为显式 `copy` 前移元素，然后将尾部 inode 置零，再缩短 slice：
  ```go
  copy(n.inodes[index:], n.inodes[index+1:])
  n.inodes[len(n.inodes)-1] = inode{}
  n.inodes = n.inodes[:len(n.inodes)-1]
  ```

- `node.splitTwo`
  split 时为左右节点分别分配独立 inode slice，并清空旧 backing array，避免左右节点互相保留大 value 引用：
  ```go
  leftInodes := append([]inode(nil), n.inodes[:splitIndex]...)
  rightInodes := append([]inode(nil), n.inodes[splitIndex:]...)
  for i := range n.inodes {
      n.inodes[i] = inode{}
  }
  n.inodes = leftInodes
  next.inodes = rightInodes
  ```

- `node.splitTwo` / `node.splitIndex`
  split 最小 key 约束改用 `n.minKeys()`，leaf 使用 1，branch 使用 2。这样 branch 的 B+tree 约束保持不变，leaf 可以在 3 个大 value 且超阈值时拆分。

### 验证

已通过：

```sh
go test -run 'TestNode(DeleteDropsRemovedInodeReference|SplitDoesNotRetainRightHalfInLeftBackingArray|SplitAllowsOversizeLeafWithThreeLargeValues|_split|_split_MinKeys|_split_SinglePage)|TestSplitKeepsAllKeys|TestBucket_Delete_Large|TestMemoryMode_PageReuseIsolation|TestPerBucketSanity' -count=1
go test ./...
go test -race ./...
```

`go test -race ./...` 通过，根包耗时约 74s。说明这次修复没有破坏已有 split/rebalance/delete、snapshot/cursor、MVCC 与并发读写测试。


---

## 追加修复 — 发布态节点清理事务上下文引用 ✅

### 背景

在直接子指针 / 持久化 B+tree 改造后，提交发布的是新的 `bucketState{root *node}`。发布树通过 `inode.child` 指针表达父子关系，理论上已不需要事务期的 `Bucket`、`Tx`、`dirty`、`rootNode` 或 `parent` 引用。

排查 50KB Pod 大 value 场景的内存保持问题时发现：提交后的发布态 `node` 仍保留 `bucket *Bucket`，而 `Bucket` 又保留 `tx *Tx`、`rootNode *node` 和 `dirty map[*node]bool`。因此当前已发布树可能反向保活刚结束写事务的上下文和本事务 dirty 过的节点集合，进而延长大 value、旧节点和事务对象在 Go heap 上的可达时间。

### 问题链路

发布前：

```text
db.state -> bucketState.root -> node.bucket -> Bucket.tx/rootNode/dirty
```

其中 `dirty map[*node]bool` 会引用本次写事务复制/新建过的节点；`rootNode` 指向事务内根；`tx` 则是已经完成提交但仍可能被该链路保活的事务对象。

这和前一节的 `del/split` backing array 引用保持不同：它不是单个 slice 尾槽的问题，而是发布态节点带着事务态反向引用的问题。

### 新增测试

新增 `published_state_retention_test.go`：

- `TestPublishedTreeDropsTransactionContext`
  通过公开 API 执行两轮 `Update`：
  - 第一轮写入 16 个约 50KB 的 Pod value，触发大 value leaf split；
  - 第二轮继续写入并删除一个 key，覆盖已有发布树上的 dirty 路径；
  - 提交后遍历当前 `db.state` 的发布树，断言每个发布节点：
    - `node.bucket == nil`
    - `node.parent == nil`
    - 不再通过 `node.bucket` 保留 `Bucket.tx/rootNode/dirty`

修复前该测试失败，典型错误为：

```text
published node ... retained tx-local bucket ... (tx=... rootNode=... dirtyLen=11)
```

### 修复内容

文件：`bucket.go`

- `publishRoot`
  在返回新的 `bucketState` 前先保存事务根节点，然后调用 `detachPublishedNodes()` 清理事务态引用：

  ```go
  root := b.rootNode
  b.detachPublishedNodes()
  return &bucketState{root: root}
  ```

- 新增 `detachPublishedNodes`
  遍历本次写事务的 `b.dirty`，清空每个即将发布节点上的事务态反向引用：

  ```go
  for n := range b.dirty {
      n.bucket = nil
      n.parent = nil
  }
  b.rootNode = nil
  b.dirty = nil
  ```

发布树的真实结构只依赖 `inode.child`，所以清理 `bucket` 和 `parent` 不影响读路径、cursor、snapshot、`Tx.Check` 或后续写事务。后续写事务会通过 `copyNode` 重新为复制出的 mutable 节点绑定新的 tx-local `Bucket`。

注意：`Bucket.tx` 不清理。原因是外部代码可能仍持有已经提交事务里的旧 `Bucket` handle；保留 `b.tx` 可以让 `Put/Delete/ForEach` 继续走原有 closed transaction 检查并返回 `ErrTxClosed`。发布树已经通过 `node.bucket = nil` 与该 `Bucket` 断开，因此保留 `b.tx` 不会重新形成 `db.state -> node -> Bucket -> Tx/dirty/rootNode` 的保活链。

### 验证

已通过：

```sh
go test -run TestPublishedTreeDropsTransactionContext -count=1 -v
go test -run 'TestBucket_(Put|Delete|ForEach)_ClosedAfterCommit' -count=1 -v
go test -run 'TestPublishedTreeDropsTransactionContext|TestNode(DeleteDropsRemovedInodeReference|SplitDoesNotRetainRightHalfInLeftBackingArray|SplitAllowsOversizeLeafWithThreeLargeValues)' -count=1 -v
go test ./...
go test -race -count=1 ./...
```

新增 `TestBucket_Put_ClosedAfterCommit`、`TestBucket_Delete_ClosedAfterCommit`、`TestBucket_ForEach_ClosedAfterCommit` 覆盖提交后旧 bucket handle 的兼容性，确保不 panic 且返回 `ErrTxClosed`。

其中 `go test -race -count=1 ./...` 通过，根包耗时约 68.5s。说明发布态引用清理没有引入并发读写竞态，也没有破坏已有的 B+tree split/delete、MVCC 和 snapshot/cursor 路径。


---

## 追加修复 — 大 value leaf split/merge hysteresis ✅

### 背景

Kubernetes 风格 workload 中，Pod/Object value 常见大小约 20-50KB。旧的节点 split/merge 策略主要按序列化字节大小判断：

```go
defaultMaxNodeSizeBytes  = 192 * 1024
defaultMinNodeMergeBytes = defaultMaxNodeSizeBytes / 4
```

这对小 value 较合适，但对大 value leaf 容易出现边界抖动：删除后 `rebalance` 可能把一个稀疏 leaf 和相邻 leaf 合并成一个超过 split 阈值的胖 leaf，随后 `spill/finalize` 或下一次提交又把它拆开，形成不必要的 merge/split churn。

当前提交顺序是：

```text
Commit -> Bucket.rebalance -> Bucket.spill -> node.finalize -> node.split
```

因此修复点必须落在 `rebalance` 的 merge 决策中：merge 前要判断合并结果是否会立即满足 split 条件。

### 修复内容

文件：`node.go`

- 新增大 value leaf 策略常量：

  ```go
  largeValueThresholdBytes = 16 * 1024
  maxLargeValueLeafEntries = 16
  minLargeValueLeafEntries = 4
  maxLargeValueLeafBytes   = 1 << 20
  ```

- 新增 `sizeAndLargeValueLeaf`
  在一次扫描中同时计算 node size 和是否应进入大 value leaf 策略，避免热路径先扫描 policy、再扫描 size。

- 新增 `splitDecision`
  对包含 `>=16KB` value 的 leaf 使用 entry-count hysteresis：
  - split 条件：`len(inodes) > 16` 或 `size >= 1MB`
  - 单 entry 大 value 无法继续拆分，因此 `len < 2` 不 split
  - 2 个及以上 entry 可以合法拆分，所以 byte guard 会生效

- 修改 `splitTwo`
  大 value leaf 采用 `len(inodes)/2` 对半 split；普通 node 保留原有 `FillPercent` + 字节阈值 split 行为。

- 新增 `mergedSizeAndLargeValueLeaf` / `canMergeWith`
  在 merge 前计算合并后的 size 和大 value 策略，只有合并结果不会立即满足 split 条件时才允许 merge：
  - 大 value leaf：`mergedLen <= 16 && mergedSize < 1MB`
  - 普通 node：`mergedSize < 192KB`，但保持原有最小 key 约束下的兼容行为

- 修改 `rebalance`
  大 value leaf 的早退条件从字节阈值改为 `len >= 4 && size < 1MB`，并在 append sibling 之前调用 `canMergeWith`。如果合并会制造一个马上 split 的节点，则保留稀疏 leaf，后续可再考虑 borrow/redistribute。

### 评审后补强

评审指出 1-2 entry 场景可能绕过 byte safety guard。修复后语义为：

- 1 entry：无法拆分，允许超过 `maxLargeValueLeafBytes`
- 2 entries：可以拆成 `1/1`，因此必须受 `maxLargeValueLeafBytes` 约束

同时落实了评审建议 A：将大 value 检测与 size 计算合并，减少 split/rebalance 热路径上的重复 O(n) 扫描。

### 新增测试

新增 `node_large_value_test.go`：

- `TestLargeValueLeafSplitUsesEntryCount`
  验证 16 个 50KB value 保持单 leaf，第 17 个 value 按 entry count split 为 `8/9`。

- `TestLargeValueLeafMergeDoesNotCreateImmediateSplit`
  构造 `16/8/9` leaf 分布，删除中间 leaf 的多数 key 后验证不会 merge 成 17-entry leaf 再 split，并断言删除提交没有新增 split。

- `TestLargeValueLeafSplitHonorsByteGuardAtTwoEntries`
  验证两个超过 1MB 合并大小的大 value entry 会按 byte guard split 为 `1/1`。

- `TestLargeValueLeafMergeHonorsByteGuardAtTwoEntries`
  直接测试 `canMergeWith`：两个单-entry leaf 合并后超过 1MB 时拒绝 merge，低于 1MB 时允许 merge。

### 验证

已通过：

```sh
go test -run 'TestLargeValueLeaf' -count=1 -v
go test ./...
go vet ./...
```

其中 `go test ./...` 通过，根包耗时约 14.1s；`go vet ./...` 无输出。说明大 value leaf 策略没有破坏普通 split/rebalance、snapshot、cursor、stats 或公开 API 路径。


---

## 追加修复 — etcd 兼容性与 B+tree rebalance 修复 ✅

### 背景

在 `vmbolt v0.4.0` 作为 Kubernetes/etcd backend 存储替换 bbolt 的测试中，etcd 日志出现：

```text
range failed to find revision pair
key="/registry/minions/kwok-b-0130"
revision-main=213498
revision-current=298547
len-revpairs=1
len-values=0
```

该现象说明 etcd 的 MVCC index 仍认为某个 revision 存在，但 backend `key` bucket 中对应 value 已经不可见，属于 B+tree 结构或数据引用语义导致的 backend 不一致。

后续确认：测试中的 etcd 代码没有启用 `BucketModeAppend`，真实条件是传统 `BucketModeBTree`，但会把 `FillPercent` 设置为 `0.9`。因此 50KB value / 1MB leaf 的 Append 边界测试只能作为补充覆盖，不能作为本次丢数据问题的主因判断。

### 修复 1：`Bucket.Put` 拷贝 value

commit：`a446613 fix: copy values on put`

bbolt 兼容语义要求 `Put` 写入后，调用方继续修改原始 `value []byte` 不应影响已写入的数据。此前 vmbolt 只拷贝 key，没有拷贝 value：

```go
c.node().put(newKey, newKey, value, nil, 0)
```

这会让 etcd/backend 这类复用 buffer 的调用路径把后续写入污染到已提交数据中，造成 value 被覆盖或看起来“丢失”。

修复为：

```go
newValue := cloneBytes(value)
c.node().put(newKey, newKey, newValue, nil, 0)
```

并新增/补强回归测试：

- etcd revision bucket compaction-like deletes 后 live revision 仍可读。
- 删除非最左 leaf 的第一个 key 后，父节点 separator 在提交后仍能正确定位剩余 key。
- 同一事务中删除 leaf 首 key 后再插入 gap key，提交后删除/插入/相邻 key 均可见性正确。
- 50KB value、1MB leaf 下删除 leaf 第一个 key 并清空 leaf 后，剩余 key 仍可读且无空非根节点。

### 修复 2：移除 `Bucket.FillPercent` 字段，改为 getter

commit：`6a2b6e4 refactor: replace fill percent field with getter`

`FillPercent` 已经是 `bucketLayout` 的一部分，继续在 `Bucket` 上保留一个 public 字段会形成两份状态：

```text
Bucket.FillPercent
Bucket.layout.fillPercent
```

这要求在 split、publish、restore 等路径不断同步，容易出现 layout 和字段值不一致。修复后：

- 删除 `Bucket.FillPercent float64` 字段。
- `SetFillPercent` 直接写入 `b.layout.fillPercent`。
- 新增 `FillPercent() float64` 方法读取当前 layout 值。
- 测试和 snapshot restore 路径改用 `SetFillPercent(...)` / `FillPercent()`。

兼容影响：过去直接赋值 `b.FillPercent = 0.9` 的代码需要改为：

```go
b.SetFillPercent(0.9)
```

### 修复 3：Append 配置断言 helper

commit：`bfbce29 feat: add append optimized helper func`

新增：

```go
func (b *Bucket) AssertAppendOptimized()
```

用于在需要强依赖 Append 优化模式的调用路径中快速断言：

```text
mode == BucketModeAppend && fillPercent == 1.0
```

注意：本次 etcd 丢数据复现后来确认不是 Append 模式引起，该 helper 只用于配置校验，不属于根因修复。

### 修复 4：B+tree rebalance 按 child 指针处理父子关系

commit：`0c8500c fix: rebalance child nodes by pointer`

在真实条件 `BucketModeBTree + FillPercent=0.9` 下，`TestEtcdKeyBucketLiveRevisionsSurviveCompactionLikeDeletes` 可复现结构损坏：

```text
check: bucket "key" node ... keys not strictly ascending
```

根因是 rebalance 过程中依赖 `child.key` 在父节点中定位 child：

```go
sort.Search(parent.inodes, child.key)
```

但删除 leaf 第一个 key 后，dirty child 的 `key` 可能在 finalize 刷新父 separator 之前保持旧值。此时 sibling 选择或父 entry 删除会基于 stale key 走错位置；更严重的是，dirty map 中已经被 merge/remove 的节点后续仍可能再次 rebalance，最终导致 branch inodes 乱序或 key 不可达。

修复内容：

- `childIndex(child)` 优先按 `inode.child == child` 指针身份定位。
- 新增 `delChild(child)`，父节点删除 child entry 时按指针删除，不再按 stale separator key 删除。
- merge/remove 后将脱离树的 dirty node 标记为 `deleted`，清空 `parent`，后续 dirty map 遍历 rebalance 时直接跳过。
- etcd 回归测试改为真实模式：`BucketModeBTree + FillPercent=0.9`。
- 50KB value / 1MB leaf 测试增加 B+tree + `FillPercent=0.9` 的 left/middle/right leaf 删除覆盖，Append 保留为额外边界覆盖。

### 验证

已通过：

```sh
go test -count=1 -run 'TestEtcdKeyBucketLiveRevisionsSurviveCompactionLikeDeletes|TestLargeValuesDeleteFirstKeyThenEmptyLeaf' ./...
go test -count=1 ./...
```

其中目标回归在修复前稳定失败，修复后通过。全量测试通过，说明该修复没有破坏已有 split/rebalance/delete、cursor、snapshot、stats 或公开 API 路径。

## 性能优化 1 — 缓存已发布数据库大小 ✅

日期：2026-07-10

### 背景与思路

etcd backend 在提交后的读写事务创建路径中会调用 `Tx.Size()`。此前 vmbolt 每次都递归扫描所有 bucket 的完整 B+tree；在 Kubernetes 大量 MVCC revision 下，这把一个元数据查询放大为 O(全库节点数) 工作。

本次把 size 作为已发布 immutable 状态的一部分：

```text
dirty node subtreeSize
        ↓
bucketState.size
        ↓
dbState.size
        ↓
Tx.Size() O(1)
```

- `node.subtreeSize` 缓存节点及其全部后代的逻辑大小。
- spill 完成 split/rebalance/finalize 后，只递归刷新 dirty COW 路径；未修改共享子树直接复用已发布缓存。
- `bucketState.size` 保存单 bucket 总量，`dbState.size` 保存数据库总量。
- commit 从旧 `dbState.size` 出发，对删除/替换/新增 bucket 做减旧加新的增量计算。
- 只读、仅触碰 bucket、layout-only 和未修改写事务直接返回 `tx.base.size`；真正修改树的写事务仍用递归当前视图，保持提交前精确语义。
- `treeDirty` 是事务级 O(1) 状态，避免为了判断是否修改而扫描所有已触碰 bucket。

### 修改

- `node.go`：新增内部 `subtreeSize`。
- `bucket.go`：COW 时复制缓存；spill 后刷新 dirty 子树；发布 bucket size。
- `db.go`：扩展 immutable `bucketState` / `dbState` size。
- `tx.go`：O(1) 快路径、事务结构修改标记、提交总量增量维护。
- `tx_size_internal_test.go`：递归 oracle 与 pinned-state 内部测试。
- `db_whitebox_test.go`：新增 `BenchmarkTxSizeScaling`。

### TDD 证据

生产代码修改前：

```text
go test -run '^TestTxSizeUsesPinnedPublishedTotal$' -count=1 -v
Size() = 0 after hiding pinned root, want cached total 12320
FAIL
```

生产代码修改后，以下行为通过：

- pinned published total 不再依赖 root 遍历；
- committed cache 与独立递归 oracle 一致；
- 未提交 overwrite/delete/create 的当前视图精确；
- bucket delete、rollback、layout-only commit 正确；
- create-then-delete 与 delete-then-same-name-recreate 正确；
- replacement 后旧读事务仍保持旧 total；
- snapshot restore 重建正确缓存。

### 性能对比

命令：

```sh
go test -run '^$' -bench '^BenchmarkTxSizeScaling$' -benchmem -benchtime=1s -count=5
```

以下为 5 轮中位数：

| 已提交 key 数 | 修改前 | 修改后 | 加速 | allocs/op |
|---:|---:|---:|---:|---:|
| 1,000 | 3,353 ns/op | 2.931 ns/op | 约 1,144× | 0 → 0 |
| 100,000 | 350,430 ns/op | 3.159 ns/op | 约 110,930× | 0 → 0 |

100K/1K 扩展倍率从约 `104.5×` 降为约 `1.08×`，表明 committed `Tx.Size()` 已从树规模相关扫描变成常数时间读取。

审查后在循环末加入 `StopTimer()`，使最终数据严格排除 sink 写入与 deferred cleanup。修改前基准未显式停止计时，但这些都是每个 sub-benchmark 一次的固定成本，并被当时的 `b.N` 摊薄；比较应理解为数量级与复杂度证据，而不是跨机器的绝对延迟保证。

### 验证

```sh
go test -run 'TestTxSize|TestTx_Size|TestSnapshot' -count=1 -v
go test ./...
go test -race ./...
make fmt
git diff --check
```

全部通过。全量 race 用时约 63 秒。

### 独立代码审查

审查文档：`.docs/review-cached-size.md`。

- Critical：无。
- Important：缺少 create/delete 目录组合覆盖；已补测试并关闭。
- Minor：benchmark 计时边界包含固定清理成本；已加入 `StopTimer()` 并关闭。
- 审查确认未发现缓存漏算、重复计算、发布后可变性或 snapshot/COW 隔离问题。
- 最终 verdict：可以提交。

## 性能优化 2（修订版）— 统一 BTree split 与 append 删除压缩 ✅

日期：2026-07-10

### 基准驱动的设计调整

先对 `AppendMode` 与 `BTree + FillPercent=1.0` 做相同 workload 对照。50K、384B value 顺序写的单次初测为 BTree 90.5ms、Append 161.9ms，但多轮复测显示主要是单次 benchmark 噪声；3 轮、每轮 2 次的中位数收敛到 BTree 151.9ms、Append 152.3ms。两者最终均为 325 leaves、99.58% leaf 利用率。

50KB value、5,000 keys 的 K8s 形态对照也显示最终均为 250 leaves、97.74% 利用率；专用 append split 没有稳定的树形收益。因此方案调整为：

- 保留现有配置符号作为标记/便捷入口，但不再保留专用 append split 算法；所有 split 统一使用普通 BTree `splitIndex`。
- `SetAppendOptimized()` 的实际含义收敛为设置 `FillPercent=1.0`。
- `SetAppendRightMinKeys()` 不再影响 split。
- 删除压缩仍保留，并且使用当前节点类型的 `maxNodeSize()/4` 阈值。

### 删除压缩结果

旧 append 删除逻辑（不合并非空 sparse sibling）在 50K keys、每 97 个保留一个的 compaction 中留下约 325 个 sparse leaves，scan 约 14.8µs。启用通用删除压缩后约 8 leaves，scan 约 11.0µs；删除 commit 成本约从 34ms 增至 90ms，换取约 40 倍更少的叶节点。

在最终加入“合并后不得超过 node size”保护后，3 次单次 benchmark 的压缩结果仍保持 6–9 leaves、约 9.4–11.9µs scan；BTree 与 append 标记的树形和扫描成本收敛。

### 实现与测试

- `node.go` 删除 `appendHint`/`appendSplitIndex` 专用路径。
- `bucket.go` 保留配置入口，但统一 split；append right-min 参数不再参与节点布局。
- `node.rebalance` 使用节点类型阈值，检查组合节点大小，并处理 parent 单 child 的向上折叠。
- `node_test.go` 新增统一 split、oversized sibling、快照隔离回归。
- `append_policy_bench_test.go` 保存 BTree/append 标记的顺序写、compaction、scan 和 50KB workload 对照逻辑。

### 验证与审查

```sh
go test ./...
go test -race ./...
make fmt
git diff --check
```

均通过。独立审查结论保存于 `.docs/review-unified-append.md`：初次发现的 oversized merge、COW 隔离和语义澄清均已处理，最终无 Critical/Important/Minor finding，verdict 为可接受。
