# WAL + BMSP 实施记录

## 执行规则

- 按 `.docs/ETCD_WAL_BMSP_MODIFICATION_PLAN.md` 分阶段实施。
- 当前尚未生产使用，不保留 BMSP v1 或旧集成路径兼容性。
- 每个阶段完成后记录实现、测试结果和遗留项。
- 每次代码实现必须由独立子 Agent 评审；修正意见后重新评审，直到无异议。

## 基线

```text
vmbolt  28f1048
etcd    a0614505a (/home/zmy/work/go/etcd)
```

开始时保留的用户工作树改动：

```text
vmbolt: ?? AGENTS.md, ?? btree_fuzz_test.go, ?? .docs/
etcd:   M .gitignore, ?? AGENTS.md, ?? CLAUDE.md
```

这些文件不属于本次实现，不覆盖、不删除。

## Phase 0-2：vmbolt BMSP v2

状态：通过。

目标：

- BMSP v2 metadata、layout、长度、计数、SHA-256 和严格 EOF 校验。
- `WriteCheckpoint` / `RestoreCheckpoint` 严格 API。
- decoder ownership insert，降低 64-byte key / 50-KiB value 恢复 allocation。
- corruption、bounds、short-write、determinism、concurrency 测试与 benchmark。

### 已实现

- BMSP v2 48-byte header：version、flags、Raft index/term、cluster ID、reserved。
- bucket record 保存 fill percent、leaf/branch node size。
- 64-byte footer：payload length、bucket/KV count、SHA-256。
- checksum 覆盖 header、完整 payload 和 footer 前 32 bytes；footer 后强制 EOF。
- `Tx.WriteCheckpoint` 返回精确 encoded bytes/count/checksum。
- `DB.RestoreCheckpoint` 在单个写事务内完成 metadata、长度、顺序、count、checksum 和 EOF 校验，全部成功后才发布。
- bucket/key/value 在 allocation 前执行格式上限、平台 `int` 和 `MaxBytes` remaining 检查，并为必需的 terminator/footer 预留空间。
- decoder 验证 bucket/key 严格递增，拒绝重复和逆序。
- `putOwnedWithCursor` 直接转移 key/value ownership，并复用 cursor；普通 `Bucket.Put` 继续复制调用方 buffer。
- decoder 复用 4/8-byte 数字 scratch，避免每条记录的长度字段逃逸 allocation。
- `WriteTo` / `Restore` 直接使用 BMSP v2 零 metadata 包装；不实现 v1 reader。

### 新增验证

- v2 deterministic round trip、metadata、layout 和 `Tx.Check()`。
- 固定 116-byte empty snapshot golden，独立锁定 wire format 和 checksum。
- empty DB encoded size `116`，明确不等于 `Tx.Size()`。
- header/footer 字段损坏、checksum、任意截断、trailing bytes。
- metadata mismatch、length bomb、`MaxBytes`、非空/read-only/closed DB。
- short writer partial byte count、closed Tx。
- 底层 reader I/O error cause 保留，EOF/UnexpectedEOF 才归类为 corruption。
- pinned snapshot 与并发 writer。
- duplicate/unsorted key、普通 `Put` copy isolation。
- 64-byte key / 50-KiB value allocation regression test 与 benchmark。

### 测试结果

```text
go test ./...                         PASS
ENABLE_RACE=true make test            PASS (54.569s)

BenchmarkCheckpointWrite64BKey50KiBValue:
  388-409 MB/s, 41,432 B/op, 10 allocs/op

BenchmarkCheckpointRestore64BKey50KiBValue:
  241-266 MB/s, 128,852,040-056 B/op, 4,879 allocs/op
  snapshot bytes: 102,552,143
  allocation ratio: about 1.26x
  allocations: about 2.44/record
```

说明：v2 benchmark 包含 SHA-256，不能与旧 `io.Discard` 无 checksum 基线直接比较吞吐；allocation 已达到计划的 `<=1.40x` 和 `<=3.5/record`。

### 评审

- correctness 首轮：提出无效 `RequireV2`、reader error cause 丢失、checksum mutation 未命中 checksum、缺 footer-size 覆盖；已全部修正。
- performance/API 首轮：另提出 0.9 fill 优化实际不参与 commit split、缺固定格式 golden；已移除无效优化并加入 golden。
- correctness 复审：无异议；`go test -count=1 ./...`、`go vet ./...`、`git diff --check` 通过。
- performance/API 复审：无异议；相关 race 测试通过。

结论：Phase 0-2 评审通过。

## Phase 3-5：etcd checkpoint 集成

状态：已放弃并全部撤销。

> 2026-07-17 按用户指示停止 etcd 集成，由用户自行实现。本节后续内容仅保留撤销前的历史记录，所述代码、测试和评审修正均已从 `/home/zmy/work/go/etcd` 工作树撤销，不代表当前 etcd 状态。

目标：

- 本地 snapshot 生成 BMSP checkpoint，并按 temp/write/sync/close/rename/directory-sync 发布。
- BMSP、Raft `.snap`、WAL marker 完整后才能 release WAL。
- 启动时选择三件套候选、严格恢复 BMSP，并从对应 marker 重放 WAL。
- peer snapshot 使用 index/term 匹配的完成文件和精确 `Stat().Size()`。

### 撤销前历史：Phase 3 原子 checkpoint 与 vmbolt backend

- etcd backend 已切换到 `github.com/13eholder/vmbolt`，数据库运行态仅存在内存中；保留的 bbolt 配置字段不再控制存储实现。
- 新增 backend `Checkpoint(meta)`、`SnapshotWithMeta(meta)` 和 `NewFromCheckpoint`；restore 在启动 batch writer 前完成，并执行 `Tx.Check()`。
- 普通 `Snapshot()` 先将 BMSP 输出到临时文件，再以真实文件长度提供 maintenance/transport，完全移除 `Tx.Size()` 作为 encoded size 的语义。
- 本地 Raft disk snapshot 在发布 Raft `.snap` 和 WAL marker 前，先 pin 相同 index/term/cluster ID 的 BMSP checkpoint。
- `.snap.db` 使用 `CreateTemp -> Write -> file fsync -> close -> link(no-replace) -> remove temp -> directory fsync`；避免 `exists + rename` TOCTOU，Raft `.snap` 使用 temp/file sync/close/rename/directory sync。
- 同名 `.snap.db` 只有 metadata、长度、SHA-256 和完整内容 digest 一致时才幂等成功；不同内容或已有损坏文件直接报错，不覆盖。
- 本地可信 checkpoint 正常发布路径以 writer byte count 对照 `Stat().Size()`，不再额外全文件读取；网络接收和冲突路径继续执行完整 BMSP 校验。
- checkpoint pin 在编码完成后立即释放；即使创建临时文件失败，也由调用方关闭，不延长 COW 引用生命周期。

### 撤销前历史：Phase 4 启动恢复、WAL 回退与 retention

- 启动按 WAL snapshot marker 从新到旧尝试完整候选；每个候选同时切换 Raft `.snap`、BMSP 和 WAL open 起点。
- BMSP 严格校验 index/term/cluster ID，恢复后要求 meta bucket consistent index/term 与候选完全一致，并执行 tree/schema validation。
- 任一 checksum、metadata、tree、schema、v2 snapshot 或 WAL continuity/committed-tail 错误都会关闭候选 DB/WAL，再尝试更老候选；schema/v2 校验位于候选循环内，不会阻断更老候选。
- 第一次 checkpoint 前允许从 WAL index 0 恢复，但要求 WAL entries 从 index 1 连续可用；已裁剪或不连续时失败，不允许静默空库启动。
- 恢复成功后保留 `.snap.db`，不再 rename 成主 `member/snap/db`。
- retention 只把 `(WAL marker, term-index.snap, index.snap.db)` 当作清理单元，使用本地权威 cluster ID 校验 Raft CRC 和 BMSP metadata/length/SHA-256；至少存在两个完整三元组后才建立 release boundary。
- 建立 boundary 后删除其之前的完整与残缺 `.snap`、`.snap.broken`、`.snap.db`，并删除 boundary 所在 WAL segment 之前的 WAL 文件；快照目录和 WAL 目录均执行 fsync。
- 已停用 `.snap`、`.snap.db`、WAL 的独立 suffix/count purge，避免拆散恢复单元；启动时清理 `.tmp-*` 临时文件。

### 撤销前历史：Phase 5 节点间 snapshot

- 发送端优先打开 index/term/cluster ID 完全匹配且通过长度/SHA-256 校验的 durable `.snap.db`。
- 没有匹配文件时，生成带当前 metadata 的完成临时 BMSP 文件；pin transaction 在传输前已经释放，传输结束删除临时文件。
- `snap.Message` 使用完成文件的精确长度，不再依赖 backend tree size。
- receiver 从 Raft message 和本地 cluster ID 构造 expected metadata，先写临时文件并完成 header/footer/payload length/SHA-256 校验，再原子发布。
- 传输中断、损坏、term/index/cluster mismatch 不产生正式 `.snap.db`；重复同内容接收幂等，不同内容拒绝。
- live apply 用 fresh vmbolt DB 恢复 checkpoint，并再次要求内部 consistent index/term 等于 Raft snapshot metadata。
- `OpenDBCheckpoint` 在同一个已打开 FD 上完成校验并返回，移除 validate-close-reopen TOCTOU；临时 snapshot 删除失败只记录/忽略，不再触发进程 panic。

### 撤销前历史：测试调整与结果

- 新增启动最新损坏/schema 不支持/v2 无效回退、WAL-only 首次恢复、WAL committed-tail 缺失拒绝、三元组不足与外部 cluster 拒绝、旧残缺文件清理、receiver corruption/mismatch/idempotency 测试。
- 新增同索引不同内容并发发布、目录 fsync 失败幂等重试、checkpoint consistent index、WAL segment 物理清理测试。
- 原先依赖关闭/reopen 主 bbolt 文件的单元测试改为显式 BMSP checkpoint/reopen；文件 hash 断言改为内存 backend state hash。
- server module 全量测试：

```text
cd /home/zmy/work/go/etcd/server
go test ./... -count=1    PASS
```

### 撤销前历史：首轮评审修正

- crash consistency：修正 WAL `HardState.Commit` 超过实际 entry tail 仍被接受、schema/v2 候选提前退出、cluster ID 自校验、首个三元组过早 release、目录 fsync 重试、同名发布竞态、校验后 reopen、WAL/残缺快照不清理、bootstrap 错误路径 WAL 泄漏。
- API/performance：本地正常发布去除重复全文件 checksum 读取，以 `Stat().Size()` 校验 writer byte count；checkpoint 编码结束立即释放 pin；临时文件清理失败降级为非致命。
- transport/tests：补齐并发发布、恢复候选、retention、WAL tail/物理清理和 fsync retry 故障测试。

撤销结果：etcd 工作树仅保留用户原有的 `.gitignore` 修改以及未跟踪的 `AGENTS.md`、`CLAUDE.md`；本次新增或修改的其他 etcd 文件已全部恢复。

后续范围：只继续优化 vmbolt 的快照格式与命名、vmbolt 恢复路径、快照读写性能。
