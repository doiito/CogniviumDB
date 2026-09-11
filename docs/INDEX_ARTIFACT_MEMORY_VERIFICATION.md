# 索引制品加载内存验证记录

日期：2026-09-11。设计：[ADR-0080](adr/0080-parent-governed-index-artifact-load-memory.md)。设计提交 `71bd5d0`，资源失败语义修订提交 `6ec45b1`，snapshot foundation 提交 `0189771`，Engine 接入提交 `3288e6b`，性能夹具提交 `2dc9dab`，单位成本报告修订提交 `c8ef29a`。

## 已实现边界

- `index-artifact-local::memory` 接收调用方拥有的 `SharedMemoryBudget` 子池，分别计量 Manifest 瞬时准入、完整 snapshot 准入和拒绝；Engine 生产路径不能使用隔离默认池。
- Manifest 在 metadata 类型/长度检查后、内容读取和 buffer 分配前按实际编码长度准入；完整 snapshot 在 metadata-only export 完成后、首个 payload byte 前以 checked `snapshot_charge_v1` 一次准入。charge 覆盖 payload、Manifest 工作集、文件条目和固定 owner 开销，随输入单调且不会溢出。
- `ArtifactSnapshot` 的私有 opaque owner 由 clone 共享，最后一个 owner drop 才同时归还子池与进程父池；accounted read primitive 必须借用 reservation capability。该 owner 只覆盖原始 artifact bytes，不覆盖 provider 解码后的 postings、vector 或 graph 常驻结构。
- `--index-artifact-load-memory-bytes` / `COGNIVIUM_INDEX_ARTIFACT_LOAD_MEMORY_BYTES` 默认 1 GiB+8 MiB，必须非零且不超过 `--process-retained-memory-bytes`；Engine 在创建数据目录前预检。
- `ARTIFACT_MEMORY` 保持 retryable/backpressure。启动读取 Catalog active generation 时直接停止且不 quarantine；在线构建刚发布但尚未入 Catalog 的孤儿输出以明确资源原因隔离，释放资源或提高上限后可用相同幂等键和同一 generation 重试。
- `/metrics` 暴露 `index_artifact_load_memory` 的 used/peak/limit，以及 Manifest/snapshot 成功准入总数和拒绝总数。计量是 allocation ownership estimate，不是 allocator RSS、page cache 或 cgroup 峰值。

## 正确性证据

模块测试覆盖 charge checked/单调/payload 下界、父子竞争、拒绝可重试、clone 不重复计费、最后 owner 释放、Manifest 拒绝前零 content read、snapshot 拒绝前零 payload read，以及既有发布、摘要、目录集合、symlink、特殊路径、故障注入和 quarantine 矩阵。

Engine 测试覆盖不相容 child limit 在建目录前失败；正常 BM25 publish/open 后子池 used=0、父池 peak 不小于子池；1-byte 上限返回 `ARTIFACT_MEMORY`，不写 Catalog，隔离未引用输出后同一幂等键重新生成 generation 2；启动 1-byte 上限不移动 active generation 或增加 quarantine，恢复默认预算后 generation 2 正常重开。成功路径每次恰好一次 Manifest 与一次 snapshot 准入，拒绝路径不伪造成功计数。

`TMPDIR=/dev-data/ai-test/project_report/td_agent/.cognivium-test-tmp ./scripts/verify.sh` 已在允许本地回环 socket 的执行边界以退出码 0 通过：format、workspace Clippy/tests、locked production build、Rust/Go/Java 8 SDK、C11/C++17 ABI、ASan/UBSan/LSan=0、发布/WAL/备份/恢复故障注入与独立进程退出矩阵、实际旧 writer，以及 Raw/Zstandard/LZ4 × auto/portable CRC 的八组服务 E2E。Engine 97 个非 ignored 测试全部通过，其中包含本批 4 个数据库级资源测试；`index-artifact-local` 16 个默认测试全部通过，人工持久性能项独立执行通过。单文件 3,000 行架构门禁通过；新增性能模块 326 行，`engine.rs` 为 698 行。

提交 `840a5b8` 的远端 [CI run 34602135415](https://github.com/doiito/CogniviumDB/actions/runs/34602135415) 没有执行产品步骤：`quality-x86-64`、`quality-arm64`、`audit` 均为 `steps=[]`，check-run 注解明确指出账户近期付款失败或 spending limit 需要提高；跨架构 consumer 随之 skipped。这是外部 runner/计费阻断，不是产品测试失败，也不能记为通过。修复账户状态后必须重新运行该提交或后续候选的完整原生矩阵。

## 持久文件与固定成本

原始报告：[2026-09-11-index-artifact-load-memory.json](performance-reports/2026-09-11-index-artifact-load-memory.json)，SHA-256 `ecd144adbfb39c279276445c7addedd3768486682aad52351fc28f8fae51b793`，实现 revision `c8ef29aabe3c1c92cd58e74af92d9b9a84709fe9`。production profile，x86-64、Linux/WSL2、`/dev/sdd1` ext4、`ROTA=1 Virtual Disk`、非独占宿主；数据和报告均在持久路径，不使用 `/tmp`、tmpfs 或 ramfs。每个 case 在 durable publish 后执行 30 次 warm open，计时包含生产 metadata 校验、受治理 Manifest/payload read、摘要校验、分配和 snapshot owner，不含准备、发布和独立 oracle。

| case | payload / 文件 | charge | open P50 / P95 / P99 | read calls/次 |
|---|---:|---:|---:|---:|
| small | 64 KiB / 1 | 70,732 B | 0.026 / 0.042 / 0.105 ms | 8 |
| medium | 8 MiB / 64 | 8,454,296 B | 3.685 / 4.026 / 4.525 ms | 134 |
| near-limit | 56 MiB / 4,096 | 62,640,284 B | 45.492 / 47.341 / 48.222 ms | 8,198 |

每次 governor 完成字节固定等于实际 Manifest+payload；每 case 为 30 次 Manifest、30 次 snapshot 成功准入、零拒绝，最后 used=0，父池 peak 与 snapshot charge 相同。reservation-only 配对消融每样本 4,096 次父+子两级 owner 获取/释放，不分配 payload、不执行 I/O；三组 P50 为 55.3～56.4 ns/次，P95 为 57.2～61.9 ns/次，P99 为 57.8～68.9 ns/次，通过本机 P95≤100 ns 固定成本门禁。

报告的 `source_dirty=true` 来自报告创建时已存在的用户 `.gitignore` 修改和新报告路径；benchmark 代码本身已绑定上述提交。全部样本的进程 physical read bytes 为零，说明命中 OS cache；因此这些数字只关闭持久命名空间上的 warm-cache 软件计量、规模与 reservation 固定成本门禁，不是物理 HDD 冷读认证。

## 开放门禁

- provider 解码后常驻索引、build output、Engine State、查询输出仍需各自可声明、分配前验证的父级内存 contract；不能用原始 byte charge 冒充。
- 原生 x86-64/ARM64 最终提交矩阵、跨架构 artifact/backup consumer 和分架构性能仍需成功记录；cross compile 或本机确定性测试不能替代原生 ARM64。
- 目标物理 HDD 的 cold/warm、超内存启动、query+rebuild 干扰、完整启动 RTO/P95/P99、介质故障和长期 generation 债务仍开放。共享虚拟盘的 physical read=0 不得关闭这些门禁。
- 本切片不改变 artifact 格式、默认 provider、I/O request size 或 backend，也不授权 mmap、Direct I/O、`io_uring`、自定义 SIMD 或平台专用持久格式。

## 复现

```bash
COGNIVIUM_ARTIFACT_LOAD_ROOT=/dev-data/ai-test/project_report/td_agent/.cognivium-bench \
COGNIVIUM_ARTIFACT_LOAD_REPORT=$PWD/docs/performance-reports/index-artifact-load-memory.json \
  cargo test --profile production -p cognivium-index-artifact-local \
  performance::persistent_governed_artifact_load_cost --locked --offline \
  -- --ignored --exact --nocapture
```

报告路径必须预先不存在；数据根和报告父目录必须是已存在的持久文件系统路径，helper 明确拒绝 `/tmp`、`/dev/shm`、tmpfs 与 ramfs。复现者必须记录 cache、设备虚实和宿主独占性，不能把软件 governor bytes 或进程计数解释为物理设备请求。
