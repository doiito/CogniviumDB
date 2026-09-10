# 父预算列式读缓存验证记录

日期：2026-09-11

设计：[ADR-0068](adr/0068-parent-governed-columnar-read-cache.md)

实现基线：`9f2cddc`

持久盘原始报告：[2026-09-11-parent-governed-read-cache.json](performance-reports/2026-09-11-parent-governed-read-cache.json)

## 已验证实现

- `common::BoundedCache::with_budget` 接受外部父子预算；filter loader 在完整 allowance 成功前不会运行，外部 pin 延长 reservation 生命周期。
- Columnar cache 保存 `SharedDecodedRows`，decoded allocation 与 reservation 不可拆分；LRU、segment unregister、cache clear/drop 只能解除自己的 owner，不能提前释放被 cursor 持有的额度。
- 每个 group 在 segment 验证时保存稳定 decoded ownership estimate。cache miss 和 scan bypass 都先取得 resident/transient reservation，再读取 source 和解码；返回 owned scan iterator 时 token 覆盖解码容器消费过程，不引入逐行深拷贝。
- resident row-group、resident filter 与 transient decode 子池共享 Engine 的 process retained 父池。memtable 继续使用自己的局部子池，不被错误复用为 Columnar 父池。
- row/filter 局部 cache limit 大于 process parent 时，Engine 在创建数据库目录前拒绝。运行时父额度不足返回 retryable `COLUMNAR_CACHE_MEMORY`，不伪装成介质损坏。
- metrics 公开 resident/transient used/peak/limit、loads、loader failures 和 memory rejections；filter cache 继续公开自身 used/peak/limit，父级 snapshot 同时可见。

## 自动化证据

模型测试覆盖：

- 两个通用 cache 子池竞争同一父额度，拒绝发生在 loader 前；clear 后外部 pin 仍计费，最后 drop 归零；
- row-group resident 满且条目被 pin 时转 transient，不超过任何局部或父级上限；
- 八线程 duplicate decode 每个在途 loader 都先持有额度，最终只发布一个 winner；
- oversized、loader error、panic/unwind、父额度拒绝与释放后重试均无 token 泄漏；
- segment unregister 删除 resident entry 后，外部 pin 仍保持 used，最后 owner drop 后归零；
- `CountingSource` 集成测试占满父额度后调用真实 SegmentReader，确认 `COLUMNAR_CACHE_MEMORY` 之前 source read calls/bytes 完全不变，释放竞争 token 后同一 reader 成功；
- Engine checkpoint/reopen 后的权威文件读取使 row-group child peak 非零，child used 不超过 child limit，且 process used/peak 覆盖 row-group/filter 子项；
- 不相容 row-group/filter limit 在数据库目录创建前失败。

最终 `./scripts/verify.sh` 门禁已通过：`storage-columnar` 48 passed/1 ignored，另有 2 项 CRC 跨 kernel 进程测试；`storage-local` 80 passed/8 ignored；Engine library 90 passed/4 ignored；workspace all-target/all-feature clippy `-D warnings`。架构/文件规模与正式文档中立性、独立 fault-injection feature graph、发布/WAL/recovery-pack/backup 的错误与进程退出矩阵、旧 writer 兼容、source-pressure 及 HTTP E2E 均以退出码 0 完成。

## 持久盘性能与内存证据

命令使用 production profile，benchmark root、report 与 `TMPDIR` 全部位于 `/dev-data` 持久 ext4 路径。20 个配置覆盖 Raw/adaptive、128 B/4 KiB payload、1/4/16 source、Put/Delete 和 1-byte/64-MiB cache；每配置 30 个交替样本 × 128 point，并逐查询核对完整行与结果摘要。

- 可容纳 resident footprint：128 B 的 1/4 source 为 259,072/1,036,288 bytes；4 KiB 为 4,322,304/17,289,216 bytes。
- 16 source 超过 group-count cap 时 resident used/peak 为 0，仍走选择性计划。
- 1-byte cache 的完整 cursor probe：128 B/4 KiB 单 group transient peak 为 32,384/540,288 bytes；14 个 case 在 cursor drop 后 used 全为 0。
- 16-source 4 KiB planned P95：Raw Put 48.5 µs、Raw Delete 42.5 µs、adaptive Put 45.9 µs、adaptive Delete 40.0 µs；相对 eager 的配对改善 95% 区间分别为 56.93%～58.12%、60.69%～62.07%、63.39%～64.51%、66.80%～67.29%。
- 热 cache 可容纳 case P95 为 0.3～2.9 µs；短 case 噪声区间跨零，不宣称普遍收益。

环境是 x86-64 WSL2 Virtual Disk，虽然块设备标记 `ROTA=1`，仍不能证明物理 HDD。OS/宿主页缓存未受控，计时窗口 `/proc/self/io` physical read 增量为 0。结果证明持久文件路径、正确性和治理后性能基线，不替代目标 HDD 冷热混合、维护干扰、原生 ARM64、超内存、cgroup RSS 或长期 SLA。

## 剩余边界

本阶段没有治理 eager parse/verify 的列输出、lazy extent、请求返回 payload、编码结果和其他 scratch；它们必须按独立 owner 生命周期继续接入，不能把本记录解释成全进程 heap 已完成。CRC/压缩策略和持久格式没有改变；默认仍为 Raw。SIMD 继续由通过 portable oracle 的运行时内核选择，io_uring/Direct I/O 在目标 HDD 的独立收益与故障语义完成前不启用。
