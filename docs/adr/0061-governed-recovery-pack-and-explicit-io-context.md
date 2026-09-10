# ADR-0061：Recovery Pack 受治理数据路径与显式 I/O 上下文

- 状态：Implemented；性能与硬件认证未完成
- 日期：2026-09-10
- 前置：ADR-0058～0060

## 问题

Recovery pack 是 checkpoint、启动恢复、在线 verify 和 backup 完整性证明的共同根。当前实现使用有界页、双 CRC、强摘要和原子 immutable publication，但顺序读写、file/directory sync、link/remove 尚未进入进程级 device governor。直接在 `BodyWriter` 每次写 header/payload 时申请额度会计量用户态 `BufWriter` 接收量而不是真正的底层写入，并增加每页固定开销；只在整文件外层申请额度则会让大 pack 长期独占设备且超过 request byte cap。

同时，设备身份与工作类型是两个不同维度。启动恢复、在线 checkpoint/verify 和 backup validation 必须共享同一个物理设备 governor，但分别属于 commit-recovery、maintenance 和 bulk。固定在底层 parser 中选择 class 会使后台扫描错误抢占前台恢复权重。

## 决策

### 共通 stream adapter

在 `resource-governor::stream_io` 增加 `GovernedWriter<W>`，与现有 `GovernedReader<R>` 对称：

- 每次真实 `Write::write`/`write_vectored` 最多暴露 `max_request_bytes`，permit 覆盖底层调用及 `Interrupted` 重试；完成字节使用底层实际返回值；
- vectored 路径只构造 iovec 元数据窗口，不拼接 payload；零长度 write 是 no-op；底层越界返回、失败和 Drop 均不得泄漏 operation/bytes；
- `flush` 直接转发。buffer drain 的数据由 write permit 计量；file sync 必须由调用方显式使用 metadata operation，不能把 userspace flush 冒充耐久屏障；
- admission stable error 保留为 `io::Error` source，组件边界恢复原 code/retryable。

Recovery pack writer 的层次固定为：

`BodyWriter -> DigestingWriter -> BufWriter -> GovernedWriter -> File`

摘要覆盖逻辑文件字节，data permit 覆盖 `BufWriter` 真正下推的 I/O 窗口。buffer 仍为固定 64 KiB；不改变 file/page/record header、CRC、压缩选择、摘要和文件名。

Reader 固定为：

`DigestReader -> BufReader -> GovernedReader -> File`

因此解析器保持格式中立，页分配/解压上限和 encoded/decoded CRC 顺序不变。

### API 与上下文

Recovery pack 提供显式 `*_with_governor` API，参数同时包含 caller-owned `DeviceIoGovernor` 与 `IoContext`。兼容 API 内部创建隔离默认 governor：publish/reclaim 默认 maintenance，visit/verify 默认 commit-recovery。Engine 不使用隔离路径。

WAL scan 同步增加显式 context 变体。Engine 分类固定为：

| 调用 | I/O class |
|---|---|
| Database open、恢复 proof 构建与第二遍 replay | commit-recovery |
| checkpoint pack 构建、在线 verify、pack reclaim | maintenance |
| backup 目标 pack+WAL 完整性验证 | bulk |

class 由编排层选择，WAL/recovery-pack crate 只执行显式上下文。不得用线程局部默认值替代跨 crate 参数；这批实现仍为同步调用，context 可复制且不跨 await。

### Publication 与元数据

下列 recovery pack 操作必须使用同一 context 的 metadata permit：file sync、hard link immutable name、temporary unlink、directory sync，以及首次目录创建后的父目录 sync。publication fault hook 的相对顺序不变，permit 不是 publication commit point；link 后的不确定失败继续由既有错误/恢复协议处理。

普通 open/stat、目录枚举暂不逐项 admission：它们仍受 entry/file/byte 上限约束，后续必须依据 metadata 密集基准决定是否纳入，文档不得称完整 metadata IOPS 治理。

## 故障与资源不变量

- 任意 I/O error、admission timeout、visitor error 或 unwind 后，静止 snapshot 的 queued/inflight operation/bytes 必须为零。
- data admission 失败前不得调用底层 writer；部分写失败按实际字节记 failed，publication 不返回 descriptor。
- sync/link/remove/directory-sync 失败继续走现有旧根/新根恢复矩阵；governor 不能吞掉或重排 fault hook。
- max request 小于 header/page/record/64 KiB buffer 时必须透明分窗；最终文件、descriptor、CRC、digest 与无 governor oracle 逐字节相同。
- 所有实现保持 safe Rust，对 x86-64/ARM64 使用同一权威语义，不增加架构专用文件格式。

## 验证与性能裁决

1. 共通 writer 单测覆盖 scalar/vectored 短写、`Interrupted`、`WriteZero`、底层越界、admission stable error 和零泄漏。
2. Recovery pack 使用 16-byte request cap 覆盖 raw/adaptive、dedicated oversized page、publish/visit/reclaim 与 data/metadata class 计数；原 fault/unwind/corruption 测试保持通过。
3. Engine 指标断言 checkpoint 增加 maintenance，restart 增加 commit-recovery，backup validation 增加 bulk，且静止归零。
4. 在持久工作盘进行 production raw/governed 30 对 pack publish/visit，保存真实文件、压缩分布、syscall、governor/source bytes、P50/P95/P99 与配对区间。热缓存分项不得称 HDD。
5. 真实机械 HDD 的冷/热、队列深度 1/2/4、checkpoint 与查询混合干扰、原生 x86-64/ARM64、24h/7d/30d 仍是硬门禁。

本设计不授权启用 io_uring、Direct I/O 或更改压缩默认。只有端到端证据在两个架构和目标设备上同时满足收益、正确性与尾延迟门槛时，才能以独立 backend ADR 评审。

## 实现结果

`GovernedWriter`、stable metadata operation、recovery pack 显式 governor/context API 与 Engine 分类注入已经落地。writer 的实际层次和 reader 的实际层次与本 ADR 一致；pack/WAL 格式、CRC、压缩决策与强摘要未改变。兼容 API 仍可独立使用，Engine 不走隔离默认 governor。

共通层 14 个测试和 recovery pack 9 个测试通过。新增 pack oracle 在 16-byte request cap 下生成含普通页和 dedicated oversized 页的文件，与兼容路径逐字节相同；publish 的 maintenance completed bytes 等于 descriptor bytes，bulk visit 的 completed bytes 同样等于 descriptor bytes，data/metadata 均有计数且静止后无 in-flight。Engine 分类测试确认 checkpoint、restart 和 backup 分别增加 maintenance、commit-recovery 与 bulk 的完成字节。

尚无本批 production 30 对报告，普通 open/stat/目录枚举仍未逐项 admission，真实机械 HDD、原生 ARM64 与长期混合负载门禁保持未完成。
