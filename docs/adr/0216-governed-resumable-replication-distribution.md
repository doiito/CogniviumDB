# ADR-0216：受治理、可恢复的复制包分发

状态：Accepted；服务端与严格传输客户端已实现，耐久镜像按ADR-0217实现与认证

## 背景

ADR-0210～0215 已有不可变 package、`PackageSource`/`PackageSink`、三种页 codec、来源连续性、停服 generation 安装、确认水位和安全
回收。本地 spool 不是生产网络协议：直接共享目录无法隔离主机权限，把完整 payload 放入一个 HTTP 响应无法在 64 GiB package 上满足内存和
断点恢复要求，而复用只接受 JSON、完整缓冲响应的业务客户端会破坏二进制内容类型与硬上限合同。

本设计只解决异步复制数据分发。它不把 HTTP 成功当作副本安装确认，不绕过 receiver 状态机，也不把 TLS 等同于旧主隔离或提升仲裁。

## 决策

### 1. 协议面

版本 1 提供三个只读入口：

- `GET /v1/replication/source/status`：当前 source identity/head，用于发现与可观测性；
- `GET /v1/replication/packages/next?after_commit_seq=N`：返回精确下一包 manifest；没有新包返回 `204`；gap/corruption 失败关闭；
- `GET /v1/replication/packages/{digest}/pages/{ordinal}`：返回一个 manifest-bound encoded page。

manifest 和 page 都携带协议版本、package digest、source term 与不可缓存/强 ETag 响应头。page 还携带 ordinal、encoded length、decoded length、
codec 和 decoded CRC 元数据。客户端必须将头与 manifest 逐字段交叉核对，不能只相信 URL。单页请求天然幂等；不提供任意 byte range，避免把
压缩帧中点伪装成可恢复边界。默认页保持 64 KiB，协议仍允许既有上限内的大原子 WAL record page。

### 2. 独立复制授权

新增 `replication.read` capability 和 `replica` role，resource domain 固定为 `replication`。legacy owner、reader、writer、operator 均不自动获得；
只有显式 allow、`replica` 或新式 owner 可下载。所有 handler 在 path/query 解析和 package I/O 前完成鉴权。生产必须使用 HTTPS；客户端仅允许
显式 opt-in 的 loopback 明文测试。mTLS、短期凭证和撤销由部署身份层继续作为发布硬门禁，静态 key 不是最终生产身份结论。

### 3. 服务端内存、并发与 I/O

Engine replication runtime 增加独立 transfer-memory child 和并发 permit：

- manifest 使用两遍计数后固定 buffer 编码；
- page 根据已验证 descriptor 在读取前取得 `encoded_bytes + owner overhead` reservation；
- `Bytes` 最后一个 owner 同时拥有 reservation，socket body 未释放前额度不归还；
- 一字节不足、并发竞争、分配失败和取消返回稳定可重试背压，不读取 payload；
- page 只做一次受 governor 管理的 positioned read；接收端最终仍执行 codec、decoded CRC、payload BLAKE3、record coverage 和 package digest验证。

source operation lease覆盖 manifest选择与单页打开，防止确认回收在读取中 rename；不在网络发送期间持有全局 source锁。不可变文件打开后的
descriptor/owner lease允许回收命名空间而不破坏已开始的响应，具体生命周期必须由自动化测试证明。并发与每请求字节上限是硬限制；可选 token
bucket 带宽限制在读盘前准入，并按实际发送字节结算。

### 4. 客户端与可恢复镜像

新增独立 `replication-http` 模块，不改变通用业务客户端“JSON only”合同。异步 downloader 从 next manifest 开始，逐页下载到
`LocalPackageStore` 的私有 staging writer：

1. 先验证 manifest、identity、continuity、页数和所有长度；
2. `PackageWriter::verified_pages()` 决定第一个缺页，已完成页不重复下载；
3. 每页核对响应头、长度，再由 writer 验证 decoded CRC 后持久写入；
4. 完成全部页后执行 payload digest、manifest/package digest、file/directory sync 与不可替换发布；
5. 只有本地完整 package 可被 installer 看见。

进程退出后的 staging ledger 必须由 package digest、page ordinal、已持久字节和前缀摘要绑定，并在恢复时重新验证已完成页；不能相信一个裸页计数。
下载临时状态有数量、磁盘容量和年龄上限，清理只处理带私有 owner marker 的命名空间。客户端限制重定向、跨 origin、响应大小、header重复、
content-length漂移和超时；凭证及 page 内容不得进入 Debug/trace。

该本地状态机的确定性命名空间、稳定单写者锁、ledger v1、逐页sync顺序、finalize-ready协调和故障门禁由
[ADR-0217](0217-crash-resumable-replication-staging.md)细化；网络crate不得自行实现第二套磁盘协议。

### 5. 确认与回收

下载完成不产生 acknowledgement。只有 receiver generation 已完整安装、发布并重开验证后，外部控制面才能提交 ADR-0215 的强确认。
来源回收与下载使用同一 source operation 序；已开始读取的文件 lease必须先结束，未开始的落后下载在包已回收后得到稳定“需要重新 seed”错误，
不能跳过缺口。

### 6. HDD 与双架构

网络分发默认保持 buffered positioned I/O 和现有 runtime CRC/codec dispatch。不得仅因接口是异步就启用 `io_uring`、Direct I/O 或自定义 SIMD。
候选优化必须在真实物理 HDD 上按页大小、QD 1/2/4、带宽限制、压缩分布、冷/热 cache 和前台写干扰做至少30对消融，并同时报告 network、
logical/backend/leaf I/O、CPU、wall、P95/P99与恢复重复字节。x86-64和ARM64均须原生 producer/consumer 互换；交叉编译不替代运行认证。

## 模块划分

```text
src/engine/replication/transfer.rs     # source lease、受治理manifest/page owner
src/api/replication.rs                 # 鉴权后的HTTP映射与稳定headers
crates/replication-http/               # HTTPS client、响应合同、重试分类
crates/replication-local/download/     # 有界staging ledger与恢复
```

所有文件继续保持小于3,000行；HTTP、下载状态机、本地发布和receiver安装不得合并到`engine.rs`或一个新单体文件。

## 验收门禁

1. legacy/reader/writer/operator全部403，显式`replication.read`与`replica`角色成功，鉴权发生在path解析和I/O前。
2. status、无新包204、精确next、gap、未知digest/ordinal、重复/非法header、错误content type/length/ETag均有协议测试。
3. manifest/page内存一字节不足、并发竞争、响应drop/cancel/unwind全部归零；低基数metrics区分准入、拒绝、bytes和失败阶段。
4. 每页前后网络中断、超时、短响应、重试、进程退出均只恢复到已重新验证的页边界；最终本地package逐字节等同来源。
5. Raw/LZ4/Zstandard、可压缩/高熵、64 MiB原子记录、三包重启链均经HTTP镜像后由受管副本安装并查询。
6. 下载与来源回收竞态只返回完整页/完整包或稳定缺失，不出现成功但摘要错误；安装后确认再回收的E2E通过。
7. 服务重启、客户端重启、备份恢复、只读来源拒绝管理操作与故障矩阵通过。
8. 原生x86-64/ARM64互传及物理HDD门禁通过前，功能保持Production Preview且不声称最终性能认证。

## 未关闭范围

在线 generation query lease切换、提升/旧主隔离、自动failover、同步复制、共识、跨分片、证书自动签发/轮换和对象存储镜像由后续ADR处理。
