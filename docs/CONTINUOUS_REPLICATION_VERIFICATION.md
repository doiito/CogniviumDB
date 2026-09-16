# 连续复制协议与本地包存储验证记录

日期：2026-09-16
设计：[ADR-0210](adr/0210-fenced-continuous-replication-protocol.md)

## 协议安全核心

新增独立`replication-api`安全核心，不依赖Engine、WAL文件布局或传输实现：

- 有界lineage/source标识、seed绑定及跨架构canonical BLAKE3；
- Raw、adaptive LZ4 fast、adaptive Zstandard level 1的版本化codec枚举；
- package的来源、term、seed、提交区间、record count、previous digest、payload digest及逐页offset/coverage/CRC描述；
- canonical package digest覆盖全部协议字段和页目录；
- receiver状态机严格执行来源、seed、term、连续commit和摘要链，重复最后一包仅在摘要完全相同时幂等；
- 显式term transition同时fence lineage、旧/新source、旧/新term、installed head、last package digest和seed digest；
- object-safe `PackageSource`、`PackageSink`、`PackageWriter`扩展接口，后续本地spool和网络provider不重复协议状态机。

## Raw v1包格式与本地spool

新增独立`replication-local`实现，不把存储语义耦合进协议crate：

- record固定为`CGR1 + commit_seq(u64 BE) + payload_len(u32 BE) + payload`，golden bytes测试固定x86-64/ARM64共享字节序；
- page最多4 MiB，record与page提交区间均要求严格连续；页采用统一CRC32运行时内核，包payload及canonical manifest采用BLAKE3；
- `PackageWriter`按页校验、按页顺序写入，不保留整包payload；非Raw codec以稳定错误拒绝，尚未用未验证压缩增加恢复面；
- manifest序列化与读取均受字节硬上限约束，inventory受entry硬上限约束；payload读写、seek、metadata和sync进入共享设备I/O governor；
- 发布前按文件系统allocation unit估算并持有容量reservation，保留运维emergency reserve；
- 私有staging依次完成payload sync、manifest sync、目录sync，再用`RENAME_NOREPLACE`发布并sync父目录；相同摘要并发发布只允许一个winner，loser逐字节验证已发布包后幂等成功；
- reader拒绝符号链接文件，校验目录名与package digest绑定、manifest、长度、逐页CRC/record framing和完整payload BLAKE3；
- `next_batch`只返回精确的下一提交起点，观察到未来包而缺少期望包时稳定返回continuity错误。

## 验证

协议crate的5个单元测试覆盖确定性摘要、字段绑定、连续多包、重复包、gap/overlap、摘要链、错source/lineage/seed、
term升降、精确term transition，以及页序号/覆盖/offset/长度/record count/payload digest篡改。

本地存储crate的7个测试覆盖canonical record bytes与解码、流式发布/重开/读取/完整校验、重复发布、两个并发publisher、
CRC与payload篡改、缺页中止清理、容量拒绝、manifest和inventory硬上限、提交缺口。测试工作区位于仓库所在持久文件系统，
不以`/tmp`或tmpfs结果充当磁盘证据。crate strict Clippy通过；全workspace、production build、双架构门禁的结果必须在本变更最终提交后另记。

## 未完成

已完成协议API、Raw v1 package codec和本地不可变spool，但不声称已经完成WAL范围导出、跨进程断点状态、离线generation安装、
HTTP/CLI或E2E。压缩、自定义SIMD、Direct I/O和`io_uring`仍须由相同数据、持久介质、CPU与wall组合门禁证明收益后才可启用。
高可用需求继续保持Partial；下一步接入固定WAL范围源并实现receiver的离线generation installer。
