# 连续复制协议基础验证记录

日期：2026-09-16
设计：[ADR-0210](adr/0210-fenced-continuous-replication-protocol.md)

## 本次实现

新增独立`replication-api`安全核心，不依赖Engine、WAL文件布局或传输实现：

- 有界lineage/source标识、seed绑定及跨架构canonical BLAKE3；
- Raw、adaptive LZ4 fast、adaptive Zstandard level 1的版本化codec枚举；
- package的来源、term、seed、提交区间、record count、previous digest、payload digest及逐页offset/coverage/CRC描述；
- canonical package digest覆盖全部协议字段和页目录；
- receiver状态机严格执行来源、seed、term、连续commit和摘要链，重复最后一包仅在摘要完全相同时幂等；
- 显式term transition同时fence lineage、旧/新source、旧/新term、installed head、last package digest和seed digest；
- object-safe `PackageSource`、`PackageSink`、`PackageWriter`扩展接口，后续本地spool和网络provider不重复协议状态机。

## 验证

5个单元测试覆盖确定性摘要、字段绑定、连续多包、重复包、gap/overlap、摘要链、错source/lineage/seed、term升降、
精确term transition，以及页序号/覆盖/offset/长度/record count/payload digest篡改。crate strict Clippy和架构门禁通过。

## 未完成

该提交只完成协议API和纯状态机，不声称已经完成WAL导出、package编解码、本地spool、断点续传、离线generation安装、
HTTP/CLI或E2E。高可用需求继续保持Partial；下一步按ADR-0210实现受治理的Raw package codec与本地原子publisher，
再接固定WAL范围源。
