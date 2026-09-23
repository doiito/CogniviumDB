# ADR-0257：持有读租约的本地 repair extent 来源

- 状态：本地实现、定向测试及全工作区质量门禁通过；远端认证待完成
- 日期：2026-09-22
- 关联：ADR-0223、0235、0236、0237

## 1. 目标与模块边界

repair 执行器已有独立于传输的 `GenerationRepairExtentSource`，但生产代码没有
从已发布 generation 安全提供范围的来源。新增 `replication-local` 内的
`LocalGenerationRepairExtentSource`：HTTP/对象存储适配只负责鉴权、协议封装和
网络流，文件身份与租约证明留在本地来源。文件仍拆分，保持每文件低于3,000行。

本阶段交付服务端本地只读来源，不将其冒充远端 HTTP 协议或完整 repair E2E。
后续 HTTP 适配必须复用该来源，不得直接拼路径读文件。

## 2. 请求与租约

构造来源时固定受管 root、规范 generation 名、source identity、设备 governor 和
本地限额。每次 `open_extent` 先检查请求版本/摘要、绝对 deadline、响应上限和
source identity，拒绝后不得触盘。随后获取 `ReplicaRootReadLease`；该租约与
安装/回收的排他根锁冲突，并由返回的 Reader 持有直到流读取完成或丢弃。

租约内重新加载 generation Manifest，只接受配置的 generation 名与摘要、receiver
状态摘要完全相同；ordinal、路径、文件长度/摘要/Merkle 描述必须与 Manifest 的
相同成员逐字段一致。sidecar 路径仅由 ordinal 推导，不接受网络传入的路径。
文件打开需拒绝最终符号链接并核对已命名路径与 fd 的长度、inode 和时间身份；
根锁保证受管安装/回收不能并发更改目录，外部非受管写者由流末身份复核与
客户端内容摘要失败关闭。正式部署仍要求受管 root 的独占文件系统权限。

## 3. 有界流与摘要

Reader 从请求 offset 开始，最多返回精确 `bytes`；底层读和 seek 走同一
`DeviceIoGovernor`，每次读检查同一 deadline。短文件、额外数据、文件身份变化或
实际字节摘要与声明不一致必须在 EOF 检查时返回错误，不能签发成功流。
任一 deadline、设备读取或完整性错误使 Reader 永久失败并释放 fd 与租约；
调用方不能在同一响应上重试并把后续成功误认作原始内容证明。
完整成员的声明摘要来自 Manifest，最终仍按流中实际字节验证；Merkle 范围的
声明摘要须在返回响应前用固定 64 KiB buffer 顺序读取该范围并复位 fd。
这导致范围在服务端最多两次顺序读取，不能隐藏为一次 HDD 工作；后续可通过
版本化 trailer 协议或预存范围摘要消除，但必须经格式/故障与物理 HDD A/B 裁决。
不允许把整个响应预收集到内存。

## 4. 本地验收和未完成门禁

持久路径的真实受管 generation 定向测试已覆盖 Flat 整文件、Merkle 范围和
sidecar、错误 source/ordinal/路径、短预算、同长度文件篡改、准确 EOF，以及读租约
阻挡写模式打开；两个独立受管 root 的真实 repair workspace 已由本地来源驱动
完成文件耐久执行及覆盖检查。Merkle 范围的观测读取至少包含预摘要和流读取
两遍。更新后的4个定向测试，以及Rust 1.98.1的全工作区all-targets/
all-features测试、严格Clippy、格式、架构与正式文档门禁已通过。未单独证明
并发回收、跨进程锁及峰值内存，也尚未取得真实物理HDD测试。

此来源不替代 TLS、Bearer 鉴权、严格响应头/body、断网/超时与远端故障矩阵；ADR-0259/0260
已分别交付HTTP extent与真实Engine语义适配，但尚未组合成远端一体化入口，也不替代物理
HDD/双原生生产认证。
