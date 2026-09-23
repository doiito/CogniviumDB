# ADR-0266：修复语义验证只读入口与系统调用零写认证

- 状态：Implemented；本地自动化与远端原生x86-64认证通过，ARM64原生CI结果待取得
- 日期：2026-09-23
- 关联：ADR-0238、0242、0243、0247、0260、0265；资源封套后继ADR-0267

## 1. 问题与范围

修复发布必须写workspace、generation、CURRENT和audit，因此不能把整个repair进程描述为“零写”。真正必须
保持零写的是发布前后可重复执行的Engine语义证明：它只验证一个已冻结generation，不得创建LOCK、恢复WAL、
隔离artifact、清理quarantine或更新时间戳。现有受管副本`verify`系统调用测试没有经过
`EngineRepairSemanticVerifier`、查询oracle和repair authority证明，不能替代该门禁。

本决策交付一个生产可调用的当前代语义认证入口及其原生进程门禁。它关闭“真实repair语义验证器会不会产生
写系统调用”的缺口，不宣称整个repair操作零写，也不宣称resolver、全部普通堆和远端HTTP已经形成完整资源收据。

## 2. 模块边界

```text
engine/replication/
  repair_certification.rs  # 当前代冻结、确定性证明身份、预付费内存和语义认证编排
  repair_semantic.rs       # 既有真实Engine verifier，不感知CLI与strace

testkit/
  syscall_audit.rs         # 有界trace发现、语法分类和零写报告，共通测试工具
```

`repair_certification`只通过复制层和Engine公开能力组合证明，不复制候选验证算法。testkit不进入默认生产依赖图，
不得让测试解析器成为运行时安全边界。正式源码和文档继续执行单文件不超过3,000行的架构门禁。

## 3. 当前代语义认证合同

新增`Database::certify_managed_replica_repair_semantics`及CLI
`cognivium-replica-admin certify-repair-semantics`：

1. 只接受`ReadOnlyReplica`、已存在非符号链接root、显式非零deadline和完整repair配置；
2. 用verification reader取得共享root租约并冻结CURRENT generation，避免认证时在线切代；
3. 从generation摘要、receiver摘要和semantic profile摘要形成域隔离、长度前缀的确定性proof execution digest；
4. semantic额度先从同一operation父内存全额预留，再作为prepaid子账本交给既有
   `verify_repair_semantics`；generation完整性runtime与semantic账本同时受operation父上限约束；
5. verifier完整执行receiver、namespace、只读Engine open/verify、provider inventory、query oracle和
   authority proof；返回前释放Database、设备observer和全部子内存；
6. 退出前再次读取CURRENT名称并与冻结值比较。成功receipt绑定generation名称/摘要、profile、execution和真实
   semantic receipt；失败不降级为普通verify。

入口不接收任意candidate路径，避免运维API成为越过受管root清单的文件探测器。repair发布路径继续直接验证其
workspace candidate；两者复用同一verifier实现和profile合同。

## 4. 有界系统调用审计

共通审计器只读取调用方指定目录中严格`<prefix>.<十进制tid>`命名的普通非符号链接trace文件。文件数、单文件
字节数、总行数和单行字节数均有非零硬上限；缺文件、空trace、无文件open、截断行、非法UTF-8、未知命名、
超限或读取错误均失败关闭。报告保存trace文件数、行数和open数，不保存业务payload。

Linux原生门禁以`strace -ff -qq -yy -s 256 -e trace=all`启动正式production profile admin二进制，并拒绝：

- `open/openat/openat2/open_by_handle_at`中的任一可写、create、truncate、append、tmpfile或exclusive flag；
- 非stdout/stderr的`write/writev`，全部positioned/vector、splice/sendfile/copy范围写路径；
- `PROT_WRITE|MAP_SHARED`映射、truncate/fallocate、rename/link/unlink/mkdir/mknod、权限/owner/time/xattr变更；
- sync系列、AIO和`io_uring`入口，以及指向候选root fd的ioctl。

分类器以独立golden/负例覆盖，不能仅靠运行中恰好没有触发某个API。trace放在候选root之外；调用前后另做完整
树成员、类型、mode、长度和内容摘要对拍，双重证明候选没有变化。成功、内容损坏、缺失root lock和符号链接
root lock都必须保持零写。

## 5. 平台与执行门禁

- 本地测试先在仓库`target-test-data`持久路径执行；不得使用`/tmp`或tmpfs结果替代；
- 本机没有ptrace权限时才转到受控真机，缺少`strace`或ptrace不是跳过理由；
- CI的x86-64和ARM64 native quality job安装固定系统工具后分别运行同一认证脚本，并先核对kernel与Rust host架构；
- 系统调用名称/flag差异必须由共通分类器兼容或明确失败，不能按架构维护宽松白名单；
- 完整workspace测试、strict Clippy、production构建、架构、正式文档与工具链门禁继续阻断。

## 6. 未关闭范围

- planning、extent transfer、workspace执行和publication按设计包含写操作；ADR-0268已组合其本地I/O和extent
  逻辑传输，Manifest完整wire、socket/TLS及resolver仍另行建模；
- device resolver、普通堆/RSS、TLS/socket buffer与远端服务资源；CURRENT/Manifest/generation读取已由
  ADR-0267纳入独立只读observer，完整repair的本地终态组合由ADR-0268交付，但不冒充完整transport wire；
- 物理HDD吞吐/尾延迟、cold/warm/mixed、长稳，以及当前提交尚未取得的外部双原生运行结果；
- 任何`io_uring`、Direct I/O、额外SIMD或默认codec变更，仍须独立性能与恢复决策。

## 7. 实现与验证证据

- `engine::replication::repair_certification`、`certify-repair-semantics` CLI及确定性proof execution golden已实现；
- 有界`testkit::syscall_audit`覆盖可写open、stdio例外、positioned/vector transfer、共享可写映射、namespace、
  sync、AIO、`io_uring`、特殊trace、截断和上限负例；
- 当前代连续两次真实Engine认证返回相同generation/profile/proof/authority身份，候选目录树逐字节不变；
- 本地持久ext2/ext3工作区完成production构建，但内核拒绝`PTRACE_TRACEME`，未把该失败冒充认证；
- 远端原生x86-64、ext4、Rust 1.98.1 production矩阵通过成功、内容损坏、缺失root lock和符号链接root lock；
  测试临时源码、工具链和归档已删除；
- 同一脚本已加入x86-64/ARM64 native quality job。当前提交尚无ARM64 job结果，因此双原生门禁保持开放。
