# ADR 0292：索引制品私有 staging 与进程退出恢复

- 状态：Implemented；软件故障矩阵已通过，物理断电认证仍开放
- 日期：2026-09-25
- 关联：ADR-0060、0063、0093、0099、0107、0143、0282、0291

## 问题

索引制品发布对普通错误和 Rust unwind 使用目录 owner 清理，但历史实现把随机 `.tmp-*` 直接放在
`generations/` 下，写进程被强制结束时不会运行析构，下一次打开也没有可证明归属的恢复协议。这样不会把
不完整目录作为正式 generation 打开，却会永久占用目录项和磁盘，并使 ADR-0291 声明的进程退出恢复缺少
真实证据。仅在 learned-sparse 测试中模拟返回错误不能覆盖这个缺口。

## 决策

1. artifact root 增加与 `generations/`、`quarantine/` 同设备的 `staging/`。所有 buffered、streaming、
   External 和通用 workspace 发布均在 `staging/build-<UUIDv7>/` 内完成；正式 generation 目录不再承载
   私有临时名称。
2. writable open 在返回 Store 前协调 `staging/`。先完整枚举并验证所有候选，再开始删除：名称必须是规范
   UUIDv7，根必须是真实目录，成员只能是有界数量的直接普通文件，不允许符号链接、子目录或特殊文件，
   总字节必须在 Store generation 上界与 Manifest envelope 内。任一未知或不安全成员导致零删除失败关闭。
3. 已证明归属的候选逐个递归删除，最后同步 `staging/`。删除中进程再次退出只留下同一规范候选，下一次
   打开重复验证和清理即可；清理不读取、猜测或修改任何正式 generation。
4. 为兼容旧布局，`staging/`中不存在严格空目录版本标记时执行一次 legacy `.tmp-<UUIDv7>` 协调；全量
   验证后删除并同步`generations/`，再创建并同步标记。空目录不进入文件制品/备份清单；标记存在后不再为
   每次打开扫描可能很大的generation目录。
5. 发布顺序固定为：final 文件与 Manifest 各自同步、同步候选目录、Linux `renameat2(NOREPLACE)` 安装、
   同步 `generations/`、同步 `staging/`。目标已存在绝不覆盖。rename 后任一持久化失败都把不确定目标移入
   quarantine，并同步相关目录后返回失败。
6. 普通错误和 unwind 仍由 owner 删除候选并尽力同步 staging；进程退出依赖启动协调。容量 reservation、
   内存 owner 和 I/O governor 合同不因恢复路径放宽。read-only open 只验证可选 staging 根类型，不执行删除。

本协议依赖数据库/嵌入方已有的单 writer 根锁；它不把 artifact 子系统升级为跨进程事务协调器。多个只读
打开仍可与不可变 generation 共存，备份只导出 Manifest 绑定的正式 generation，不包含 staging。

## 模块边界

- `index-artifact-local/staging.rs`：名称、两遍 inventory、legacy 一次迁移、候选 owner 和安装协议；
- `external_workspace.rs`、`stream_publish.rs` 与 buffered publisher：只负责各自字节/格式生产，复用同一 owner；
- `index-sparse-paged/tests/external_failure_matrix.rs`：装饰真实 builder/source/workspace，不向生产配置增加故障开关；
- Store 单元/子进程测试：验证命名空间恢复和正式 publication 边界。

所有生产文件保持低于 3,000 行。恢复逻辑只使用 safe Rust；平台相关 no-replace 调用封装在 I/O 模块，并在
不支持该原子语义的平台失败关闭，不能退化为可覆盖 rename。

## 验收

- spill、merge、scratch reopen/retire、四个 final、readback 与 source 的代表性 Error/panic/独立进程退出
  均不产生可见新 generation；旧 generation 的 Manifest、查询结果和摘要不变；
- 子进程退出后同一根重开会清空已证明 staging，容量/内存 owner 为零，随后健康发布成功；
- publication 的候选同步、no-replace rename、两个父目录同步均有故障边界，结果只能是旧正式集合或完整新
  generation，绝不覆盖同 key generation；
- 未知名称、非 UUIDv7、符号链接、子目录、特殊文件、过多成员和超限字节在任何删除前失败；
- legacy 清理可重做，迁移标记损坏失败关闭；read-only open 零写；
- 全 workspace 测试、strict Clippy、production build、架构/正式文档门禁通过。进程故障矩阵是持久命名空间
  正确性证据，不替代物理 HDD 断电、cold/warm 性能或 x86-64/ARM64 原生互换认证。

## 实现状态（2026-09-25）

`index-artifact-local::staging`已成为 buffered、streaming、External 与通用 workspace 的唯一私有候选协议；
安装使用 no-replace rename，writable reopen执行两遍协调并一次迁移旧私有命名空间。`index-testkit`提供不进入
生产配置的 source/workspace/byte-source 装饰器，支持按调用序号注入 Error、panic、独立进程退出、短写、
短读和内容损坏。

Store层已经逐项覆盖scratch写/开/删、final文件同步、候选目录同步、rename、generation父目录同步和staging
父目录同步的8阶段Error/panic/进程退出。真实learned-sparse多run/multi-pass构建另覆盖20个Error、8个panic和
16个独立进程退出case；每个失败都证明旧代查询摘要不变、失败代不可见或仅以完整代可见、私有staging可
协调、容量归零且健康重试成功。详细命令与边界见[索引制品暂存恢复验证记录](../INDEX_ARTIFACT_STAGING_RECOVERY_VERIFICATION.md)。
