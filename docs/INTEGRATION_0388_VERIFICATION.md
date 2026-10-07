# 周期维护、稀疏推理与 Retention 基础合同主线集成

- 日期：2026-10-07
- 状态：源码已合入并推送；持久盘完整workspace及ARM64交叉通过，production构建进行中；整链未终态
- 输入：主线 `f6e0bd7b`、分支 `fd4c8f39`
- 关联：ADR-0373、0376～0388；工具链与缓存隔离遵循 ADR-0253

## 1. 目标和边界

把已分支实现的周期图维护、代际激活修正、共享检索工作预算、有界稀疏批推理、
池化优化、阶段观测、可选文档复用、原生期限取消、Memory 类型化 SDK、
实际制品绑定及配对耗时门禁，与主线 ADR-0387 目录基础合同组成同一可测试源码。
这不是重新设计这些功能，也不是把专项通过升级为全产品认证。

保留原 60 秒构建目标、4 GiB 父预算和 8 GiB 验收容量安全线；文档复用默认关闭。
不改变索引 format 1.3、持久原子性、已提交事务语义、原生双架构硬门禁或生产 profile。
Retention 公开生命周期、provider 工厂、共享 lease、管理接口及完整历史预算仍待实现。
原正式 30 对样本的两次超时继续记为性能失败，不重写原始报告或排除慢样本。

## 2. 组合设计与风险控制

1. 合并前只读核对分支提交和实际工作树。共同祖先为
   `6c30393090fcef8b8d652e06bcfa7bb2a7958808`；三方预检未发现 Rust/SDK/脚本
   冲突，需求追踪表存在历史叙述冲突。源码无文本冲突不等于行为兼容。
2. 保留主线 Retention `read/page/statistics` 及借用备份 inventory；分支 backup-local
   的元数据身份接口必须与其真实备份/恢复测试一起验收。保留模块边界、共享工具和
   每文件 3000 行门禁，不把新功能重新塞回 engine.rs。
3. 需求追踪表以较新的主线事实为底，记录实际合并提交；区分“已合入”“专项已通过”
   “新组合待验收”。旧源码的失败/通过保持原身份；历史段落不机械改成当前成绩。
4. 用户 `.gitignore` 改动保持原样且不提交，合并前 SHA256 为
   `0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。
   其他工作树的未归属文件不读、不迁移、不清理。
5. 合并后冻结源码提交，再运行测试。使用全新、只属于主线的 CARGO_TARGET_DIR，
   不复用其他工作树输出；记录提交、dirty 清单、完整 tracked 文件摘要、编译器、
   Cargo JSON 和实际可执行产物 SHA256。文档后续变更不替代源码归属证据。

## 3. 验证顺序

各阶段顺序执行，保存独立命令、日志和退出码；工具中的 capacity_guard 在阶段运行期
监控编译根和持久测试根，低于 8 GiB 时停止所属进程组并保存证据。不得降低门槛，
不得擅自删除共享缓存；空间不足记为未完成，不改用 tmpfs 数据测试冒充持久介质结果。

1. fmt、架构/正式文档/工具链及 gate-tools；全 workspace/all-target/all-feature
   严格 Clippy 和测试；包含 Retention、真实备份、稀疏/周期维护与配对门禁回归。
2. 固定 GCC 的 ARM64 全目标/全特性交叉检查（明确不是原生 ARM64 执行）。
3. 原 production profile 的全 workspace/all-target/all-feature 构建，保留实际产物身份。
4. 五语言 SDK 合同与可复现制品、C ABI、MCP 合同；真实 production daemon 的
   SDK、daemon、MCP E2E，并覆盖既定 CRC/压缩配置及相关持久恢复门禁。
5. 真实离线模型数值/Engine、取消/复用、HTTP 和轮转测试独立记账。明确忽略的真实模型
   测试必须显式执行，不能把普通 workspace 中的 ignored 记作已通过。
6. 新配对 policy 的真实模型 pilot/正式重复性能是独立阶段；软件功能成功不能抵消其失败。
   性能采样与编译/其他负载测试不并行，样本全量保留，不为过线放宽期限或预算。

构建产物可在 tmpfs；数据库、备份、模型和报告必须在 `/dev-data` 持久卷。
本机共享 Virtual Disk 未证明是物理 HDD，逻辑资源归零不是 RSS 证明。
各阶段首次失败原样保存；修正需要先分析和设计，再补反例、实现和复测。
前置源码/构建失败时不假称下游执行；独立门禁可另起明确标识的验证链。

## 4. 完成判据与后续

只有上述实际新组合门禁均通过，才能新增完整软件基线；此前最近完整基线仍为
`75d95455`。本文不关闭原生 ARM64/双向互换、物理 HDD cold/warm/mixed、
领域质量、RSS/P99、真实设备故障、安全和 24h/7d/30d 长稳门禁。
`production-complete.execution_ready` 保持 false，完整目标不缩减为本次合并。

## 5. 执行记录

计划提交 `11673a3f` 后执行非快进合并。唯一冲突为需求追踪表，保留较新的 Retention、
正式采样性能失败和双门禁修正证据，并将当前摘要更新为已合入/组合待验收。
Rust、SDK、脚本无文本冲突；合并提交 `609f7c2d` 已推送到 origin/main。
用户 `.gitignore` 摘要复核不变，未进入提交。

### 首次隔离验收：容量中止，不是测试通过

源码 `609f7c2dd7ba5da115937563148d61b7e330c627`，证据根
`target/verification/integration-0388/combined.WjVxOi/`。
02:18:21 UTC 开始，fmt、架构/工具链、正式文档、gate-tools、全 workspace/all-target/
all-feature 严格 Clippy 均通过。随后原 dev/test 配置的完整 `cargo test --no-run` 编译
在独立 `/tmp/cognivium-main-0388.45kHFw/target` 达到容量安全线；保护器于
02:23:35 UTC 停止所属编译进程组，退出75，最低可用8,587,214,848 B。
完整测试、交叉、production、SDK/ABI/E2E 均尚未执行，不因已有编译输出视为通过。
终态后完整 tracked 文件摘要复核不变；原日志、Cargo JSON、命令和编译器记录保存。

同次主线 CI run `37561380935` 已终态：x86-64、ARM64、audit 均 steps=0，
check annotation 明确账户付款失败或 spending limit，互换作业跳过。
这是该提交的基础设施未启动证据，不是产品测试失败或双原生通过。

### 空间恢复与续验设计

原 tmpfs 构建终态后，不放宽8 GiB、不修改 dev/test 或 production profile，也不复用其他
工作树 target。只读检查确认无 Cargo/CogniviumDB 运行进程；旧主线
`target/debug/incremental` 为约198 GiB可重建编译缓存，经明确权限批准仅清理此确切目录。
不删除 deps/production 二进制、验证报告、数据库、源码或其他工作树缓存；旧失败根保留。

后续使用持久盘全新主线专属 `target/build-main-0388.zybuLj`，报告另存
`target/verification/integration-0388/persistent.R3jHYd/`，先复核清理终态和容量，再按原顺序重验。
loopback 最小准入在沙箱内遭 PermissionError，获准沙箱外实际 bind 后通过；需要 socket 的完整
软件链须显式取得同样执行权限，不能把权限拒绝伪装为代码故障或静默跳过 HTTP/进程测试。
所有后续结果仍须记录实际新源码、产物和退出码；此处只是恢复方案，不预记通过。

### 持久盘重验：workspace和交叉已通过，后续尚在途

本段在独立开发分支记录主线现场，不修改仍受哈希冻结的主线文件。受测主线为
`59457c3b`，证据位于主线工作树 `target/verification/integration-0388/persistent.R3jHYd/`。
实际会话仍运行，不能凭日志缺少新行判断终止或重启。

- 06:19:56 UTC开始；fmt/架构/正式文档/gate-tools和严格Clippy全部通过。
- 测试编译06:29:09 UTC通过；完整workspace/all-target/all-feature测试于07:14:11 UTC退出0，
  含主库509项/5忽略、soak99项/6忽略及660场进程故障矩阵13项；ignored不视为通过。
- 固定GCC ARM64交叉于07:16:03 UTC通过，同刻开始production全目标/全特性构建。
- 当前production构建未终态，SDK/ABI/MCP合同和SDK/daemon/MCP E2E尚未执行。

这不是 `ca62a535` Retention增量SPI分支的完整测试成绩。最近完整软件整链基线仍为
`75d95455`；新主线完整顺序链、显式真实模型专项和性能/双原生/物理介质门禁分别验收。
