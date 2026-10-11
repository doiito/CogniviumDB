# ADR-0482：Retention耐久优化稳定批次完整软件L3

- 日期：2026-10-11；状态：一次L3在workspace阶段失败，未验收
- 基线：`9f71852a`
- 范围：ADR-0475～0481及此前已接通的26项Retention控制客户端
- 性质：软件集成验收，不是默认策略切换或生产发布认证

## 目标与升级理由

ADR-0475～0481已经分别完成共通有界耐久屏障、Local workspace发布、绑定
Retention发布策略、真实配对测量、外排同步归因、计划绑定可重算run及其
正式验收。每个功能单元都已按风险完成L1/L2，最新实现还通过严格Clippy、
固定GCC ARM64交叉和静态门禁。它们现在构成一个跨`resource-governor`、
`artifact-store-api`、`storage-local`、`retention-runtime`、
`retention-paged`、Engine及控制面的稳定功能批次，达到一次L3触发点。

本单元只回答：冻结后的组合是否通过完整workspace、production、五语言SDK、
C ABI、MCP、Retention 26入口及多配置真实daemon软件链。它不重复0481的
180 actor formal，不用L3把0481被拒绝的数值候选改成通过，也不自动启用
Recomputable或Batched策略。

历史并发Retention期限失败仍是开放证据；L3若复现或出现新失败，必须保留
终态并停止后续阶段，不能靠另起同候选、延长期限、降低并发、删样本或改资源
帽获得绿色结果。一次L3通过也只能证明当前组合的软件集成，不宣称历史慢尾
根因、物理设备性能或全产品生产就绪。

## 冻结候选与证据合同

先提交本设计，再冻结一个干净HEAD；执行期间生产源码、测试、脚本、文档、
lockfile和tracked新文件集合全部不变。独立持久证据根保存：

- 完整HEAD/tree、`git status`、tracked文件摘要、runner摘要和开始/结束UTC；
- Rust/Cargo 1.98.1、`/usr/local/gcc-14.2.0` GCC、
  `/base-devp/rust-builder-linux-musl-14.2.0`交叉链、kernel/CPU/mount/设备；
- 每阶段原命令、stdout、stderr、wall、退出码及统一stage journal；
- workspace与production Cargo JSON、由严格选择器取得的实际程序路径/SHA；
- 链末HEAD/tree/工作树、产物和容量复核。

主链使用本worktree独占的`target/build-retention-0389.6njPHW`，不与其他
worktree共享构建输出；冻结的publication-fault和legacy-writer入口按既有合同
分别使用同一worktree下`target/fault-injection`与`target/legacy-writer`，不为
本轮改写成熟脚本。三者位于同一持久设备并受同一容量门禁；`TMPDIR`使用证据
根下持久ext4绝对路径，不使用`/tmp`/tmpfs。
固定`CARGO_INCREMENTAL=0`、`-j2`、`CC/CXX`到GCC 14.2.0、offline/locked，
每个重阶段由原capacity guard保持至少8 GiB可用空间。启动前确认没有本项目
其他重型I/O链；执行期间不并行运行性能或磁盘测试。

阶段runner位于被忽略的证据根，属于本次冻结输入，不修改产品仓库。每阶段
前后都核对HEAD/tree/干净状态；失败立即记录`FAILED`及真实退出码并终止，
后续阶段标记未执行。工具观察超时只轮询实际handle，不重启runner。

## 一次完整软件链

阶段顺序和验收口径冻结如下：

1. preflight：身份、工具链、持久文件系统、容量、端口前提及进程冲突检查；
2. L0：`cargo fmt --all --check`、architecture、formal-docs和gate-tools；
3. 全workspace `--all-targets --all-features`严格Clippy；
4. 全workspace `--all-targets --all-features --no-run`测试编译，Cargo JSON留证；
5. 同一候选默认并发执行完整workspace/all-target/all-feature测试；
6. 复用原`check-arm64-cross.sh`执行固定GCC 14.2.0 ARM64全workspace交叉；
7. production全workspace/all-target/all-feature构建，Cargo JSON绑定实际产物；
8. 五语言SDK、C ABI和MCP合同；C ABI保持ASan/UBSan，LSan能力按环境实记；
9. 五SDK真实daemon E2E、Retention 26项控制客户端组合；
10. 原`verify.sh`的publication故障及legacy writer兼容链；
11. normal、zstd、lz4、portable、portable-zstd、portable-lz4、filtered、
    filtered-portable八种daemon E2E；
12. MCP stdio到真实daemon E2E，随后执行最终身份/产物/容量复核。

若仓库入口在实际冻结提交上已增加必需L3步骤，以冻结`verify.sh`和
`REGRESSION_STRATEGY`的并集为准，但必须在启动前写入runner，运行中不能
增删。编译成功、0项过滤、ignored、soft skip或旧提交结果均不计实际通过；
测试总数以真实harness汇总，内部场景不重复相加。

## 失败处理与证据失效

L3失败后不修改活动证据目录或重启原链。先从原日志确认失败属于产品、测试
前提、基础设施还是runner；另起功能单元先设计修复、获得确定性反例并只跑
受影响L1/L2。生产实现、公共合同、共享预算/锁或持久语义发生变化时，本L3
候选失效，稳定后需要新的完整组合；纯终态文档只做L0且不使已完成候选失效。

本轮不合并main、不发布、不删除缓存、不专门清盘，也不在云端重复本机可完成
的软件链。只有本机确实缺少的原生架构或目标介质项目才按独立N计划使用远程
机器，且不能把云虚拟盘冒充物理HDD。

## 不关闭的N门禁

即使全部软件阶段通过，以下仍保持开放：目标物理HDD cold/warm/mixed、独占
主机、原生x86-64与ARM64及双向互产互读、规模/RSS/P99和前台干扰、设备断电、
完整最终发布故障、安全/coverage-guided fuzz、24h/7d/30d长稳，以及0481
数值候选重新取得有效硬件证据。默认保持Immediate/Durable，
`execution_ready=false`。

## 实际终态

冻结提交`98faa366`的一次runner于12:49:57 UTC启动，preflight、L0、全
workspace严格Clippy和测试编译通过；workspace实际执行于13:25:23 UTC退出
101，后续阶段未执行。失败前缀累计3,314通过/5失败/121忽略，主库为
850/5/42。一个失败是长路径设备身份测试夹具，四个是Retention进程/故障矩阵
的pause超时或`IO_OPERATION_DEADLINE`。没有重跑、放宽门槛或拼接旧成绩；
完整证据见[验证记录](../INTEGRATION_0482_VERIFICATION.md)。
