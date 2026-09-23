# ADR-0263：受管副本修复的一次调用编排

## 状态

已接受，按本文实现。

## 问题

远端 Manifest 发现、有界 Merkle 差异规划、耐久 workspace、范围执行、真实 Engine
语义验证和 journal/CURRENT 发布已经分别具备，但调用方仍需手工拼接这些状态机。生产入口若在
进程重启后重新做完整容量准入，会把已经落盘的 workspace 再计一次，可能在本来可恢复时错误地
报告空间不足；若各阶段各自重新开始完整超时，又会突破运维请求的总截止时间。

## 决策

### 1. 传输无关的完整来源 SPI

在 extent SPI 之上增加 `GenerationRepairSource`：同一来源既能在指定 deadline 内返回当前规范
Manifest，也能按请求身份打开 extent。Engine 编排只依赖该接口，不依赖 HTTP、URL 或认证实现；
HTTP 客户端实现该接口，具体认证和 TLS 策略仍留在传输模块。

### 2. 单一离线写者与确定性恢复

`Database::repair_managed_replica` 只接受 `ReadOnlyReplica` 配置，并为受管 root 取得既有设备域和
独占 generation-store 锁。它按固定顺序执行：

1. 发现并验证 source Manifest；
2. 读取仍为 CURRENT 的 basis；若二者完全相同则返回幂等 `AlreadyCurrent` 收据；
3. 在父级资源预算下完成远端差异规划；
4. 构造绑定 source 的真实 Engine 语义 profile；
5. 无副作用地重建 execution plan 和 digest；
6. 若同 digest workspace 已存在，使用其固定 bootstrap 恢复并仅预留剩余容量；否则执行完整准入并创建；
7. 从耐久前缀循环执行至全部文件完成；
8. 执行真实 Engine 语义证明并通过 journal 原子发布；
9. 返回不含凭据、可序列化的结构化收据。

store 独占锁覆盖规划、恢复、执行和发布，CURRENT 或 basis 漂移立即失败关闭。编排不删除不匹配的
旧 workspace，也不绕过其合同、ledger、coverage 或 publication journal。

### 3. 一个总截止时间

请求携带唯一绝对 deadline。每个阶段开始前都检查它，并把规划、执行及语义阶段自己的配置上限
收紧到剩余时间；不能容纳语义上限时在创建 workspace 前失败。网络请求继续使用该阶段与总期限的
较小值。中断后重试会取得新的运维请求 deadline，但已落盘 workspace 的执行合同保持不变，并仍受
合同 deadline 上限约束。

### 4. 父级资源和收据

generation integrity、规划和执行内存都是同一 `ResourceGovernor` retained-memory 根的 child pool。
配置必须证明规划 resident 上限可由规划 pool 覆盖，执行 resident 上限可由执行 pool 覆盖；实际
execution plan 仍精确准入内存、容量、设备读写、metadata 和语义资源。

发布收据报告前后 head、basis/source/planning/logical/execution/semantic/journal 摘要、是否恢复旧
workspace、调用前后耐久进度和本次循环步数/字节。幂等收据只在远端 Manifest 与 CURRENT Manifest
完整相等时签发，不能用相同 head 掩盖身份冲突。

### 5. 管理 CLI

`cognivium-replica-admin repair` 是离线同步入口。远端 origin 默认强制 HTTPS；明文只允许显式开启的
loopback 测试。Bearer 凭据只从受限的本地 regular file 读取，不提供明文 token 命令行参数，调试输出
保持脱敏。CLI 输出单行版本化 JSON 收据，错误以非零退出。

## 验证门禁

- Flat 与稀疏 Merkle 的真实 socket 一次调用均能发布，并由只读 Engine 重开；
- 同一 source 重复调用只返回幂等收据，不创建 workspace、不切换 CURRENT；
- 中断后的同 digest workspace 从耐久前缀恢复，且不重复预留已落盘容量；
- source/basis 漂移、错误 Manifest、错误 extent、资源上限和总 deadline 全部失败关闭；
- CLI 进程测试确认凭据不出现在 JSON/Debug 输出，HTTPS/loopback 和 token 文件策略失败关闭；
- 所有 Rust 文件继续保持 3000 行以内，x86-64/ARM64 静态与原生门禁保持强制。

## 非目标和后续边界

该入口解决单个直接父代的离线修复，不实现跨多个远端代的自动追赶、在线写者切换或共识。跨主机
证书签发/轮换、物理 HDD 30 对数据和双原生架构证据仍是生产启用门禁，不能由loopback E2E替代。
终态journal有界清理已由ADR-0265关闭；真实range独立进程退出矩阵由ADR-0264交付。
ADR-0268进一步把终态回执和资源封印移出本编排模块，以外层operation observer覆盖本地规划、workspace和
publication I/O，并记录本次来源extent传输；幂等路径改为共享只读认证后直接返回，不再仅为取得写者store
产生锁状态写入。完整transport wire、resolver和普通堆仍保持显式开放。
