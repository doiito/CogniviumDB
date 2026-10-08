# 绑定回收目录转换与进程故障矩阵验证

- 日期：2026-10-08
- 先行设计：ADR-0416 e799303a；默认工具补充设计36b5a78f
- 实现：9b937963；新夹具修正7fdb574a；默认工具修正9783c573
- 状态：本功能范围L1/L2及strict/cross通过；独立分支未合入，非全产品L3/N

本页是0416历史基线。后续[ADR-0417验证](RECLAMATION_RECOVERY_SESSION_VERIFICATION.md)
已实现Local双父sync恢复session和Engine历史Index接线，815c319b重新运行
全部88场通过；健康Retired组合消费者超时仍开放，不把补缺通过当完整闭环。
Retention全局债务和有界history/quarantine续跑仍待交付。

## 真实边界与覆盖

LocalArtifactStore新增独立reclamation_faults模块，可选feature转发到Root。
普通库没有该控制器字段、类型、访问器、调用或环境开关。复用testkit原有
有界控制器、子进程owner及pause marker，不复制进程管理或重置产品账户。
三个新的Root测试文件分别为共享夹具、异常矩阵和进程矩阵，均远低于3000行。

| 边界 | 验证的真实事实 |
|---|---|
| ClaimBound | 实际exclusive及完整规范Manifest绑定已经取得，WAL尚未写 |
| BeforeRename | 原metadata账户已准入，实际no-replace rename尚未执行 |
| Renamed | 实际rename成功，两侧父目录尚未同步完成 |
| BeforeGenerationsSync | 原metadata账户已准入，源父目录sync尚未执行 |
| GenerationsSynced | 源父目录真实sync成功，目标父目录尚未完成 |
| BeforeQuarantineSync | 原metadata账户已准入，目标父目录sync尚未执行 |
| QuarantineSynced | 两侧真实sync均成功，成功收据尚未返回 |

before hook在原governed metadata闭包内执行，保留permit结算、默认期限及
outer更紧deadline；after hook只在实际成功后执行。Error为软件注入，不是
物理设备EIO、ENOSPC或断电证明；正常库共通sync保持原准入与稳定错误映射。

有限场景分别为：generic Failed 7点×2项×Error/Panic=28；真实持久Index
公共API 7点×2项×Error=14；generic Failed子进程7点×2项×Exit/TERM/KILL=42；
独立source读者正常释放/Exit/TERM/KILL=4。共88场景，但跨两个真实阶段验证，
不能说同一新HEAD重新执行了全部88场或全产品。唯一ignored Root child
harness由实际父用--ignored --exact显式执行；ignored自身不计覆盖成功。

Failed使用既有真实Manifest/Catalog/WAL夹具，第三项也为Failed但未被选中，
不冒充健康Ready/Active分页运行时。公共Index是真实BM25三代build/activate，
回收2、3代并保护Active4。健康Retention Retired/Active完整组合另有实际专项。

## 按实际终态保留全部阶段

### 初始9b937963

证据adr-0416.matrix.39XSJRfC，handle22689于14:02:47 UTC终态101。
fmt及两包实际lib build通过；新矩阵1通过/5失败/1忽略。独立读者4场通过；
其余组暴露两处新增夹具错误：把原未选中Failed3写成Ready，以及Index另一
成员序号算为4而非3。子进程由此未到达fault点、真实退出101而非86，记录
保留；不把这些提前停止的组计作故障覆盖通过。尚未运行L2/strict/cross。
修改前原源码/runner/两个实际程序摘要已核对，日志保持原终态。

### 修正7fdb574a

证据adr-0416.corrected.k7MdWgOT，handle31193于14:07:10 UTC终态101。
只修正上述oracle及注释；重跑失败的5项，84场全通过，未重复先前独立读者。
这4场仍绑定9b937963，其生产输入、读者代码和实际使用的共享helper未改变；
不将两个不同程序当作单一候选执行。本阶段实际通过范围：

| 测试范围 | 通过 | 忽略 |
|---|---:|---:|
| 新错误/异常/独立writer退出矩阵（84场） | 5 | 0 |
| 原整批、Retention terminal及健康真实Retired消费者 | 20 | 0 |
| LocalArtifactStore完整lib及既有进程测试 | 107 | 4 |

实际132通过/4忽略，默认并发；不是全workspace。fmt/architecture/formal及
Root、Local all-target/all-feature strict通过。随后default all-target strict
因既有soak无feature WorkerFaultRuntime的两处unit Default构造lint失败。
ARM64 cross尚未运行，不能把该链记作终态0。原输入/runner/两个程序摘要在
后续修改前已验证，失败保持；单纯默认构造写法不重跑全部库测试。

### 补缺9783c573

36b5a78f先细化默认工具设计，再9783c573把无feature类型写为零大小空字段
struct，保持没有控制器/分支/配置改变，不屏蔽lint。除设计文档外只改一个
soak bin源文件，未改Root库、回收生产输入或上述矩阵。旧库证据继续绑定
7fdb574a，两个库测试程序在新补缺结束后摘要仍相同。

证据adr-0416.completion.VwI1Hg8K，handle23074于14:11:47 UTC终态0：
Root和Local default all-target strict通过；实际default soak bin绑定后新增
零大小/空hook测试、原business deterministic/replay、真实graph rotation/
reopen/restore两个直接消费者共3项通过/0忽略；architecture/formal及原固定
GCC14.2.0/musl的全workspace ARM64 cross通过。没有重跑先前132项、完整soak、
production、所有SDK或E2E，遵循失败先定点收敛再补缺的分层策略。

三个阶段账本SHA256：

```text
matrix.39XSJRfC      cd036cda6076d99804d1611bcebde209b14441259b12c9d4971d877f62d9627e
corrected.k7MdWgOT   0e01f64b6b9354b753cf7f8b7b390d49d72c80a281de32e239da5c8a67442882
completion.VwI1Hg8K  66ff3ce1ca4329b07518d7b57e51be016bb8ffaee37a73cfb6e2287e6c0823ea
```

## 已证明与仍开放

WAL前错误/unwind保持原head、WAL/Storage、Catalog、delivery/幂等及文件
字节；部分claim释放且同key能重试。WAL后目录故障保留真实逻辑Reclaimed
提交，仅成功收据计隔离bytes/数量，故障项只记一次pending；不即时二次
协调fresh成员。原地与隔离并集逐Manifest/payload核对，无重复或内容丢失。
Error/unwind释放原父费及I/O inflight；子进程由owned PID实际退出86或signal
15/9，恢复真实提交前缀。独立source pin允许多reader，子进程结束后幸存
reader仍阻止整批，最后释放才允许同key成功；不是Arc计数模拟。

Rust1.98.1、原GCC/musl、jobs2、8GiB容量保护、原cap/deadline/默认并发不变。
TMPDIR为持久ext4 Virtual Disk，未用云服务器；cross不替代原生ARM64、虚拟盘
不替代物理HDD。测试调度wall不是产品性能认证，不宣称固定节省百分比。

此有限矩阵不替代每种生命周期的全部组合、真实硬件断电或全局债务恢复。
已移动未同步/pending的持久账本、双父sync补偿、Retention全局协调、有界
quarantine/history遍历、Ready收养、公开Retention HTTP/SDK/MCP仍需交付。
主线ab409263的RecoveryPack 1ms准入失败、稳定主线新L3及全部生产N仍开放，
全产品execution_ready=false；隔离不是purge/free space，不收窄原始全部目标。
