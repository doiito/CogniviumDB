# ADR-0445：进程内前缀证明与原生 Retention 原子切换

- 日期：2026-10-10
- 状态：设计；实现与验证尚未完成
- 基线：`e965a4f4`，承接 ADR-0387、0437、0438
- 负责人：当前开发任务；不改变原始全部功能与生产认证目标

## 问题与取舍

现有 catch-up 每次从 base 重新投影全部耐久记录，并完整扫描 delta。它适合
无证明的冷恢复，但不适合激活提交锁内的最终追赶。Catalog 已有 activate /
rollback 耐久事件，却没有公开原生编排。现有提交同步在代际变化时冷打开，
不能让预先持有昂贵操作 permit 的切换再递归获取同一 permit。

先实现原生切换闭环，不提前开放 HTTP/SDK/MCP。完整生命周期批次继续包括
追赶、scrub、回收与客户端接线；本单元不等同完整生命周期或生产认证。

## 模块与合同

1. `retention_projection/catch_up/prefix.rs`：不可 Clone/Serialize 的线性证明，
   仅由成功完整 catch-up 产生。绑定 provider 的 Weak 实例身份、同一父预算、
   不可变 artifact/config 身份、base、已验证 head、authority digest 和 lineage。
   Weak 保留控制块，避免地址复用 ABA；新进程或新 provider 不能采用旧证明。
2. catch-up 共用一个投影内核。冷路径保持 base coverage、全部历史和完整 delta
   校验；证明路径先检查身份、水位、lineage、预算，再从已证明 head 接续。
   suffix 硬上限按新增提交计；工作及 I/O 使用原累计账本、同一绝对 deadline。
   证明在尝试时移出，任何错误均不能继续复用，包含部分成功后的失败。
3. `retention_runtime/candidate.rs`：隔离候选拥有完整打开结果与上述证明。它
   不伪造 Ready/Retired 为 Active，不改变旧 runtime。状态转换前后不可变身份
   的 digest 不变；生命周期、水位与切换时间不参与 immutable digest。
4. `retention_control/switch/`：共用 activate / rollback 编排、请求身份、准入、
   CAS 和原收据；DTO 在 provider-neutral control crate。字段 deny-unknown，
   generation 非零，expected-active 显式，rollback 必须有不同的旧 active。
5. 共通 Integration 提交增加私有 participant 边界，旧调用者继续原路径。
   participant 在 Storage prepare **之前**取得唯一的实际 DurableRecord；不复制
   一套 audit/outbox/提交记录构造器。完成 WAL/Storage/Catalog 后才安装候选。

## 执行序列与失败语义

短 try-commit：验证身份/限制、原幂等重放、CAS、Ready/Retired 冻结记录与 head，
获取每 DB 单昂贵操作 permit；释放提交锁后 FullArtifact 打开及完整追平。

再次短 try-commit：原 key/CAS/冻结记录复核。最后 suffix 最多 64 个提交（请求
只能收紧），超过则返回 retryable tail-limit，不在锁内全历史重扫、不忙重试。
客户端可用同 key 再准备；同一次调用不重置任何账本或期限。

构造实际切换 IntegrationRecord 后，participant 先将**该确切记录**的空业务
delta 应用到候选，推进 authority chain 和 lineage 到切换 commit。必须确认
操作类型、generation、previous、commit 与 verified-through 精确一致，不能
用另行伪造的记录或只修改 watermark。此时旧 runtime 仍不变。

WAL 前失败：销毁候选、证明、lease、permit 与临时费用，无新耐久提交。
WAL 开始后错误/异常：fence 数据库及 runtime，禁止把旧指针当成新 durable
状态。提交成功后按实际 Catalog Active 记录复核身份与 source coverage，原子
替换 runtime。旧读者自然保留旧 lease；本单元不改变回收与 backup 锁合同。
安装失败必须返回恢复所需错误，不能仅凭逻辑收据报告 runtime 可用。

原幂等重放在昂贵准入之前，返回原 commit/trace/Active 操作结果；即使当前
代际已退休也不从当前 Catalog 拼造旧收据。管理主体与全部语义限制参与摘要。

## 证明边界与治理

证明仅说明该实例已经验证的前缀，不是磁盘健康证书。完整冷恢复、显式 scrub
仍扫描声明范围；不能以旧 hash 或 Merkle root 免读当前需验证的字节。
suffix 依赖可信 SPI 的 atomic apply + lineage 合同，不再扫描无变化的全部
overlay。每批验证实际 lineage，终态对拍权威 coverage；失效即关闭证明。

证明固定字段与摘要、候选/config 重叠、scratch 均从原父预算预留；不建立
独立无治理大池。真实 device I/O 与逻辑预算均受同一作用域约束，不能将零
candidate 消耗称为零实际 I/O。禁止放宽现有产品 deadline/cap/并发。

## 验证清单与证据失效范围

影响：Engine catch-up/open/runtime/Integration 提交及新增原生控制 DTO；直接
消费者为启动恢复、业务 delta、reaper、Catalog WAL/backup 和原管理写。
SDK/HTTP 现有 wire 不变；后续接线时单独升级公共合同/E2E。

L1 先行反例：已经追平的旧 catch-up 仍消耗前缀工作；新证明同 head 无历史
访问，长前缀新增 1 条只检查 1 条。外来实例/父预算/身份、后退 head、漂移
lineage、水位、预算/期限拒绝；失败后原证明不可复用。

L1 原生切换：Ready 激活、双代回滚、业务更新、控制空 delta、原幂等重放、
摘要漂移、CAS、错误状态、共享 permit、锁忙、tail-limit 和资源释放。

L2：默认并发相关 projection/runtime/control/Catalog 与直接恢复/backup/reaper
合同；WAL 失败/异常、Storage prepare 后到期、实际重启原 key 重放。精准
用例通过后再做此批次，不在每个编辑后启动整个 workspace。

共通提交有变，原管理写与恢复相关结果需重验；未变 SDK 算法证据保留，但
不能替代新 Engine 组合。冻结源码再执行；记录实际程序 SHA、编译/用例耗时、
成功/失败/未执行。稳定生命周期批次触发 L3；30 对性能、物理 HDD、双原生
x86-64/ARM64、安全/长稳等 N 门禁仍独立开放，cross 不替代原生。
