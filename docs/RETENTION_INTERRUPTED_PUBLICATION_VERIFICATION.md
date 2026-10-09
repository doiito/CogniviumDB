# Ready前中断发布的精确隔离与原源重建验证

- 日期：2026-10-09；先行设计ADR-0434 / 5bbcec3a
- 默认SPI/实际反例：d2d2e763；物理实现4a743085；测试修正244f0b56
- 原生消费者46b7dfed、SPI拒绝dde5afaa；超时oracle先设计328e438a、再修正67c7ff2d
- 状态：本单元18新增、408相关共426不同用例取得有效成功，9 ignored不计成功
- 未合主线；公开写生命周期及完整产品execution_ready=false

## 实现与安全边界

ArtifactStore追加可选exact-seed claim，默认明确unsupported，不调用key-only
quarantine。Local使用同一BoundManifest parser和原父预付包络；持有实际独占
generation/inode保护后验证完整seed、canonical Manifest和有界文件元数据，
再复用原flat inventory、no-replace rename及两个父目录sync。只读、冲突、
读者占用、预算/期限/父竞争失败均不授权移动；不读取payload来假造旧发布收据。

Runtime独立recovery模块保持原prepared/source pin/验证余额/绝对deadline。
先显式隔离并返回真实moved_bytes，随后由同prepared从原源重建、staging scrub、
最终range重开FullArtifact。后续失败不会抹去前一步实际隔离工作，也不自动Ready。
不新增sidecar、持久格式版本或存在即采用的恢复分支。隔离不是删除或释放磁盘空间。

该SPI只认证物理seed，不证明Catalog无引用。公开build仍须在单build/open permit
与短commit gate下核对Building完整身份、无artifact绑定和Ready幂等键；该公共
编排尚未实现。当前真实Engine测试为原生内部消费者，不是公开HTTP E2E，也不是
完整Ready WAL进程崩溃矩阵。不能在Ready/Active/Retired/Failed绑定仍有效时使用。

## 反例、失败与实际终态

各证据根位于分支target/verification，保留runner、源码摘要、Cargo JSON、实际
程序SHA/归档、命令、输出及阶段终态。验收期间冻结HEAD/源码/文档/runner：

| 候选 / 证据根 | handle与UTC终态 | 实际结果 |
|---|---|---|
| d2d2e763 / adr-0434.baseline.pIep3VE9 | 53610，09:21:10 exit101 | 真实八文件已发布、易失收据释放后恢复返回ARTIFACT_PUBLICATION_RECOVERY_UNSUPPORTED；不是编译或mock反例 |
| 4a743085 / adr-0434.positive.paC6410S | 9383，09:37:26 exit101 | 测试sum类型推断与FaultAction比较编译失败；保留，不记行为失败 |
| 244f0b56 / adr-0434.positive-types.EJtVYhcH | 84732，09:38:40 exit0 | 首14新增通过，1 child入口ignored |
| 46b7dfed / adr-0434.native-l1.1IBLlcAL | 69018，09:47:27 exit0 | 真实Engine消费者及EOF/跨线程scope边界新增3项通过 |
| dde5afaa / adr-0434.related-l2.1MhBdHvC | 88454，09:55:09 exit101 | Local172通过/1旧超时计量oracle失败/7忽略；停止后续阶段 |
| 67c7ff2d / adr-0434.consumer-completion.UAT5xuL2 | 23793，10:02:29 exit0 | 原失败精确通过，剩余相关L2、strict/static/原cross通过 |

原Local失败的完整快照只有Maintenance timed_out_total从0增至1，其他字段
逐字一致。ADR-0427的未入队过期计量已生效，旧测试仍要求整个快照不变。本轮
未改governor/quarantine/namespace；先提交328e438a设计，再只将期望快照该
计数checked+1，保留原一秒期限、错误码、全字段比较、零隔离和锁/父费释放。
未找到可绑定的0427之后、0434之前Local测试程序，不宣称旧程序已经复现。

## 有效覆盖与去重

新增18：Local12、Paged4、原生Engine1、SPI default1。Error/panic各7边界，
实际exit/SIGTERM/SIGKILL各7边界，共35个物理故障场景；程序实际停止/信号
和pause握手均核对。原/隔离联合Manifest及逐文件长度/摘要不变，未选第2代
原位可读，进程终止后内核锁可再次获取。完整seed的11个字段逐项冲突拒绝。

Paged证明八文件原源重建、原验证账户扣费、正常insert-only冲突、不支持无回退、
候选/I/O/父竞争与原验证期限耗尽拒绝。Engine使用数据库原retained父池及真实
Storage/WAL：head1固定源→head2 Building→最终发布但丢失易失收据→普通业务
推进head3→精确隔离→同head1原源重建→head4 Ready。Manifest保持一致，证明
不换用当前head；checkpoint重启/backup恢复均保留真实绑定，重新FullArtifact
打开及catch-up到head4，费用最后owner释放归零。

| 范围 | 有效通过 / 忽略 | 实际测试wall |
|---|---|---|
| Local全模块，原172与修正后的原失败1 | 173 / 7 | 原完整287.02秒；精确补验1.24秒 |
| Paged factory build/open/binding | 24 / 0 | 39.62秒 |
| Retention Runtime | 12 / 0 | 0.00秒日志精度 |
| Index API | 47 / 0 | 0.00秒日志精度 |
| Engine Retention Runtime | 15 / 1 | 11.77秒 |
| Engine Retention Catalog | 21 / 0 | 10.29秒 |
| Engine实际物理回收 | 19 / 1 | 51.87秒 |
| Engine recovery | 13 / 0 | 7.84秒 |
| Engine backup直接消费者 | 2 / 0 | 0.07秒 |

合计426不同用例（18新增、408相关），L1已包含在L2覆盖中，不重复相加。
Local源码修正只涉及一个旧测试oracle及ADR说明；172项原通过绑定dde5afaa，
精确补验绑定67c7ff2d。未变化的Engine/Paged/Runtime/API使用原dde5afaa Cargo
JSON程序，并在续验前后复核SHA及源码差异；不是最终HEAD的一条完整全产品链。

回归调度：反例1；L1成功14+3；L2原全Local一次失败后，仅原失败和未执行范围。
不重跑2048目录门禁，不重跑全部SDK/production/workspace/E2E。首生产L1编译
5.036秒；原生五target编译134.059秒；API测试补充后的组合编译58.047秒；最后
只构建变化Local测试10.056秒。组件strict5.037秒、root all-feature18.038秒、
default12.038秒，原ARM64 cross25.041秒；格式/架构/3000行/正式引用门禁通过。
完整产品L3及N未执行，原失败不被这些模块结果覆盖。

## 程序与环境

| 实际程序 | SHA-256 |
|---|---|
| 反例Paged | 5ade950db20e62a409122468a01060ecdc9723e8d2b4c261817335b5f5bdc207 |
| L2 Local（dde5afaa） | 486f7bfb853492aa92c0a7aa63e81c418a0bc85da37ad1deaac1c1dced3ee62d |
| 精确修正Local | 5732d4dbd9dc64810ceaf4587480f9600072cd07c860aa4a2842bbc67e228bc5 |
| Engine | b6e021369ae9bbf810fa9f0e773126bff76b37476c16ef4d7e319521262f30d1 |
| Paged | 2e4f269c662136e14e174ef1e71aec290330b235716162a4b80e2d042906d25c |
| Runtime | 26f3f3a4b164d4833cd6bd526838e3ac9c406945183c056342bbb6034bb39ecd |
| Index API | 98c7baea8b47f78ea41f8ad3b4c03b2deb531ef26ddfef9cc77b3389bf86e84b |

Rust1.98.1/48a229cea、GCC14.2.0及原musl builder、jobs2/incremental0、
持久ext4 TMPDIR和8GiB容量保护不变；末轮最低可用596,479,541,248 bytes。
共享Virtual Disk不代表物理HDD，交叉编译不代表原生ARM64执行，无云端测试。
恢复生产模块38行，shared parser187行，claim151行，engine.rs保持1490行。
主线用户.gitignore SHA仍为0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 下一依赖与未关闭门禁

补历史数量/config策略及公开register/build的短gate、非排队permit、原幂等收据，
再完成activation/rollback/catch-up/fail/discard/reclaim/scrub与SDK/MCP贯通。
完整Ready提交前后进程矩阵、持久取消/grace计量、公平清理、原主线间歇根因、
稳定组合L3/production、30对/RSS/P99/fuzz/安全、双原生互换、物理HDD/真实
ENOSPC/断电及24h-7d-30d长稳仍开放，不把本单元当作全产品生产完成。
