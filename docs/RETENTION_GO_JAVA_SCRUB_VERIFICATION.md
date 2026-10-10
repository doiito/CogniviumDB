# Go与Java显式代际scrub验证

- 日期2026-10-10；本单元L1/L2通过，不是全产品生产认证
- 先行设计6ac30d90，[ADR-0458](adr/0458-retention-scrub-go-java.md)
- 旧接口正例2fb9f5a2；最终实现与受测8e1efa36
- feat/retention-runtime-spi；未合主线/未发布，execution_ready=false

## 实现与影响

Go新增ScrubRetentionGeneration及WithOptions，nil请求有限默认，非nil零值
拒绝；全部限额标量快照，12个响应u64保留uint64。请求JSON只接受完整
closed持久化shape，拒绝未知/原始及转义重复/越界，失败不修改receiver。
Java提供BigInteger/String × generation-only/request/request+options六入口；
null请求有限默认，DTO不可变、12个u64保持BigInteger，Java8源ABI保留。

固定POST /v1/retention/generations/{generation}/scrub，无query/key/approval，
每次一尝试fresh检查，不缓存证明或自动重试。原传输/错误/版本/媒体/取消/
网络timeout不变；原4096B传输与错误帽、2048B成功帽及较小client cap有效。
完整十五字段严格核实目标/生命周期/scope/full、artifact非零、device写零及
请求四资源预算，不增加未经证明的计数关系。仅检查不可变base，不证明当前
overlay/全库健康，不写WAL/audit、安装/修复/回收/清fence；超时不证明后台停止。

Go独立inspection limits与scrub codec/models/JSON；switch通过标量转换复用
原五限额校验。Java SwitchLimits组合InspectionLimits，保留所有builder/getter/
tail/CAS/key合同；资源编码抽为RetentionLimitsCodec，原2048B精确syntax路径
抽为RetentionProofCodec供write/progress/scrub复用，没有新parser或依赖。
Client/Endpoint只薄编排。Engine.rs仍1505行、Java Client494行，3000行门禁通过。
没有Engine/HTTP/WAL/格式/底层算法/产品限额/默认并发变更；未变Rust/MCP/
Python/TS及原生证据按差异复用，本轮不重复全workspace或全SDK。

常规进程门禁closed inventory17→18，新增Go/Java scrub绑定同一普通daemon及
实际编译Go/Java程序；已有负例继续拒绝遗漏/额外/重复/0项/ignored/错程序。
两个SDK入口明确沿原GCC14.2.0配置Go CGO，不再依赖只读默认ccache目录。

## 终态与失败保留

证据均在工作树target/verification，保留源码/runner/工具/实际程序SHA、完整
Cargo流、命令/输出/分阶段wall、Rust gzip及Go/Java归档。验收期间源码冻结。

| 目录 / 候选 | 实际终态 |
|---|---|
| adr-0458.baseline.usDMt1Hs / 2fb9f5a2 | Java strict编译成功、surface因缺六入口失败；Go首轮构建因默认ccache只读失败，不能称行为反例 |
| 同baseline/go-resume.sh / 同2fb9f5a2 | handle56611，14:12:40 UTC；固定原GCC后Go surface实际因缺ScrubRetentionGeneration失败；脚本按预期反例exit0，Go本身exit1 |
| adr-0458.l0.LYJ469Rm / 工作补丁 | handle66213，Go一项持久化夹具失败，Java129通过；纯空白不是有效JSON，在标准库调用自定义decoder前即被拒绝。改为有效超大对象后只复核原失败，exit0；没有修改产品适配夹具 |
| adr-0458.l1.V2MWiWH5 / 8e1efa36 | handle14149，14:26:34 UTC exit0；Go8/Java129/工具17及format/shell通过 |
| adr-0458.l2.QqzpAqP5 / 同8e1efa36 | handle49753，14:27:34 UTC exit1；原Go httptest本地listen遭沙箱EPERM，尚未进入其HTTP行为；输出保留 |
| adr-0458.l2-native.4icJ2yhO / 同8e1efa36 | 获准本机运行，handle8745，14:35:48 UTC exit0；Go/Java/strict/五进程/default/原cross/static全通过 |
| 同l2-native/postflight.py | handle29863 exit0；只核对既有实际结果/源码/程序/归档与去重统计，不重跑产品；summary.json确认735不同合同 |

初轮构建/沙箱/夹具失败不覆盖、不挑绿，没有放宽产品deadline、cap、并发或
门禁样本。无云测试、无专门清盘；主工作树用户.gitignore仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 去重覆盖与实际集成

735不同合同通过，139新增/596相关。L1子集、race重跑、各phase内部调用及
Go23个父test不重复累加；Go未配置TestLiveServiceContract跳过1项不计。
Java原core单体程序确实执行成功，但没有独立case输出，不杜撰assertion数量。

| 范围 | 不同通过 | 新增 |
|---|---:|---:|
| Go全部SDK叶合同 | 184 | 8 |
| Java命名合同525与原TLS四合同 | 529 | 129 |
| closed门禁工具 | 17 | 1 |
| 实际普通daemon进程 | 5 | 1 |

L1覆盖默认/full-u64/全部六Java入口、fresh与Go调用前快照/Java不可变，非法
target/limits/options/ctx/key/approval零交换，Go持久化closed/atomic，报告所有
12数值类型/缺失/未知/重复/越u64/目标/状态/scope/full/写入/四预算拒绝，
2048/4096/较小cap、原403/409/500/503错误及timeout/cancel/transport一尝试。
Go vet/race、Java --release8 -Xlint:all -Werror和全部class major52通过；
class版本不代替原生Java8运行认证。原可信TLS/错hostname/不可信/阻塞写取消
合同实际通过；原错误raw/details显式保留，安全字符串不暴露任意message。

新真实链在持久物理夹具上执行before/damaged/restored/after四phase：权限与
租户403、metadata预算503及两次fresh；schedule.data真实尾字节损坏后health
不变，但Go/Java核验均500；还原后完整十五字段证明相等；TERM重启后再检查
仍相等，audit与head不变且离线verify通过。各phase启动新外部SDK进程，
不声称同连接跨TERM存活；同一client每次真实交换由unit验证。原read/write/
switch/core四条直接消费链实际通过，确认资源/解析共通抽取不破坏既有合同。
inventory18核验通过，本L2按影响执行5，另外13本轮未执行；完整18待稳定L3。

新/原四链guard wall为2.036/1.035/16.036/3.035/1.035秒，合23.177秒；Go
test/vet/race为1.036/1.036/5.038秒，Java编译2.037秒、TLS5.036秒；root
strict13.040秒，Engine编译48.042秒，普通服务缓存构建1.034秒。阶段包含容量
guard，不是纯请求latency；编译、归档及审批等待分开，不作为性能优化或SLA。

## 程序与环境

程序来自8e1efa36成功Cargo流，原件gzip/SDK归档逐成员SHA复核：

```text
Engine 9db8608dcd10e5f232f398a748d68b13b55eed895d45d37eb26ec24a1a305d11
daemon c8ffd1831e4e6b9b95f3ab2d55534a124a5513d6d631bd5d858f16a5a0a8bf4c
MCP    ded0176aad533c97d2b00b892279e6e8dbfc5a4c0626fefccce48e2c637fac18
```

Engine dev/all-features harness；普通daemon/MCP dev/default、opt0/assertions/
overflow实际核验，不启用fault/hdd/fuzz。Rust1.98.1/原GCC14.2.0、jobs2/
incremental0、8GiB容量保护、持久ext4 TMPDIR；ARM64仍原musl交叉链，不冒充
原生ARM64；Virtual Disk不冒充物理HDD性能。root strict/default/cross/架构/
正式文档/产品特性门禁通过。

原两个paged期限组合失败及历史慢尾仍未关闭；公开独立catch-up/reclaim、
完整production/L3/18项、双原生/互换、真实模型/质量/30对/RSS/P99/物理HDD/
安全/fuzz/24h7d30d长稳仍开放。五SDK/MCP scrub专项接线齐全不等于全产品
完成，保持execution_ready=false，不合主线或发布。
