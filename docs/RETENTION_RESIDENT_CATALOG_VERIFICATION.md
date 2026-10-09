# Retention常驻历史与WAL前准入验证

- 日期：2026-10-09
- 先行设计：ADR-0433 / 5dfb34f3；消费者oracle补充设计f19ebfcf
- 生产实现：469414e0；恢复反例补充39659889；消费者测试修正9b3d5ae4
- 状态：本单元L1/L2及strict/static/cross通过；未合主线，完整产品execution_ready=false

## 实际实现边界

Catalog每条历史通过StoredRecord持有不可复制父费用，覆盖配置实际capacity、
descriptor/digest/failure/artifact堆数据和保守BTree节点包络。Reclaimed历史
仍收费，最后实际owner释放才退款；不是RSS、精确allocator或全部State治理。
节点包络按固定Rust标准库B=6、非root下限5核对，size_of适配两种架构；
没有对每条记录重复支付完整目录root。原文/SHA在首L1证据根。

prepare/apply分离，准备对象绑定实例/revision/完整候选，旧+新峰值均收费。
实际Register/Ready/Fail先于Storage prepare/WAL准入，失败丢弃退款；成功移交
原owner，不再申请Catalog额度。真实replay/online verify使用原进程父池，
verify与在线目录重叠计费；共通游标保留元数据至最后owner，Index默认身份不变。

公开写生命周期、live/building/history条数/config总量策略、Ready之前恢复及
持久取消计量未完成。raw get/active/records输出复制、Index历史及其余State
仍属未关闭域；不能以本单元消除原生allocator OOM或其他域WAL后分配风险。

## 反例、失败及终态

证据根均在本分支target/verification，保存runner/命令/完整输出、Cargo JSON、
实际程序SHA及归档；运行期间冻结tracked输入与HEAD。失败不覆盖为成功：

| 候选 / 证据根 | handle及UTC终态 | 结果 |
|---|---|---|
| b5afa2ba / adr-0433.baseline.8yY9HI3m | 96962，exit101 | 三个类型限定遗漏，编译失败不是行为反例 |
| 2b01fce9 / adr-0433.baseline-types.XXIjLo3u | 9733，08:07:23 exit101 | 实际State/WAL已到2，64KiB config未保留父费，真实反例 |
| 9edca8d9 / adr-0433.admission-l1.fbctwUA6 | 92647，08:37:35 exit0 | 首15项新行为通过 |
| 39659889 / adr-0433.consumers.umT2TVLj | 79693，08:47:04 exit101 | 新恢复/verify两项及前续模块通过；回收15通过/4旧合同失败/1忽略，链停止 |
| 归档2b01fce9 / adr-0433.old-consumer-check.VZAs4Qhg | 88651，08:55:39诊断exit0 | 两个实际旧测试阶段各exit101，同4项失败；不是当前候选成功 |
| 9b3d5ae4 / adr-0433.consumer-fix.x7Zt6JQI | 29724，09:01:10 exit101 | 回收/WAL/publication/checkpoint通过，实服务因沙箱禁止bind失败 |
| 相同候选/程序 / adr-0433.host-remaining.pGyIz9bC | 88851，09:07:11 exit0 | 获准本机回环后daemon及剩余strict/static/原cross通过，不重复前续模块 |

4项旧失败来自ADR-0419启动补偿与旧oracle失配：WAL用例要求重启后原制品
存在，三种child用停止前moved集合判断重启后的原目录。旧归档同样失败，
相关测试及生产coordinator旧/新diff为空。补充设计先提交，再只修测试：
停止前精确原位置断言保留，重启后已提交1/2代必须恰好隔离，未提交必须
零移动；两namespace联合全部manifest/长度/digest与原清单完全一致，未选
第3代原位且canonical绑定可读。不是忽略缺失文件或降低断言。WAL4场、
exit/TERM/KILL各14场，7边界/两次occurrence不变。不关闭原主线1ms/Retired根因。

## 覆盖及回归调度

新增17不同测试：共通owner1、Catalog8、Engine8。restore低预算使用实际
WAL/Storage与RecoveryProof::restore的受限Catalog父池，不冒充完整Database::open
低全局预算认证；WAL后耗尽用实际原生提交边界，不是公共API黑盒。Storage/WAL
故障、拒绝零耐久副作用、同key重试、替换峰值、最后owner/游标退款、foreign/
stale prepared、父竞争及在线verify压力均实际执行。

| 相关阶段 | 成功/忽略 | 实际测试wall |
|---|---|---|
| Catalog全部 | 72 / 0 | 0.05秒 |
| Common catalog scan | 7 / 0 | 0.00秒日志精度 |
| Index Catalog | 20 / 1 | 4.50秒 |
| Engine Retention | 52 / 1 | 9.23秒 |
| Engine recovery | 13 / 0 | 28.76秒 |
| Engine governor | 22 / 0 | 2.12秒 |
| Engine全局债务 | 10 / 1 | 2.10秒 |
| Engine物理回收（修正后） | 19 / 1 | 102.80秒 |
| Engine WAL | 5 / 0 | 9.23秒 |
| Engine Storage publication | 3 / 0 | 2.68秒 |
| Engine checkpoint故障 | 2 / 0 | 28.49秒 |
| 当前daemon三Building/分页/get/health/TERM重启/旧token拒绝 | 1 / 0 | 13.46秒 |

Engine具名输出去重127，其他组件99，合计226不同用例（新17、相关209）。
先前L1及两个精确恢复项已在模块结果内，不再相加；4 ignored不计成功。
原默认并发、故障矩阵及期限不变。当前daemon通过原WAL恢复收费目录再服务
HTTP，是本单元新组合消费者，不是旧程序替代，没有重跑全部SDK。

39659889后仅设计及3个消费者测试文件变化，生产实现未变；前续模块保持
原source/program绑定，回收及未执行项在9b3d5ae4补验。不是“一条最终HEAD
全产品L3通过”。首L1编译约216秒；396四target构建34.044秒，测试修正后
root构建38.044秒、daemon31.040秒。组件strict12.037秒、root all-feature
45.043秒、default19.040秒，fmt/架构/行数/正式引用通过，原ARM64 cross
54.044秒通过。没有全workspace执行测试、production或全部SDK/ABI/MCP矩阵。

## 程序与环境身份

| 程序 | SHA-256 |
|---|---|
| 旧2b01fce9 Engine | f3388054a4257f52fbead3dcaabd1db66f7ff782130f59253db104f3b7ae1329 |
| 39659889 Engine | 32469a48c021e4ae590b18121614a043504374f2b3619fff56da4efe3de69a6a |
| 9b3d5ae4 Engine | 9688ed3e0aa4b2f75301c5a00c03a35d9109c68b590e600262e14e1d61d69085 |
| 当前daemon | 0ab225e686901b533beff28536e632bbddcd2922964c943c2cda54a7bef228a2 |
| Catalog | 527ffe78f6c67e0cf2452200e804040a4e175f1c201de2093df453c841813981 |
| Common | 88b297d3e61254143edff7a4a61ed5b9f2a4a2ef696f9464fb317bcfa27d0861 |
| Index Catalog | bf9393baf46b14ce69b4b6d2e54ece3eac625e806ebd89c3780af222b2fb3b4a |

旧失败程序在old-consumer-check归档；最新root/daemon分别在consumer-fix与
host-remaining归档，独立解压SHA与上表一致。Rust1.98.1/GCC14.2.0/原musl
builder、jobs2/incremental0、ext4 TMPDIR与8GiB保护不变，最后续验最低可用
607,690,084,352 bytes。共享Virtual Disk不是物理HDD，无云端或ARM64原生执行。
新增生产文件85/131/254行，engine.rs1490行。主线用户.gitignore SHA保持
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 未缩减的后续目标

补齐历史数量/config策略、Ready之前最终制品恢复、短gate/幂等收据，然后完整
register/build/activate/rollback/catch-up/reclaim/fail/discard/scrub贯通HTTP/
SDK/MCP及生产长稳profile。持久取消/逐代grace、公平清理计量、原间歇性根因
仍开放。稳定组合需新L3/production、历史规模/并发/RSS/P99/30对性能、fuzz/
安全、双原生互换、物理HDD/真实故障/24h-7d-30d长稳；本轮不替代任何硬门禁。
