# Retention原生追平验证

- 日期：2026-10-11；设计及旧公共surface反例e2a30aae
- 实施ca8291c9；边界测试补齐及最终受测b2dcdbb0a6bbcc0acb6a3c7316c97966e0da3a57
- 原生本单元L1/L2通过；未合主线/发布，execution_ready=false
- [设计](adr/0467-owned-native-retention-catch-up.md)、[使用指南](RETENTION_NATIVE_CATCH_UP.md)

## 实现与去重结果

339不同合同通过（30新/309相关）。L1重复不累加；root测试程序编译843项，
不等于执行全部843。28个专用ignored入口不算通过；closed HTTP进程清单
仍22，本轮明确只执行相关3条。40场WAL和66场独立进程属于两项新合同
内部场景，不能再加到339上。postflight.json保存每个实际通过身份。

| 范围 | 不同通过 |
| --- | ---: |
| 默认并发Engine Retention控制/目录/投影/runtime | 193 |
| Recovery / checkpoint recovery | 13 / 2 |
| Backup / artifact reclamation / artifact retention | 2 / 19 / 1 |
| 现有HTTP单元 | 71 |
| control-api DTO | 31 |
| 外部公共surface / 三个线性能力编译反例 | 1 / 3 |
| 当前普通daemon真实build/switch/scrub进程 | 3 |

新增23项Engine合同验证真实Ready/Retired/Active制品、实际读lease与父费用、
同DB共享昂贵permit、原生命周期/目录/WAL保持、同head零重扫/零新增I/O、
真实业务suffix与冷oracle、累计预算、目标漂移、到期、unwind、物理尾字节
损坏、非法tenant/状态/限制、锁忙、逻辑/设备帽、响应/Provider父内存耗尽和
metadata帽。后三个编译反例实际拒绝Clone/Serialize/Deserialize；请求/
响应DTO精确MAX u64、闭合unknown/duplicate/escaped duplicate、浮点/负数/
溢出及4096响应帽通过。外部surface不依赖私有夹具。

消费验证实际同一provider进入Ready激活/Retired回滚，保存的原switch请求/
key在普通API及重开后确认相同commit/trace。scope/CAS/角色/最后suffix帽
错误不新增控制提交、不安装、不留permit。Active刷新采用独立observed-prefix
证书，拒绝foreign identity/refilled ledger；只替换易失实例，不增WAL/audit/
Catalog，旧读者有效且旧实例析构移出两锁。只读允许观察但拒绝消费，fence
不能被刷新清除。采用工厂SPI与共通准入/提交，不按物理算法分支，源文件
3000行和新增模块架构门禁通过，未改持久格式或Integration事件类型。

新warm激活/回滚覆盖2角色×10真实WAL切点×Error/Panic=40场；每场验证
fence、释放、真实重开及原key恰好一次确认。新prepared路径另覆盖2角色×
(10 WAL切点+候选完成)×Exit/TERM/KILL=66场真实独立进程，核实信号/退出码、
恢复head、当前业务结果和原收据。共享原进程driver而不复制恢复oracle；
原cold路径完整66场与原WAL矩阵也实际回归。未以catch_unwind冒充进程退出。

## 真实服务与身份

本轮当前源码重建普通dev daemon/MCP，产品检查确认无fault-injection/
hdd-benchmark/fuzzing特性，不能用测试程序冒充服务。三条原HTTP实际服务链
覆盖构建/Ready、两代激活/回滚及原key/审计/TERM重放、fresh scrub/权限/
损坏/只读/零副作用/TERM。这里只运行daemon，没有宣称运行MCP或新增
HTTP catch-up接口。API和原型closed清单核验不等于完整22项组合。

- Engine测试SHA256：d5eff6846e66a73bb98f9be0504a8cc9a915eabb76735e3bf3b13f405df71d8f
- 普通daemon：372cd23ff4d76acb3f284385bc4fa9615bc661cfef0efc716486ec51915df4c5
- 普通MCP：21c64220f74ea24e826120c4e4201a5899bf35ef2555100f5109846a984268f2

Rust1.98.1、原GCC14.2.0及原ARM64 cross、jobs2/incremental0，持久ext4
TMPDIR/数据及8GiB容量保护。测试期间HEAD/源码/docs/runner冻结，输出与
source/runner/Engine/产品SHA完整保留，二进制gzip归档。未专门清盘/上云/
修改main用户.gitignore；后者SHA仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。
共享Virtual Disk/ext4不是物理HDD证据，cross不是原生ARM64证据。

## 终态、耗时与开放门禁

证据在本worktree的target/verification/，保留原始预期红与全部成功终态：

- adr-0467-red：00:35:26 UTC终态0，实际cargo101，旧类型/方法确实缺失。
- adr-0467-l1：handle15488，00:50:14 UTC终态0；DTO3/surface1/真实行为17/线性编译反例3。
- adr-0467-l1-extended：handle21432，00:52:49 UTC终态0；补齐行为21及root/control-api严格检查。
- adr-0467-l2：handle81488，00:59:54 UTC终态0；受影响默认并发组合、恢复/备份/回收/HTTP/DTO、default/原cross/static及当前普通产品重建。
- 同目录e2e.sh：获准本机回环，handle14240，01:03:57 UTC终态0；三条真实链逐项非跳过结果核验。
- 同目录postflight.py/json：去重339，30新/309相关；核实40与新旧各66场完整且无重复。

首轮surface构建76.05秒、Engine编译44.04秒；补齐测试后编译40.04秒、
行为执行3.43秒，strict16.04秒。稳定L2约387秒（含归档），Retention默认
并发harness194.76秒，recovery6.02秒/checkpoint23.41秒/物理回收39.32秒/
HTTP16.46秒；default13.04秒、原cross18.04秒、普通产品构建38.04秒。
E2E主链9秒，三个harness分别1.50/1.28/0.62秒；审批等待单列，不纳入
服务执行时间。未重复workspace/production/全SDK/全22；没有完整开发时间
账本，不能据此声称测试占比或数据库吞吐/P99改善。

本轮仅公开原生所有权闭环。HTTP跨请求有界拥有/取消、五SDK/MCP追平入口
下一单元独立设计；历史paged慢尾根因、目录性能/长稳预检、完整22组合/
production/全SDK稳定L3、双原生/互换、物理HDD、真实模型、30对性能/长稳/
安全等全部N仍开放。随后仅文档变更不重跑完整行为回归，源码差异与静态
门禁另验；不能把本单元通过等同全产品生产就绪。
