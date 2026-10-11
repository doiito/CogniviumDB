# Retention publish-open同步归因记录

- 日期：2026-10-11；状态：观测已实施执行，原并发失败未关闭
- 设计ce3f3975：[ADR-0470](adr/0470-retention-publish-open-sync-attribution.md)
- 受测a9049f0590aa0347784c9308eca0de724a2a13d4
- 前轮实际失败：[0469记录](RETENTION_PREPARED_DEADLINE_DIAGNOSTIC.md)

后续：0474已补实例绑定原子快照及实际默认并发诊断，见
[最新证据](RETENTION_CONCURRENT_SYNC_DIAGNOSTIC.md)。本文以下为0470当轮
隔离记录；五SDK/MCP七helper已由0471～0473接齐，原失败并未关闭。

## 实现与验证范围

只扩展cfg(test)BuildDiagnostics的原八槽owned snapshot和精确测试身份，
新增独立sync_trace模块及脚本关联器。仅显式开关为1时读取SystemTime并
输出闭合JSON；原Instant elapsed/capture、deadline和账户不变。关闭时
不读取墙钟、不增加JSON输出；新增固定字段由原父预算实际计费，尺寸仍
小于4096。墙钟不可用明确None，工具拒绝，不伪造时间。root/PID只进入
私有诊断证据；不记录内容、任意环境值或凭据。

关联器复用现有严格parse_sync/bounded_text/分类，完整处理unfinished/
resumed，不复制解析状态机。要求单attempt及原完整有序唯一阶段、闭合
字段/精确数字、时钟一致和root边界，拒绝缺失、漂移、兄弟目录混入、
未知字段和并发重叠同步。未被sync覆盖的间隙不称CPU时间。工具输入64MiB
帽；它是诊断工具，不是生产延迟观测器或无扰动性能认证。

23不同合同通过（10新/13相关）：Rust diagnostics8、脚本新旧14、原精确
失败1；重复初始六个工具检查不加数。8个Rust中4新、14工具中6新，原
精确用例为相关合同。ignored benchmark1、编译871不是执行成功计数。
strict/default/原ARM64 cross/architecture/formal/fmt通过；不启动全部
Retention/HTTP/SDK/E2E/workspace/production。相对ff4a0d0e只有设计、
cfg(test)和工具变化，普通daemon/MCP及0468四E2E证据不失效。

## 精确诊断与实际同步

测试仍是原runtime持久化artifact scrub/catch-up/install/reuse合同，原
10秒及全部输入/预算/断言保持。仅执行一次实际产品诊断；没有设线程数、
添加人为负载或重新跑并发全组合。harness3.21秒成功，八个真实阶段完整。

exhausted-publish→publish-open两owned mark的wall间隔169.555699毫秒、
monotonic169.559399毫秒，边界capture1.6/8.5微秒。13次同步重叠如下：

| 实际对象 | calls | 区间重叠毫秒 | 最长整次毫秒 |
| --- | ---: | ---: | ---: |
| 八个data/tree文件 | 8 | 83.113 | 16.254 |
| MANIFEST.json | 1 | 11.033 | 11.033 |
| staging/build/generations目录 | 4 | 46.407 | 16.186 |
| 合计 | 13 | 140.553 | — |

Manifest在通用旧分类器中属于other；上表按原trace实际文件名识别，不修改
历史分类或伪称新的文件类型。剩余29.002699毫秒含其他I/O/调度/锁/CPU/
观测，不能归为单一原因。全trace197次同步累计2629.739毫秒，最大56.892
毫秒；含fixture、其他阶段与后续安装/重开，不能拿全累计冒充publish-open
或把它当成单项请求wall。同步错误0；成功路径收据和原断言实际通过。

本次I/O PSI some/full avg10从0/0至4.21/4.21、avg60从0/0至0.83/0.83；
原0469并发avg60末值37.33/36.35。本轮未重现11.823680301秒到期，无法
将旧失败归因为某个具体fsync、其他I/O或调度，也不能由不同PSI认定唯一
因果。strace有开销，ext4 Virtual Disk不是物理HDD，此处不声称性能改善。

## 终态、身份与资源

证据位于本worktree target/verification：

- adr-0470-l1：handle16349，02:28:58 UTC exit0；工具/编译/局部/检查。
- adr-0470-sync：handle47495，02:29:04 UTC exit1；沙箱ptrace拒绝，
  产品stdout为空，尚未执行测试；关联器随后明确拒绝缺失身份，不算行为失败。
- adr-0470-sync-approved：获准后handle53537，02:34:44 UTC exit0；
  只执行原精确用例和关联，不覆盖或删除首次权限失败。

Engine SHA256：7b7c90973663be253966dab2b52956cc7655e15b7cf8335550881acf56a28850。
Engine gzip与源/runner/Cargo流、原始私有trace/phase/PSI、逐项命令和终态
完整保存。postflight独立exit0核对23合同构成、8阶段/197sync、首次工具
未执行产品、原source只有测试/工具/设计差异及gzip摘要；不重跑产品。
postflight JSON SHA256：f564d62d8373e131252f3dc5a2e9b64d48ea5ce58d0a22765fde218e3a885b62。

编译43.048秒、strict12.042秒、default10.038秒、cross12.042秒；工具/
局部各约1秒（含guard），实际精确harness3.21秒/guard4.042秒，关联1.037秒。
审批等待单列，不计产品性能或据此推断总开发测试占比。HEAD/source/docs/
runner执行期间冻结，观察实际handle后续跑；不以文件或观察超时判断终止。

Rust1.98.1、原GCC14.2.0/ARM cross、jobs2/incremental0、持久ext4/8GiB
保护不变。磁盘充足，未专门清盘或上云；main用户.gitignore SHA仍
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 后续及未完成目标

现在有可复用的阶段与同步等待关联能力，但没有原并发慢尾根因证据。保留
0468、0469两条Engine失败及历史paged慢尾，不重复同候选全组合碰绿灯，
不降低期限/并发/帽/断言，也不凭本次成功删除同步或改cleanup错误分类。
后续稳定批次组合应保留精确失败的阶段关联，真实复现后再设计生产优化及
确定性反例。若生产耐久/共享账本/恢复变化，及时升级直接消费者L2。

未变生产功能可继续独立开发，不用未知慢尾推迟全部功能实现。五SDK/MCP
追平helper仍待接线；全23/全SDK/production稳定L3、原生双架构/互换/
物理HDD/真实模型/质量/30对性能/长稳/安全/fuzz等全部N仍开放。交叉检查
不是原生ARM64认证，专项成功不是全产品验收；未合主线/发布，execution_ready=false。
