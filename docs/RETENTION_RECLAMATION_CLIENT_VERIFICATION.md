# Rust SDK/MCP保留代际终态专项验证

- 日期：2026-10-11；设计61ee7e61，缺失反例51a5eaaf
- 实施54bb8380/08cd0a17；最终受测源码1179c2c1
- 状态：本客户端功能单元L1/L2通过；完整产品仍未验收/未发布
- [设计](adr/0464-rust-client-and-mcp-retention-reclamation.md)、[使用](RETENTION_RECLAMATION_CLIENT.md)

## 实际覆盖及去重

161不同合同通过，22新增/139相关。按crate+target+case去重；MCP在L1与
all-feature模块两次执行的同名合同仅计一次。

| 范围 | 不同通过 | 说明 |
| --- | ---: | --- |
| Rust Client | 60 | 新规划/终态12，旧typed读/管理写/switch/scrub/transport/真实loopback等48 |
| MCP | 77 | 新工具8，原模块69；默认关闭、精确schema/整数、framing/预算/取消及错误 |
| 门禁工具 | 19 | 新source-bound SDK/MCP case登记1，原18 |
| 普通产品真实进程 | 5 | 新生命周期1，旧SDK/MCP write/switch/scrub及HTTP terminal四项 |

SDK `live_service_contract`因环境未设置的soft skip不计；MCP production
process RSS/吞吐ignored1不计。root仅编译并实际执行上述五项，未将全部
818个编译清单、20个ignored process inventory或cross当实际运行。

三固定POST路径/原key精确发送、有序完整集合/CAS/grace/limits预检零网络；
typed严格成功、重复/未知字段、错误operation/set/trace/state/commit、
进展checked-add/null重放、解析前输出帽/更小client帽、原错误分类/单次
timeout及业务deadline不漂移通过。规划验证行序、policy、冻结head/
epoch/revision/after进展、生命周期与grace处置；不假装MAC认证或物理租约。

MCP验证三工具显式注册且默认关闭、closed输入/输出、destructive只用于
终态写、资源量及全部输出u64十进制字符串、opaque token、无额外能力参数、
无隐藏重试/进展、有限脱敏错误及完整结果帽。实际stdio转义重复字段被拒绝，
没有额外WAL/audit。真实SDK/MCP互用原键，fresh与null replay区别、TERM后
原commit/trace/完整集合、旧token409、审计单次与原active保持均通过。

## 保留的失败与续跑

54bb8380第一次L1因路径字面量多余.into()产生E0283；08cd0a17修正后SDK12/
MCP8/tool19及两crate all-target/all-feature strict通过。
第一次L2前7个旧Client合同通过，旧HTTP6项在沙箱bind时EPERM；获准本机
沙箱外同一08cd0a17程序精确重测6项全部通过（handle46741，编译9.12秒/
harness0.15秒）。该六项证据是工具输出记录，而非伪称独立raw文件。

c02c5be2仅将新E2E夹具health改用独立read-key，生产/两crate不变，复用
上述证据；续未执行client targets及MCP模块、root/static。首次新E2E在
TERM后并发两写的“都必须成功”断言失败，daemon保留503日志；原提交
try-lock明确允许RETENTION_WRITE_BUSY。1179c2c1只修cfg(test)和设计记录，
保留两个并发请求，严格接受原收据或明确retryable busy且至少一成功；
再显式逐项原请求/原key确认。没有删除并发或加自动重试，不改生产门槛。

最终只重编译root测试并续新失败case和原四条未执行链；源码/程序/runner
冻结至handle66711于23:24:26 UTC终态0。两crate和普通产品用git diff/
SHA证明未变而复用，不重新执行已通过的全模块。

## 证据定位、成本及程序

本地原始证据均在该worktree的`target/verification/`：

- `adr-0464-red`：handle42838终态0，两个预期101缺失反例；
- `adr-0464-l1`：handle40648，E0283终态101；
- `adr-0464-resume`：handle44976 L1终态0，73298沙箱L2终态101；
- `adr-0464-l2-final`：handle90977剩余L2终态0，38987首E2E终态101；
- `adr-0464-e2e-resume`：handle18996受影响root/static终态0，66711 E2E终态0；
  postflight.json保存161去重清单、排除项、各harness时间及工具输出观察。

实际编译与harness分记：Client新12项harness均0.00秒，MCP新7行为0.21秒；
首次strict wall120.056秒、编译报告1分59秒。剩余L2链22:59:57～23:03:30
为3分33秒，其中root编译约84秒；夹具修正后root编译39.61秒，整个受影响
root/static链1分26秒。最终五真实链23:24:08～23:24:26为18秒，新case
harness2.46秒。审批等待不当编译或测试耗时，不据此宣称全程测试占比。

最终测试Engine SHA256 `e514698f6be8f973cc8d7aebd1c42c03a05095647ebfcdc2e646391fc10a8184`。
普通daemon `cecf61782d72bc0d892a46c805f598db8dca30acbba67352accda5b8a3e232e4`，
普通MCP `cb7012956dee40811176fca1a4a920b6e1b9757a5188dab9262fe72942aef902`。
普通产品来自c02c5be2 source-bound dev构建，无fault/hdd/fuzz特性；后续只改
cfg(test)/文档，生产源码diff为空，原产品SHA复核后直接使用。旧失败Engine
及普通程序gzip、source/runner/fixture diff与哈希保留；不从旧程序冒充新测试。

Rust1.98.1、GCC14.2.0/原ARM64交叉链，jobs2/incremental0，ext4
`/dev/sdd1`持久TMPDIR及8GiB容量保护。strict/default/原cross/架构/正式文档/
格式通过。没有专门清盘、云测试或修改主worktree用户.gitignore。
交叉编译不是ARM64原生；共享Virtual Disk不是物理HDD性能证据。

## 剩余范围

Python/TypeScript/Go/Java新规划/回收/废弃helper、独立公开catch-up、原paged
慢尾根因、稳定完整20项L3/production及全部N继续开放。新增两crate接线
不代表完整生命周期、算法默认切换或全产品生产认证；execution_ready=false。
