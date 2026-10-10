# ADR-0450：Python/TypeScript显式CAS激活与回滚

- 日期：2026-10-10
- 状态：按先行设计实施，专项L1/L2通过；完整产品execution_ready=false
- 实施454d0e99，组件受测44ef5f79、最终实际组合1064d647；284不同用例
  （52新/232相关）及可复现包/strict/原cross通过，见[专项验证](../RETENTION_LANGUAGE_SWITCH_VERIFICATION.md)
- 前置：ADR-0442管理传输、ADR-0448 HTTP切换、ADR-0449共同switch合同

## 范围与结构

本单元补齐Python同步/异步及TypeScript激活/回滚，不改Engine、HTTP、持久
格式、依赖或产品限额。Go/Java另一个单元；不能把此次交付当完整控制面。
Python独立retention_switch.py、TS独立retention-switch.ts负责纯命令编码；
复用原retention_write的固定endpoint、单次传输、key/timeout、响应帽及原收据
解析。共通小工具可内部导出，不暴露公共raw入口。Client仅薄接线。

Python公开冻结RetentionSwitchRequest(expected_active, limits=默认冻结
RetentionSwitchLimits)，expected_active必须显式传入；只接受准确DTO类型，
整数排除bool。TS公开readonly同名接口，expectedActive为必填bigint|string|
safe number|null，limits可省略；闭合plain/null-prototype快照拒绝未知字段、
accessor/symbol和自定义原型，nested同样处理，在第一次await前完成wire拷贝。
复用原generation转换，资源限额只接受bigint，deadline/tail为安全整数number。

## 不变合同

- 固定POST /v1/retention/generations/{非零u64}/activate|rollback，目标不入body。
- 首次activate允许显式null；rollback拒绝null；非null期望非零u64且不等于目标。
  missing不默认为null，不能自动查询并刷新CAS。
- 始终编码explicit expected_active和全部limits。默认值由共同
  sdk/contract/v1-retention-switch.json验证：deadline30000ms、candidates10000000、
  logical128GiB、device256GiB、metadata1000000、tail64。deadline1..604800000、
  resources1..u64MAX、tail1..64；服务端更小配置仍权威，客户端不放宽。
- 显式原key；同一调用只发一次。超时结果未知时保留原key/目标/CAS/limits，
  不自动生成key、不重试、不重新规划。网络timeout沿用原配置并只能缩短。
- RetentionWriteResponse.state增添active，复用闭合/精确/冻结解析，但每个操作
  仍要求自己的期望state。原Active收据在Retired或重启后重放仍为原state、
  commit和trace；不能用当前健康替代。4096B响应/2048B成功帽和较小配置不变。
- 保留ServerError原status/code/trace/details/raw；switch无build进展不伪造零。
  AbortSignal/cancel、close、redaction、request cap沿用现有传输。

## 验证与证据失效

先提交公共surface反例，旧实现应失败；L1精确新增sync/async/TS两操作及边界。
L2稳定候选执行Python lint/format/mypy/全部组件、TS lint/strict/全部组件；
共同fixture精确MAX/defaults、null/缺失/self-CAS、全limits/key/timeout零网络、
nested快照、原错误、错误receipt/duplicate/溢出/帽、取消/close/未知结果一次。
两个包双构建逐字节比较、原distribution成员门禁、离线安装和新导出smoke。

真实sync/async/Node→同一源绑定daemon：读身份及tenant管理身份拒绝；初次
activate、CAS失败同key纠正、下一代activate、旧代原Active重放、rollback、
limits漂移冲突；TERM后再重放原收据，核实审计subject/action、runtime/head和
离线verify。复用旧进程runner，新harness独立；再验原读/写直接消费者。
Rust只变测试harness时仅root受影响严格/default/原cross及静态检查；证明生产
Rust源码与实际daemon SHA不变后复用0449程序，不重复构建生产或旧Engine全库。

冻结HEAD、源码/runner/fixture/编译产物/解释器/实际程序SHA与终态；失败先
保存，只补受影响阶段。L1子集不叠加L2计数，ignored/live未执行不算通过。
既有Rust/MCP/HTTP/native算法证据不因语言helper失效；四语言切换完成后
稳定组合才触发L3。发布仍需原生双架构/物理HDD/性能/故障/安全/长稳N门禁。
保持Rust1.98.1、固定GCC与原cross、jobs2/8GiB保护、持久盘TMPDIR；不专门清盘。
