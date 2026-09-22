# ADR-0258：repair extent 批次读会话与元数据摊销

- 状态：本机定向、全工作区质量门禁及生产构建通过；物理HDD/双原生认证待完成
- 日期：2026-09-22
- 关联：ADR-0235、0236、0257

## 1. 问题与决策

现有本地来源的每次 `open_extent` 都新开验证读租约、遍历受管 root 布局和
generation 名录、读取同一个 Manifest。Merkle 稀疏差异会产生多个小范围，
逐范围重复元数据寻道不适合 HDD。新增显式 `LocalGenerationRepairExtentSession`：
由来源对象的 `begin_session(deadline)` 一次获取共享 root 租约、验证 root 布局
并加载指定 generation 的 Manifest，随后以同一 `GenerationRepairExtentSource` SPI
提供多个 extent。原来源对象继续支持逐请求接口，内部建立短会话；调用方可
选择批次接口，不改变已公开的请求/响应格式。

## 2. 安全与生命期

来源对象固定 source identity、generation 名、root、governor和限额。
`begin_session` 在取得租约前、布局验证后和 Manifest 读取后检查批次 deadline，
在读租约内校验 generation/receiver 摘要，创建不可变共享状态。单次请求的
deadline 与批次 deadline 取更早者；已到期会话不得开启新范围。
每次请求仍在任何文件读取前检查请求规范、source identity、ordinal、路径和
完整文件身份，并按 ADR-0257 打开冻结 fd、限定范围、检查 deadline、流末
复核内容。会话状态由返回的 Reader 持有；即使调用方先丢弃会话，最后一个
Reader 完成内容/身份校验或被丢弃前也不能安装或回收该 root。Reader 到达
准确 EOF 后立即关闭 fd 并释放其独立租约引用，即使调用方保留该 Reader 对象
也不拖延写者或文件空间回收；若会话本身仍存在，其租约仍然有效。不会全局
缓存 Manifest，也不会在服务对象空闲时长期占有锁。调用方必须为有限 repair
批次设置明确的总 deadline，
并及时丢弃 Reader；会话长时间空闲可能延迟安装，必须由上层调度约束。

## 3. 性能与验收

一个会话的 root 布局枚举及 Manifest 读取仅执行一次；成员 fd 打开、范围
预摘要及实际字节传输仍逐请求计费。对于同一批多个 extent，持久路径上的观测
元数据操作数应少于逐请求打开；响应字节和内容证明必须完全一致。测试覆盖
会话期间及会话已丢弃但 Reader 尚未完成时的写者拒绝、Reader 完成后即使
对象仍存活写者也可进入、错误 identity 失败关闭，以及两个受管 root 的
repair workspace 使用批次会话完成文件执行与覆盖证明。全工作区/Clippy/
架构/文档门禁必须通过。

本决策不宣称消除 Merkle 范围的两遍数据读取；该协议优化仍需独立的物理 HDD
A/B 和故障验证，也不替代远端 HTTP repair 来源。

## 4. 本机观测

在持久工作区下，同一 Flat extent 请求三次的受观测元数据操作数由逐请求的
63 降至批次会话的 35（约减少 44%）；这是逻辑governor操作收据，不是物理
HDD syscall或延迟结论。五个定向测试覆盖内容一致、错误身份/过期会话、
Reader 完成即放锁、Manifest/布局摊销和跨root workspace文件执行。
最终源码在Rust 1.98.1下通过全工作区all-targets/all-features测试、严格Clippy、
fmt、架构与正式文档门禁，以及release全工作区全目标全特性构建。未完成的
物理HDD与原生ARM64门禁不得由这些本机结果替代。
