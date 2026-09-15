# ADR 0180：父池治理的查询 Wire Buffer

- 状态：Implemented，双原生与物理环境门禁待关闭
- 日期：2026-09-15
- 前置：[ADR-0059](0059-process-resource-governor-and-device-io-admission.md)、
  [ADR-0179](0179-parent-governed-engine-query-results.md)

## 问题

ADR-0179 已让 `QueryResponse` 在 Engine result tree 存活期间持有父池额度，但 `/v1/query` 仍通过通用
JSON responder 编码。编码器会分配完整连续 wire buffer；在编码阶段 result tree 与 wire bytes 同时存在，
而 buffer 没有独立 child、并发总量、稳定背压、生命周期指标或分配前准入。大响应并发时，Engine 额度
通过也不能证明 HTTP 进程内存有界。

序列化长度不能等同 allocator capacity；在写入后才补账也违反先准入原则。reservation 若在 handler
返回时释放，则网络栈仍持有 bytes，却被指标伪装成零占用。直接复用 Engine result lease 会混淆两份
同时存在的所有权，也使任一侧释放无法独立证明。

## 决策

### 独立父池子域

`ResourceGovernorConfig` 新增 `query_wire_memory_hard_bytes`，默认 256 MiB，必须为正且不超过 process
retained-memory hard limit。服务配置提供 `--query-wire-memory-bytes` 和
`COGNIVIUM_QUERY_WIRE_MEMORY_BYTES`。Database 在创建数据目录前验证，并从相同 process parent 建立
独立 child。Engine result 与 query wire 两个 child 可各自借用，但编码重叠期的总量仍由 process parent
裁决。

预算不足返回稳定、可重试的 `QUERY_WIRE_MEMORY`。该错误发生在任何 wire buffer allocation 和 JSON
写入前；已产生的 `QueryResponse` 必须立即 drop，使 Engine result lease 释放。错误 envelope 很小且有
固定字段，它不递归使用失败的 query wire child。

### 两遍编码与保守容量合同

新增 `engine/query_wire.rs`，只实现查询 wire 内存、编码器和指标，不理解路由或鉴权。编码分两遍：

1. 使用只计数字节、不保存输出的 writer 得到精确 JSON wire length，所有算术 checked；
2. 以 `2 × encoded_length + owner_policy` 作为连续 buffer allocation 的保守上界，在 child/process 父池
   一次准入；不足时不分配；
3. `try_reserve_exact` 后核对实际 capacity 不超过已准入上界，再用只能写入既有 capacity 的 writer 编码；
4. 第二遍字节数必须与首遍完全一致，随后把 reservation 缩到 `actual_capacity + owner_policy`；
5. 编码失败、capacity合同失败或 unwind 时，buffer 与 reservation 一起释放，不返回部分 body。

两倍上界是可移植的显式策略，不是对 allocator 的无限承诺。若某平台 `try_reserve_exact` 返回超过该
上界的 capacity，操作失败关闭并由原生架构门禁暴露；不得在分配后静默扩大未准入内存。长度为零仍
保留固定 owner policy，最大输入及两倍计算溢出在 allocation 前拒绝。

### Body 所有权

成功编码产生不可复制的 `QueryWireBufferOwner`，同时拥有 `Vec<u8>` 和 reservation。引用计数 body bytes
直接以该 owner 为底层存储，不复制 payload；reservation 随 body、网络发送中的 frame 或测试收集到的
最后 bytes owner 一起释放。handler 返回、response middleware 执行或 body 被消费都不能提前释放。

编码完成前 `QueryResponse` 仍持有 Engine result lease，所以父池在峰值时真实计入 result tree、wire
pre-admission 和其他并发 owner。wire owner 建立后才 drop `QueryResponse`，两域生命周期不重叠造假。
响应保持 `application/json`、HTTP状态和协议版本 header 兼容，并设置精确 `Content-Length`。

### 可观测性

Database metrics 新增 query-wire child 的 `used/peak/limit`、admissions、rejections、encoded responses、
encoded bytes、allocation failures、serialization failures 和 contract failures。计数全部低基数，不包含
tenant、查询文本、ID 或 payload。成功 response 在 body 最后 owner drop 前 `used > 0`，之后回到并发
基线；失败路径不增加 encoded success。

## 模块边界

- `resource-governor`：配置与父子池，不理解 HTTP/JSON；
- `engine/query_wire.rs`：长度计数、准入、有界编码、bytes owner 和指标；
- `engine/query/result_memory.rs`：只治理 Engine result tree，不持有 wire buffer；
- `api`：查询 handler 显式调用 query wire encoder 并构造 response；
- 其他 HTTP endpoint：仍使用现有 responder，属于后续通用 response 治理，不计入本 ADR。

## 验证门禁

1. 配置0、超过process parent在创建目录前失败，旧配置使用固定默认；CLI/env完整传递。
2. exact wire length、1-byte-short child、两倍上界溢出、allocator失败和capacity合同均在对应边界失败关闭。
3. 成功 body 字节与既有 JSON responder逐字节相同，Content-Type、Content-Length、协议header及客户端
   解码兼容。
4. wire admission拒绝返回`QUERY_WIRE_MEMORY`，Engine result与wire used均归零；额度释放后同请求重试。
5. 两个单独可成功的body并发超过child或process parent时只能一个成功；handler返回、body未消费、
   已消费bytes仍存活三个阶段均保持额度，最后owner drop后重试成功。
6. 编码错误、取消和unwind不泄漏；admission/rejection/success/failure指标精确且饱和。
7. workspace/all-targets/all-features测试、strict Clippy、production build、正式文档、3,000行架构门禁、
   HTTP E2E及原生x86-64/ARM64相同golden全部通过。
8. 持久非tmpfs目录执行至少30对managed/direct JSON编码消融，逐样本字节digest一致，记录P50/P95/P99、
   当前线程CPU、child/process峰值与drop守恒；该CPU实验不冒充HDD I/O性能。

## 非目标

- 不在本 ADR 中治理其他 HTTP endpoint、内核socket buffer、TLS库缓冲或客户端复制；
- 不改变查询语义、磁盘格式、分页或索引选择；
- 不以本实现授权 SIMD、`io_uring`、Direct I/O或压缩默认变更；
- 不把 child limit 相加当作 process parent 容量证明，也不把策略账本冒充 RSS/cgroup 认证。
