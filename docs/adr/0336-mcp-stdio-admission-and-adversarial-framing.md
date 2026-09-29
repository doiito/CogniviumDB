# ADR 0336：MCP stdio 硬准入与对抗性 Framing 门禁

- 状态：Implemented
- 日期：2026-09-29
- 依赖：ADR-0281、ADR-0335

## 问题

MCP stdio 已限制单帧、JSON 深度/节点、结果大小和上游执行并发，但当前执行 semaphore 使用等待式
`acquire`。当客户端快速发送的请求数远大于执行并发时，每个请求都会保留已经解析的参数并排队等待 permit；因此
`max_concurrent_requests`只限制上游调用数，不能限制服务端保留的等待 future 数。单帧最大可达配置的 MiB 级上限，
有限执行并发不能据此推导有限排队内存。

现有 framing 测试只覆盖两个固定边界和少量畸形帧，也没有证明任意底层 read 分片下逐行计数保持相同语义；现有八请求
并发测试反而要求所有请求排队成功，固化了上述无界等待行为。生产门禁需要同时验证超载快速失败、取消/完成后 permit
归还、协议后续请求恢复，以及随机分片不会绕过单帧上限或改变字节流。

增强断连测试还证明官方SDK在stdio EOF后会进入最长5秒的响应排空期，但不会自动取消已派发handler的request token。
若只监听该request token，上游future会继续占用准入槽直到业务deadline；必须显式区分正常EOF半关闭与fatal终止，
分别执行有界响应排空和立即取消，不能用“进程最终退出”代替这两个生命周期合同。

## 决策

1. 新增独立 `admission` 模块，封装不可扩容的 Tokio semaphore。每个需要访问 CogniviumDB 的 tool call 和动态 health
   resource 在创建上游 future 前调用非阻塞 `try_admit`；没有 permit 时不排队、不访问上游，tool 返回结构化、可重试
   `SERVER_BUSY`，resource 返回不含内部细节的协议错误。静态 capability、tool schema和list不消耗上游槽。
2. `max_concurrent_requests`定义收紧为“当前被业务层保留的上游请求硬上限”，而不是执行上限外再隐含一个无界队列。
   permit由RAII lease持有，成功、上游错误、deadline、显式取消、编码失败和连接断开都必须释放。配置仍限制在1～1024，
   不增加第二个排队参数，避免产生看似有限但按最大帧计算仍不可接受的内存池。
3. 准入发生在allowlist检查后、迭代JSON结构验证和任何adapter调用前，使百万节点上限内的二次遍历也受并发硬限。
   协议SDK在handler前完成的JSON首次解析仍受`BoundedLineReader`单帧限制；本决策不虚构对SDK内部瞬时解析分配的
   精确计费。
4. `BoundedLineReader`增加确定性伪随机语料：跨不同limit、空行、换行密度、最大合法行、首个超限行及底层1～多字节
   read分片执行至少1,024组oracle。若所有连续非换行run均不超限，输出必须逐字节相同；否则必须返回
   `InvalidData`，不得panic。
5. stdio集成测试增加畸形JSON/UTF-8与合法请求交错、随机1～31字节写分片的恢复矩阵；只接受合法request ID的完整
   JSON-RPC响应。再增加大突发请求矩阵，全部响应只能是完整成功或`SERVER_BUSY`，上游峰值不得越过硬上限，全部完成后
   新请求必须成功，证明permit归零且连接未中毒。
6. 随机语料使用仓库内固定整数PRNG和固定seed，无新增运行时或测试依赖，失败case可由seed/case序号复现。常规门禁
   只做确定性对抗矩阵；长时间coverage-guided fuzz、真实进程RSS/stdio吞吐分布和原生ARM64仍单独保留为发布门禁。
7. 新增独立连接生命周期端口，同一个实例必须同时绑定`BoundedLineReader`与`CogniviumMcpServer`。正常EOF是请求方向
   半关闭：reader记录首次`input_closed`时刻，全部已提交调用共用从该时刻计算的默认2秒、配置上限5秒的有界drain，
   重复EOF或晚调度handler不得延长截止线；读取错误、帧超限或reader drop
   则立即广播fatal cancel。tool与动态health把“fatal或EOF drain到期”、request cancel和业务deadline置于同一
   `select`。这既允许文件/pipe批处理在写完后继续读取响应，也不会让永久阻塞上游占满SDK的5秒排空窗口。
   连接token不替代逐请求token，也不修改第三方SDK；它只补足stdio transport生命周期到业务future的传播。

## 模块边界

- `admission.rs`只管理permit生命周期，不理解MCP、HTTP或业务错误；
- `lifetime.rs`只提供幂等连接取消与可等待通知，不理解framing或业务；
- `server.rs`决定tool/resource错误映射和审计状态，不直接操作semaphore；
- `framing.rs`只实现字节级逐行上限、连接终止通知及其oracle，不解析JSON；
- `tests/stdio_protocol.rs`验证官方SDK transport、并发调度、响应完整性和恢复，不复制生产framing实现；
- 所有文件继续受单文件尽量不超过3,000行的架构门禁。

## 验收

- 独立准入单测证明精确容量、超额拒绝以及drop后复用；
- 超载tool不进入Transport，返回`SERVER_BUSY`且`retryable=true`；动态health同样不在上游排队；
- deadline、cancel、断连和正常完成后均可重新取得全部槽位；
- 正常EOF允许窗口内完成并在配置的drain deadline后取消；读取错误、帧超限和reader drop立即取消，阻塞上游均在SDK
  排空硬上限之前被drop；
- 1,024组以上字节/分片oracle以及stdio交错畸形帧矩阵无panic、无超限接受、无合法帧损坏；
- 突发压力中上游峰值不超过配置，响应数与request ID集合精确，压力结束后的探针成功；
- MCP crate全测试、strict Clippy、locked/offline production build、架构/正式文档及主E2E通过。

## 实现证据

- 独立`admission.rs`以owned RAII permit实现非阻塞硬准入；tool饱和返回`SERVER_BUSY/retryable=true`，动态health
  使用同一槽位，allowlist后且JSON二次遍历前完成准入；独立`lifetime.rs`以共享watch状态传播一次性连接终止；
- deadline与显式cancel测试使用首调用永久阻塞、drop可观测、后续立即成功的transport，证明上游future被drop且唯一
  槽位即时归还；独立半关闭测试证明正常EOF后仍能在排空窗口内收到已提交响应，慢读客户端关闭双向stdio后永久阻塞
  future在有界窗口内被drop；正常完成和2,048请求突发后的探针也证明容量归零；
- framing单元门禁执行1,024组不同limit、内容和1～31字节底层read分片oracle；stdio再交错256个畸形JSON/UTF-8与
  256个合法请求并随机拆写，合法ID全集精确返回；
- 13项library与11项stdio集成测试通过，最终实现上的stdio集合连续执行20轮、共220项全部通过。本ADR的确定性证据
  自身不替代真实进程RSS/吞吐；该项后由ADR-0337独立关闭本机曲线。长时间coverage-guided fuzz、Streamable HTTP
  和当前提交原生ARM64认证仍保持开放。
