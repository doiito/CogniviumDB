# ADR-0271：repair HTTP请求头资源回执

- 状态：Implemented；本地生产门禁通过
- 日期：2026-09-24
- 关联：ADR-0268、0269、0270

## 1. 问题与边界

ADR-0269已计量repair Manifest/extent的请求body、响应header和响应body，但请求header尚未进入最终资源回执。
Bearer、User-Agent、内容协商、协议版本和extent内容类型都可能影响应用构造的请求大小；只计body会低报当前HTTP
客户端明确拥有的资源。同时，`reqwest`以上的应用层无法诚实证明DNS、代理、TLS记录、HTTP/2 HPACK、TCP分段与
重传或内核socket buffer，因此本决策只封印“发送前已构造Request中的HeaderMap”，不把它命名为完整wire。

必须满足：

1. 在任何网络发送前构造完整应用请求并计算请求header上界；
2. 请求header有独立非零硬上限，超限时server不得收到请求；
3. 只保存字节计数，不保存Bearer或其他header值；
4. Manifest GET允许零request body，但必须有非零request header；extent同时要求非零request header/body；
5. logical来源的全部HTTP字段必须为零；
6. v1 transfer receipt仍可读取和验证，但新HTTP请求只签发v2；
7. 顶层按Manifest/extent分别checked累计，并继续保持`transport_wire_complete=false`。

## 2. 版本化模型

`GenerationRepairTransferReceipt`从v1升级为v2，新增`request_header_bytes`。反序列化旧v1时该字段默认零；验证规则为：

- v1只接受`request_header_bytes=0`，防止把新字段塞入旧身份；
- v2 `Logical`要求request header/body及response header全部为零；
- v2 `HttpApplication`要求request和response header均非零；
- 两个版本都由Manifest/extent响应对象继续核对非零或精确response body。

该receipt是传输SPI的类型化证据，不允许编排器依据来源类型猜测或补造字节。

## 3. 发送前准入

HTTP客户端把Manifest GET与extent POST都改为显式`RequestBuilder::build`：

1. 应用设置Authorization、协议版本、Accept、Accept-Encoding、Content-Type及body；
2. build完成后遍历实际`Request::headers()`，按与响应header相同的checked保守编码规则计数；
3. 与`maximum_repair_request_header_bytes`比较；
4. 只有通过后才调用`Client::execute`。

配置默认上限为64 KiB、最大同为64 KiB；Bearer和User-Agent已有独立长度/字符约束。新上限进入排除密钥内容的来源
配置摘要，策略变化不能在一次repair内漂移。计数规则的固定起始开销属于应用层保守envelope，不声称等于具体
HTTP版本在线路上的帧字节。

## 4. 聚合与终态

`ManagedReplicaRepairSourceReceipt`新增：

- `manifest_request_header_bytes`；
- `extent_request_header_bytes`。

每次成功响应才把该请求的header/body和响应header/body作为一个checked事务提交到来源账本；错误响应或未完成body
不能形成成功transfer receipt。资源回执版本升至4。`http_application_complete`要求：

- 来源配置摘要存在且transfer layer固定为HTTP应用层；
- 恰好一个Manifest请求且其请求/响应header均非零；
- 若extent请求数非零，其累计请求header也必须非零。

`transport_wire_complete`仍固定为false。应用层完整只表示该版本声明的四个分项已覆盖，不允许向上解释成完整网络
或主机资源证明。

## 5. 失败原子性与安全

- 请求header超限在`execute`前失败，不能依赖server拒绝；
- header计数任何加法溢出失败关闭；
- 配置摘要继续排除Bearer内容，Debug与回执不得出现密钥；
- source layer、配置摘要或计数溢出继续使最终封印失败；
- v1/v2未知版本、HTTP v2零请求header、Logical非零HTTP字段均拒绝；
- 失败调用不回滚为成功字节，也不将部分响应签发为完整receipt。

## 6. 测试与门禁

自动化必须覆盖：

1. v2构造/序列化以及缺少新字段的v1读取兼容；
2. 请求header上限为零、超过全局最大值和低于实际请求大小均在发送前拒绝；
3. 来源配置摘要绑定新上限但不绑定Bearer内容；
4. Manifest GET为非零header/零body，extent为非零header/非零body；
5. 多extent checked累计及layer/config漂移失败关闭；
6. AlreadyCurrent无extent时仍满足Manifest应用层完整性；
7. 六组loopback HTTP E2E、全workspace、strict Clippy、release、正式文档和3,000行门禁。

测试继续位于项目持久工作盘；loopback只验证协议与应用资源，不形成物理HDD或跨主机TLS性能证据。

## 7. 明确不包含

- 自动Host/代理header在特定HTTP版本的最终wire编码；
- DNS、代理发现、连接池、TLS握手/记录、HTTP/2或HTTP/3 framing/压缩；
- TCP/IP头、分段、重传、拥塞、内核socket buffer与网卡offload；
- 普通堆/RSS、物理HDD和原生ARM64执行证据。

这些边界继续由`transport_wire_complete=false`和外部门禁表达，不能由本次请求header计数替代。

## 8. 实现与验证结果

实现按本ADR拆分在transport-neutral transfer receipt、HTTP配置/Manifest/extent客户端、Engine来源账本和真实socket E2E，
没有把HTTP策略下沉到本地generation store。2026-09-24在项目持久工作盘完成：

- 全workspace、all-targets、all-features测试通过；核心库384项、replication-local 177项、新增后repair HTTP E2E 7项均无失败；
- Manifest与extent的低请求头上限都返回稳定协议错误，100 ms监听窗口内没有建立TCP连接；
- strict Clippy `-D warnings`和全workspace/all-targets/all-features production profile构建通过；
- 架构3,000行、依赖方向、安全核心、正式文档引用和Rust 1.98.1固定门禁通过；
- Bearer仅参与发送，配置摘要、Debug、终态JSON和测试输出均不保存其内容。

本结果不改变物理HDD 30对、原生ARM64、跨主机TLS及完整transport wire仍需外部认证的状态。
