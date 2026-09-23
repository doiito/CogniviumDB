# ADR-0269：修复来源HTTP应用层传输回执

- 状态：Implemented；本地功能、负例与真实socket E2E通过，完整wire及原生ARM64外部门禁仍开放
- 日期：2026-09-23
- 关联：ADR-0259、0261、0263、0268

## 1. 问题与边界

ADR-0268能够记录成功extent的响应header/body，但`GenerationRepairSource::current_manifest`只返回解析后的
Manifest，HTTP客户端已经核验的响应header/body在进入编排层前丢失；extent请求的规范JSON body长度也没有进入
终态回执。结果是`transport_wire_complete=false`虽然诚实，却缺少当前SPI实际能够提供的应用层分项。

当前阻塞HTTP栈不会暴露最终自动生成的Host、Content-Length、连接管理等全部请求header，也不会提供TLS record、
TCP/IP framing、重传、DNS或内核socket buffer的精确字节。因此本决策只封印经过协议代码直接构造或核验的HTTP
应用层请求body、响应header和响应body，不把这些字段命名为完整网络wire。

## 2. 通用SPI设计

在`replication-local`的repair source协议中增加版本化、可序列化的传输证据：

1. `GenerationRepairTransferLayer`区分`Logical`与`HttpApplication`，未知枚举值不能静默接受；
2. `GenerationRepairTransferReceipt`保存格式版本、layer、request body、response header和response body字节，并以
   checked验证拒绝无意义或溢出组合；
3. 新的`GenerationRepairManifestResponse`把已验证Manifest与传输证据作为一个不可分割返回值；
4. `GenerationRepairExtentResponse`携带同一传输证据，保留现有身份、长度、摘要和流式reader合同；
5. `GenerationRepairSource`的trait方法返回Manifest response；HTTP客户端现有便捷方法继续只返回Manifest，避免普通
   调用方被内部证据类型污染；
6. 本地和测试来源使用`Logical`层、零header/request body及规范body字节；HTTP来源必须使用
   `HttpApplication`，填入实际编码的extent JSON请求body、实际解析的响应header字节和Content-Length。

## 3. 非密钥配置身份

`ReplicationHttpConfig`增加稳定、domain-separated配置摘要，绑定规范origin、connect/request timeout、Manifest及
header上限和user-agent，但明确排除Bearer token。来源SPI提供可选配置摘要；同一次repair的Manifest与所有extent
必须来自同一来源对象和摘要，摘要变化或layer漂移失败关闭。

配置摘要不是凭据证明、服务器证书指纹或远端身份认证。TLS证书验证仍由HTTP栈执行，证书签发/轮换策略属于部署层。

## 4. 编排与终态回执

`ObservedRepairSource`继续使用固定大小Mutex计数器，不保存逐请求数组。它在成功返回结构化响应后验证并checked累加：

- Manifest请求数、请求body、响应header/body；
- extent请求数、请求body、响应header/body；
- 单一transfer layer和可选来源配置摘要。

终态`ManagedReplicaRepairSourceReceipt`公开上述分项。`transport_wire_complete`继续为false；新增
`http_application_complete`只有在来源声明HTTP层、一次Manifest及所有成功extent都携带有效应用层证据时才为true。
generic/local来源不能伪装成HTTP完整应用层回执。

## 5. 失败与兼容性

- Manifest和extent evidence必须在暴露Manifest/reader前验证；格式、layer、长度或配置身份错误不签发终态回执；
- 任一计数checked加法溢出失败关闭；失败或半读响应仍不产生成功终态回执；
- HTTP Manifest body必须继续逐字节等于canonical编码，extent继续在EOF核验完整长度和摘要；
- trait变更只发生在同一workspace内部crate，所有实现和调用点在同一提交原子迁移；
- 公开JSON新增字段，既有字段不改名；资源子回执自身格式版本递增。

## 6. 测试门禁

- HTTP Manifest正常路径断言非零响应header/body、零请求body、`HttpApplication`层和配置摘要；
- Flat/Merkle、恢复发布与幂等真实socket回执断言Manifest与extent应用层分项守恒；
- 本地逻辑source保持`Logical`层且不能设置HTTP complete；
- 配置摘要对所有非密钥字段敏感，对Bearer token变化不敏感，Debug/JSON不得出现token；
- 现有截断、超长、摘要错误、重复header、超时和来源漂移负例继续失败关闭；
- 全workspace测试、strict Clippy、release构建、文件小于3,000行、正式文档中立性及x86-64/ARM64原生门禁继续强制。

## 7. 仍然开放

- reqwest/HTTP栈自动生成的完整请求header、DNS、TCP/IP、TLS record与重传；
- socket buffer、普通堆/RSS、resolver和leaf-device物理I/O；
- 物理HDD 30对、长稳、断电及当前提交ARM64真机证据。

## 8. 实现与验证证据

- `GenerationRepairManifestResponse`和`GenerationRepairExtentResponse`统一携带版本化transfer receipt；逻辑来源只能
  报告body，HTTP来源记录规范extent请求JSON、实际解析的响应header及经Content-Length约束的响应body；
- HTTP配置摘要以domain separation绑定规范origin、连接/请求超时、Manifest/header上限和user-agent，Bearer token
  明确不参与摘要；单元测试逐项改变非密钥配置并验证摘要变化，同时验证凭据轮换不改变摘要且Debug不泄漏凭据；
- `ObservedRepairSource`在Manifest和每个extent前后检查配置摘要，以固定大小checked计数器拒绝layer/配置漂移、溢出、
  无配置身份的HTTP证据及不符合GET/POST合同的请求body；资源回执版本升级为2；
- 真实loopback socket测试验证Manifest零请求body、非零响应header/body、extent非零请求/响应字节、配置摘要和
  `http_application_complete=true`；中断恢复发布及`AlreadyCurrent`零extent/零写路径均通过总逻辑读取守恒；
- 截断、超长、摘要错误、重复header、超时等既有负例继续失败关闭；workspace全测试、strict Clippy、release构建、
  文件规模和正式文档门禁通过后才允许合入。完整请求header、TLS/TCP及物理网络字节仍由
  `transport_wire_complete=false`明确排除。
