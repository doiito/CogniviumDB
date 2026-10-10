# ADR-0451：Go/Java显式CAS切换

- 日期：2026-10-10
- 状态：Implemented，专项L1/L2通过；完整产品execution_ready=false
- 前置：0443/0444单次管理传输、0448 HTTP切换、0449共同fixture、0450语言切换
- 先行设计7f397eb1，实施08bc09f8，持久化补充设计a60a194d，最终cefa4dce；
  [580不同用例、全部反例与实际进程证据](../RETENTION_GO_JAVA_SWITCH_VERIFICATION.md)

## 模块与请求

本单元完成最后两语言activate/rollback，保持Rust主实现、既有HTTP、存储格式、
依赖及产品限额不变。Go独立retention_switch.go/models/test及cmd live程序；
Java独立RetentionSwitchRequest/Limits/Codec及contract/live test，Client薄接线。
共用已有固定endpoint、原管理credential/key、预编码传输/响应帽/原收据解析。
不为新增方法替换传输或重新实现JSON/错误内核，文件仍保持3000行以内。

Go提供NewRetentionSwitchRequest(expectedActive *uint64)，显式nil只代表首次
activate；构造器复制CAS、私有explicit标记及私有CAS，getter返回独立副本。
零值/手写仅limits的request及nil request拒绝，不能偷偷默认nil CAS。
Limits为可复制值结构，DefaultRetentionSwitchLimits及构造器提供六项默认值；
调用前snapshot，uint64资源、int期限/tail。Client两操作均有key及WithOptions
版本；endpoint工厂沿用其他管理操作的非零generation验证。

### Go请求持久化补充（首轮L1后、实现前）

私有CAS不能让标准json.Marshal静默遗漏expected_active，否则应用保存的原请求
不完整。增加独立retention_switch_json.go及显式MarshalJSON/UnmarshalJSON：
编码required CAS/完整limits，零值拒绝；解码4KiB帽、复用exact JSON拒绝重复/
未知/非整数/溢出及缺CAS，closed完整六limits，非零CAS/有限预算验证，成功才
原子替换receiver。显式null与非null都可严格往返；调用仍另外检查target/
rollback限制。先执行遗漏CAS反例，再实施；不支持用反序列化绕过显式语义。

Java final不可变RetentionSwitchRequest(BigInteger expectedActive)，null参数
显式首次activate，但null request拒绝；默认immutable RetentionSwitchLimits，
withLimits与六项with方法返回新对象，资源BigInteger、期限/tail int。target
BigInteger或canonical string；各自key/RequestOptions重载，与原管理API一致。
Codec共用原generation精确验证，输出固定字段，不提供任意map/raw旁路。

## 固定合同

固定POST /v1/retention/generations/{nonzero u64}/activate|rollback；target只在
路径，body总是explicit expected_active和完整limits。CAS非null时为nonzero u64，
不能等于目标；rollback必须非null。SDK不能观察/刷新CAS或生成新key/自动重发。
共同v1-retention-switch.json为defaults与MAX原Active收据基准：deadline30000ms、
candidates10000000、logical128GiB、device256GiB、metadata1000000、tail64。
期限1..604800000、tail1..64、资源1..u64MAX，服务端更小硬配置仍权威。

复用4096B响应/2048B成功帽及更小config；transport timeout只收紧原配置。
保留原ServerError/APIError status/code/trace/raw/details，不伪造build进展。
原Active收据在目标Retired及TERM后保持原state/commit/trace。取消/close与未知
结果保持一尝试；Go继续GetBody=nil，Java原单次SPI不变。不扩大403权限。

## 验证、冻结与升级

先提交仅reflection公共surface反例，旧Go/Java应真实失败，不以编译缺类型代替。
L1新增方法/精确MAX/default wire、显式null/零值/self CAS、六limit边界、key/
options/timeout/取消零网络、原收据闭合/duplicate/溢出/Unicode/帽、原错误与
未知结果单次；Go构造/getter复制与调用wire快照、Java不可变with独立验证。
同时必须将新Java合同接入原check-client-sdk.sh，不能只手工跑新测试。

L2一次Go全组件具名leaf/vet/race及编译实际新旧Go程序；Java全严格release8
编译、原core/read/write/transport与新增合同、原TLS正负/阻塞取消消费者。
不把major52当Java8原生。复用未改传输证据须证明源码/配置/实际程序身份；
若选择重编整个Java类集，直接消费者重验，不能仅证明能链接。

实际Go→Java两代各七提交：register/build/activate、register/build/activate/
rollback；错误CAS同key纠正、旧代Retired时原Active重放、limits漂移CONFLICT；
读与tenant管理身份两操作403，状态观察使用独立read-key，不扩大manage权限。
TERM前后每操作原收据保持，真实审计subject/action、runtime/head、离线verify；
另验原管理/读/core三个直接消费者。复用原runner30秒与daemon配置，无新帽。

Rust只加测试harness时root test编译/严格/default/原cross及静态；差异及SHA证明
生产Rust未变后复用0449 daemon，不重编生产或重跑Engine全部算法矩阵。
源码/runner/程序/输入冻结，失败保留终态后只补影响范围；L1/race/subset不叠加。
保持Rust1.98.1、固定GCC/原cross、jobs2/incremental0/8GiB保护及持久盘TMPDIR。

五SDK/MCP切换完成后形成稳定生命周期组合，下一批次执行L3及必要组合合同。
独立catch-up/reclaim/scrub、历史慢尾/长稳预检、原生双架构/互换、物理HDD、
30对/模型质量/RSS/P99、故障/安全/fuzz/长稳等仍开放，不将本单元当发布认证。
