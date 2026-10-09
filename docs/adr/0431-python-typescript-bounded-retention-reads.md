# ADR-0431：Python/TypeScript有界Retention读取与精确整数

状态：本读取单元已实现并专项验收；证据见[SDK验证](../RETENTION_LANGUAGE_SDK_VERIFICATION.md)。
承接ADR-0429/0430，不扩大为Retention写入或完整生产认证完成。

## 范围、计划与模块

为Python Client/AsyncClient及TypeScript Client实现generations/generation/health三个
只读接口，复用现有认证、HTTP错误、超时、取消与传输SPI。先提交此设计，再实现，
按L1→L2验证。现有20项核心端点合同保持不变，扩展合同独立登记实际消费者。

- Python retention_models.py：冻结请求、元数据、健康与分页结果；u64使用int。
- Python retention.py：严格请求/响应及令牌验证，固定端点工厂；Client只薄委托。
- 共通Python精确JSON工具：字节/深度/节点限制、重复键拒绝、整数类型保真。
- TypeScript retention-models.ts/retention.ts：只读类型、固定端点与严格逻辑检查。
  所有u64使用bigint；examined及预算使用经过界限检查的number。
- TypeScript exact-json.ts：无运行时依赖的有界解析/编码工具。直接从UTF-8字节
  解析整数词法到bigint，保留整数与字符串的区别，不先经过JSON.parse/Number。
  字符串词法复用标准JSON字符串解码，拒绝重复键、非整数数字、过深/过多节点。
- 共通core增加可选成功JSON解码器和端点响应上限；默认核心端点行为不变。
  TypeScript ApiResponse增加默认JsonValue的泛型，旧消费者不需修改。

## 公共接口与易用性

Python导出RetentionGenerationsRequest/RetentionReadRequest与冻结结果DTO，提供
retention_generations(request=None, timeout=...), retention_generation(generation,
request=None, timeout=...)、retention_health(request=None, timeout=...)同步/异步方法。
TypeScript提供同名camelCase方法、预算请求与CallOptions；generation接受bigint，
亦接受安全整数number或规范十进制string，超过安全整数的number拒绝。
返回page.continuation为紧凑JSON字符串或None/null，下一页原样传回request。
不认证MAC、不隐藏重试、不自动收集全部记录；服务409原样作为不可重试ServerError。
服务deadline_ms与客户端网络超时独立，不扩大配置的超时。

## 硬边界及不变量

- list默认limit64/examined256/bytes32768/deadline1000；范围保持1..256、1..4096、
  2048..131072、1..30000。get/health响应上限2048；generation为非零u64。
- token输入UTF-8长度1..512先于JSON解析；原始query最多4096字节；固定GET且无body，
  不接受幂等/审批参数。枚举固定，不把任意路径/未知请求字段变为公开API。
- 传输收到min(config,operation)的字节预算；自定义Transport亦在协议/JSON解码前
  二次检查。默认端点也执行配置预算检查，不能依赖自定义Transport自行守约。
- JSON深度最多16、节点最多16384，顶层/DTO字段集合闭合；bool不充当int，
  非有限数、浮点/指数、负数、超u64、重复键、未知/缺失字段fail-closed。
- token版本1、epoch16字节/auth32字节、非零after及state与请求一致；成功响应
  token revision等于页revision，after严格前进且不小于末行；续页epoch/revision一致。
- 行数≤limit、examined≤budget且≥行数；generation非零且严格递增，符合state。
  允许无匹配行但examined>0且cursor前进的过滤页，不误判为完成。
- GET返回ID必须等于请求ID；health为固定逻辑字段，不泄漏配置/路径/error文本。

## 验证与证据失效边界

L1：两语言共享扩展金标（含u64::MAX）、默认路径/预算、合法空页、令牌往返、
边界/畸形类型/重复键/未知字段/顺序/过滤/epoch/revision反例、自定义传输越界、
请求取消、客户端关闭；Python sync与async都实际调用。

L2：因共通core/包装合同变更，完整运行受影响两语言的既有测试、严格lint/type，
可复现wheel/sdist/npm与离线安装smoke；不运行不受影响的全部五语言SDK或workspace。
新增真实服务E2E：复用三Building WAL夹具和本机真实daemon，外部Python sync/async
与Node SDK分别执行page/get/health/过滤空页/权限拒绝，保存cursor；重启服务后
分别验证旧cursor409、无重试、持久catalog revision正确。不得以mock替代真实E2E。
使用源码绑定Cargo实际程序、persistent TMPDIR、固定Rust1.98.1/GCC/musl/jobs2、
incremental0及8 GiB容量保护。必要时仅为本机loopback申请权限，不访问云服务器。

执行期间冻结源码/HEAD/runner，保留所有失败终态；修复仅重测直接影响的检查，
独立记账测试函数与重复执行、编译和执行耗时。保留上一批Rust/MCP证据为历史证据，
不宣称它已覆盖新增语言。此次不改变Engine产品行为；完整L3、原生双架构、物理HDD
性能与全产品发布认证仍需在稳定集成批次另行验收，execution_ready仍为false。
