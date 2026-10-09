# ADR-0442：Python与TypeScript显式Retention管理

- 日期2026-10-09；基线58d59d1b；状态：先行设计已实施，2026-10-10专项L1/L2通过
- 最终Python受测96977cc4；TS受测f2747ba4，包文档候选6923d193；详见[专项验证](../RETENTION_LANGUAGE_MANAGEMENT_VERIFICATION.md)
- 承接ADR-0441共同合同；不缩减原始生产目标，Go/Java及剩余生命周期继续交付

## 计划与模块

主代理负责；本单元Python sync/async与TypeScript三操作、独立进展和真实
daemon重启。新增retention_write_models/retention_write与progress模块，
Client只接线，复用已有exact JSON和纯逻辑整数校验，不复制HTTP/Engine算法。
每文件低于3000行；同一Python纯编码/解析用于sync/async，TS共享同一合同。
共享fixture v1-retention-write.json不改，证明两语言能消费原Rust/MCP合同。

Python frozen dataclass：RetentionRegisterRequest(provider, options_json,
deadline_ms=1000)、RetentionBuildRequest九字段原有限默认、
RetentionFailRequest(failure_code,deadline_ms=1000)、RetentionWriteResponse及
RetentionBuildProgress/IoProgress。u64用int且排除bool，所有响应闭合且冻结。
Client/AsyncClient：register_retention_generation(request,*,idempotency_key,
timeout=None)，build_retention_generation(generation,request=None,*,同上)，
fail_retention_generation(generation,request,*,同上)。遵循现有Python风格，
不重复另一份key/options，不自动创建key/重试/轮询/收集目录。

TS同名camelCase helper，MutationOptions作为唯一key/timeout/signal来源，
request使用readonly camelCase字段；build request允许{}，限额仅bigint，
generation复用原精确bigint/规范string/安全number解析。deadlineMs用有限安全
number，响应generation/commit/进展为bigint，version为安全number1。
请求先检查plain/null-prototype对象、未知字段/accessor/symbol及类型，再复制
已验证值，await前冻结真实wire；不可把任意Number转换为“精确”u64。

## 原选项与共通编码

登记optionsJson/options_json为1..65536 UTF-8字节的原JSON对象字符串；先长度
与128层语法扫描，再原生JSON语法验证，只使用验证结果判断对象，不将其
重新编码。允许provider自有浮点/重复字段，交由服务端严格校验；大整数、
空白和重复字段原字节保留。拒绝非法UTF-8/孤立宿主surrogate和NaN/Infinity
非JSON字面量。只拼接已验证provider JSON字符串、原options和有限deadline，
最终body至多66048B；不把options字符串当普通JSON string发到HTTP options。

通用prepare_request/prepareRequest增加内部预编码入口，但不增加公开
execute raw bypass：普通与预编码共享同一options/headers/endpoint/timeout/
请求帽检查和TransportRequest构造器。验证通过的有界bytes才进入预编码入口，
保留更小config限制，JSON路径语义不变；因此两语言全部旧核心合同必须L2。
build/fail仅已验证有限数字/字符串用同一编码端口，TS bigint写成JSON整数。

## 响应、错误与不确定性

固定POST、required body/key、无approval、无query/路径注入，原管理身份仅由
token决定。静态request/key/timeout不合法零网络；仅收紧原配置期限。
三操作4096B response cap、更小config优先；成功2048B再exact JSON解码，
闭合字段/非零generation与commit、build/fail目标匹配、原操作state及有限
1..128B trace验证。不用当前状态代替原Building/Ready/Failed收据。

ServerError保留原字段/raw_body；新增retention_build_progress()/
retentionBuildProgress()方法，Python使用局部模块引用，TS解析模块仅定义函数/
类型，不在模块初始化期访问Error class，避免循环引用的初始化副作用。
只读details.retention_build_progress_v1，2048B预检、exact
version1闭合DTO，缺失None/null，非法ProtocolError，不覆盖原server错误。
所有counter u64/null独立解析，io十字段固定，不伪造零观测。

原transport timeout、abort、close行为不变；build业务默认1小时不扩大网络
默认30秒。超时可能已提交，调用方显式保存同key/全部请求/同身份重放；不
自动fail/删除/激活。无库内新持久格式、provider、依赖、算法或默认策略变化。

## 影响验证卡

- L1先证明旧public管理surface不存在；实际fixture三操作、原key/一次调用、
  u64MAX/原JSON重复与浮点保真、有效默认与scratch0、全部非法类型/闭合/
  key/generation/cap/timeout零网络，收据目标/状态/trace/重复/未知/溢出拒绝，
  missing/valid/invalid/v2/超长进展保留原错误，传输不确定性不自动重试。
- L2：Python全部lint/format/mypy/pytest（sync/async同合同）；TS strict/lint/
  全部测试；双构建可复现、成员allowlist、离线安装及已安装新导出smoke。
  既有live无地址跳过不计，新增实际三客户端→daemon三操作/403/物理失败
  进展/原收据/TERM后重放/审计/离线verify；旧读取进程消费者补验。
- Rust只为新增外部E2E harness作测试变更：精确新/旧语言进程用例、root
  strict/default、fmt/架构/正式文档/原ARM64 cross；不默认全Engine/workspace/
  production、Rust/MCP/Go/Java完整行为链。稳定五语言/生命周期批次另做L3/N。
- 冻结HEAD/源码/runner，绑定Cargo JSON实际daemon/Engine程序SHA与SDK实际
  编译脚本/包/解释器，命令/终态/编译与用例wall分开；保留全部失败，仅补
  受影响及未执行范围。Rust1.98.1/GCC14.2.0/原musl/jobs2/8GiB/持久TMPDIR
  不变，cross非原生ARM64，Virtual Disk非物理HDD；不清盘/上云/改main用户改动。

## 验收复核补充：Python timeout数值边界（2026-10-10，实施前）

当前管理helper先调用math.isfinite，任意精度int超出float范围时可能产生
OverflowError而非公共InvalidRequestError。先增加sync/async三操作的真实
发网前反例，再调整纯管理options校验顺序：复用config.MAX_TIMEOUT_SECONDS，
先类型与数值范围、后finite检查，避免巨整数转换。原config/通用transport
及默认网络期限不变；合法整数timeout仍接受，异常输入不发网、不重试。

仅此纯helper和新增测试改变：L1六项反例；收敛后Python全组件及两次包/
离线安装，复用未变Cargo JSON绑定程序补实际三客户端写E2E。TS36、既有
读取E2E、Rust strict/static/原cross已有6923d193证据，仅源码/SHA一致性复核；
不重建Engine/daemon，不重复TS、全workspace或完整production。
