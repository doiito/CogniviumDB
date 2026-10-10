# ADR-0443：Go与Java显式Retention管理写

- 日期2026-10-10；基线caafaf17；状态：已实现，0444最终修复后专项L1/L2通过
- 主代理负责；承接0441共同合同、0442已有三消费者，不缩减完整生产目标

## 计划与模块边界

先取得两个SDK公共方法缺失的实际反例；实现纯DTO/命令/收据与进展解析，
再接Client/APIError，补共享fixture及本机真实Go/Java→daemon。Go1.22语义与
Java8/class52保留；不引入依赖、Rust算法/持久格式、自动重试或新默认策略。
所有文件保持3000行以下，通用transport与纯闭合DTO校验复用，Client不堆算法。

Go新增retention_write_models.go、retention_write.go、retention_progress.go。
请求struct为值字段，调用开始复制指针指向的值；调用方不得在初始复制期间
并发修改同一request。u64为uint64，deadline用int；只有scratch允许0。
DefaultRetentionRegisterRequest(provider,optionsJSON)、DefaultRetentionBuildRequest
及DefaultRetentionFailRequest(code)提供明确有限默认；register/fail nil非法，
build nil默认，非nil请求完整校验，不把零字段暗中当默认。
Client三方法RegisterRetentionGeneration(ctx,key,request)、
BuildRetentionGeneration(ctx,generation,key,request)、FailRetentionGeneration同式；
对应WithOptions只从RequestOptions提供key一次，timeout0保持既有配置语义。
响应RetentionWriteResponse使用已有state枚举；progress/IoProgress为独立值模型，
可空字段指针，新结果无共享可变内部对象。APIError.RetentionBuildProgress()
返回(*RetentionBuildProgress,error)，无详情nil,nil，非法Protocol，不覆盖原错误。

Java新增三个不可变请求、原收据、进展/IO模型、RetentionWriteCodec与
RawJsonObject语法校验模块。build八资源字段BigInteger、deadlineMillis为int；
defaults及withX返回新对象。所有请求、响应/进展不可变；BigInteger不先转long。
Client提供registerRetentionGeneration(request,key/options)、
buildRetentionGeneration(BigInteger/String,request,key/options)、fail同式；
build null默认，其余null拒绝。每次仅一个key来源，不从响应推断当前状态。
ApiException.retentionBuildProgress()缺失null、非法ClientException(PROTOCOL)，
原status/code/retryable/trace/details/rawBody保持。Java8最低运行矩阵另行验收。

## 原始JSON与共通发送端口

Go现有json.Marshal会压缩json.RawMessage，不能用它保留原options字节。
Do在编码前与新私有doEncoded共用validateCall(ctx,endpoint,hasBody,options)，
随后共用sendEncoded构造header/限额/期限/网络/错误。预编码入口仅包内使用，
不能跳过required-body/key/approval/timeout/config帽；Do原验证先于自定义Marshal
的时序保持。没有新公开任意raw bypass，普通Do消费者必须完整L2。

两语言原optionsJson为1..65536 UTF-8字节对象字符串；先宿主长度/UTF-8及
128层有界扫描，再语法判断，接受语法合法的重复字段、浮点/超大数字，交
provider验证；只保留原字符串，不用解析得到的值重新编码。Go复用json.Valid
和utf8.Valid；Java现有strict/parser拒绝重复字段，不能放宽原错误/读DTO：
新增RawJsonObject无DOM/no-number-conversion递归下降，仅验证标准JSON语法，
深度至多128，不生成任意精度数字，原host孤立surrogate严格拒绝。
转义的Unicode只做JSON语法检查，语义由provider决定；非JSON NaN/Infinity拒绝。
provider ASCII1..128，failure code大写ASCII1..64，拼接仅固定字段/已验证
provider/原options/有界整数，最终body≤66048B，配置更小请求帽仍生效。
request的字符串表示不暴露options，非法输入诊断不含原body/credential。

## 路由、收据与独立进展

固定POST register/build/fail，无query、tenant/subject/token/path注入；generation
非零精确u64，Java String仅规范十进制。key为1..512 ASCII字节，首尾无空白/
控制；共通transport仍验证approval拒绝和timeout只收紧。注册/失败deadline
默认1000且1..30000ms；build默认3600000且1..604800000ms，八预算与原服务端
默认一致。不延长默认30秒网络期限，不自动fail/激活/删除/轮询/重试。

固定上游响应帽4096B及更小config优先；成功另限2048B，复用exact JSON解析
和闭合对象字段检查，generation/commit非零、原state Building/Ready/Failed、
build/fail目标一致、trace1..128有效UTF-8/无控制/首尾空白，replay严格bool。
保留原操作收据；Failed后仍可同key重放原Ready。未知/重复/浮点/负/溢出拒绝。

仅details.retention_build_progress_v1至多2048 UTF-8字节，原exact parser/闭合
DTO检查version1、recovered、io十计数及可空remaining；所有计数精确u64。
null不是零，观测不是提交证明；缺失与非法独立区别，原错误不被解析失败替换。

实施前复核：Go标准decoder会把转义的孤立surrogate替换为U+FFFD，不能据此
证明原收据trace合法。先补实际旧exact parser反例，再在共通exact入口加有界
Unicode escape检查（有效pair保留），不放宽现有语法/深度/计数帽；不用于原
provider options语法验证。影响包含原Go读取，纳入全部Go及原读取进程L2。

实施前transport复核：仅一次SDK send不证明底层没有重放。补独立真实回环
“服务端读完body后断连”反例，并绑定旧实际Go源码/Java class；若确认重发，
Go共通sender清除GetBody以禁止带body请求的transport重放，Java共通execute
使用固定长度streaming避免缓冲body自动重发。不得全局修改JVM/环境、deadline、
key或服务端幂等语义；新旧全部SDK合同/真实进程需L2。不确定结果仍由调用方
持原键显式重放，此处不自动改状态，也不把实际服务端幂等当隐式重试授权。

后续实际L2否定了上述Java固定长度方案：原401合同丢失正文。Go全部100
叶用例/race/vet通过；Java新增119项L1通过不能抵消原Client失败。保留失败
终态，按[ADR0444](0444-java-single-exchange-transport.md)先设计传输SPI替代，
不放宽原错误合同；当时新旧实际Go/Java进程及Rust检查尚未执行。后续65e17d93
最终修复，397不同用例及三项真实进程成功，原失败保留；见
[专项验证](../RETENTION_NATIVE_MANAGEMENT_VERIFICATION.md)，完整生产认证未完成。

## 验证与证据卡

- L1：两实际旧surface反例；共享v1-retention-write.json三命令/MAX/原状态/
  trace/重放；九字段全部边界、raw重复/浮点/空白/深度/字节/UTF8、generation/
  key/options/approval/timeout零网络；收据未知/重复/溢出/目标/状态/trace/cap；
  进展valid/missing/invalid/version2/超长保留原错误；取消/超时仅一次调用。
- L2：Go全部tests/vet/race、Java全部原合同与新增具名合同、--release8严格
  编译/全部class52；新旧真实Go/Java读写daemon E2E。Go共通发送路径改变需
  全Go消费者，不重复未变Rust/Python/TS/MCP行为。共享fixture保持不变。
- 实际新进程harness只改Rust测试：复用原30秒Runner/64KiB日志帽，两个真实
  客户端register/build/fail、read-only及非system403、metadata1物理失败进展、
  原收据/TERM重放、真实subject/action审计与离线verify；root all/default严格、
  fmt/架构/正式文档及原ARM64 cross。无生产Rust变化时保留原daemon SHA复用。
- 每候选冻结HEAD/源码/runner，Go实际test/live程序、Java实际class归档与
  javac/java SHA、Cargo JSON绑定Engine/daemon、inventory及命令/失败/terminal
  全保留。分别记录编译与实际用例wall，审批等待不算执行，0项/skip不算覆盖。
- Rust1.98.1/GCC14.2.0/原musl链、jobs2/incremental0/8GiB保护/持久ext4 TMPDIR
  不变；Virtual Disk非物理HDD，cross非原生ARM64；不专门清盘/上云/改main
  用户.gitignore。不放宽任何原deadline/cap/并发/样本来换取通过。

完整五语言/生命周期稳定组合另冻结L3/production和所需N；本单元不替代
activate/rollback/catch-up/reclaim/scrub、原长稳窗口预检/历史间歇根因、双原生/
互换/HDD、模型质量/RSS/P99/30对、故障/安全/fuzz/长稳等原始开放需求。
