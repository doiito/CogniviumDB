# ADR-0432：Go/Java精确Retention读取合同

状态：专项已实现并验收；先设计5b2d5b81、实现9b46ee9d、边界补验c277b38a。
详见[验证记录](../RETENTION_GO_JAVA_VERIFICATION.md)。承接ADR-0429～0431，
完整生产目标不变，execution_ready=false。

## 计划与模块边界

补齐Go与Java SDK的有界typed list/get/health，复用共享v1-retention-read金标、
既有认证/网络/错误/期限/取消。先提交本设计，再开发，L1后L2验证。
不新增生命周期写操作，不改变服务端/WAL、默认并发、限额和产品期限。

- Go retention_models.go：生命周期/运行phase枚举、请求和响应，u64为uint64，
  nullable字段为指针；请求nil表示默认，显式非nil请求必须完整有效。
  DefaultRetentionGenerationsRequest/DefaultRetentionReadRequest便于小幅修改预算。
- Go exact_json.go：标准库Decoder.Token/UseNumber递归解析，有界节点/深度，
  重复键拒绝，数字转换前检查uint64词法/范围，数字不与字符串混同。
- Go retention.go：固定端点、闭合DTO、token/分页检查及Client薄委托；
  请求在网络前复制为值快照，不依赖调用方等待期间可变结构。普通方法使用
  默认RequestOptions，WithOptions方法只收紧原超时，幂等/审批由旧边界拒绝。
- Java继续仅使用Java 8标准库；独立immutable请求/响应/枚举与RetentionCodec。
  所有u64为BigInteger，generation接受BigInteger或规范十进制字符串。
  行列表防御性复制并不可修改；nullable字段返回null，不转成负long或double。
- Java共通JsonObjectParser增加独立exact模式：字节UTF-8严格解码、重复键/
  容器深度16/节点16384与整数词法/范围检查，数字返回BigInteger；原parse
  的数字字符串表示保留，不改变旧raw客户端/E2E的返回合同。token编码只
  使用已校验的固定字段与数组/枚举，得到≤512B紧凑JSON字符串。
- 两种Endpoint追加私有响应上限，旧端点零上限仍使用配置；共通网络执行器
  以min(config,operation)检查声明长度并有限读取，包含自定义Go RoundTripper。
  Go读取最多cap+1字节用于越界判定，Java在累积body时提前拒绝，不先解析JSON。
  Java每次body读取前按单调总期限重设剩余read timeout，防止连续小分块
  绕过总deadline；新滴流测试和原HTTP/timeout合同作为直接消费者验收。
  Go请求与body读取共用错误分类，响应流在总期限到期时也报告Timeout，
  取消保留context.Canceled cause；不引入任何重试。

## 合同与性能不变量

保持list默认64/256/32768/1000；limit1..256、maximum_examined1..4096、
maximum_output_bytes2048..131072、deadline_ms1..30000。get/health最多2048B。
原始query≤4096B，输入token UTF-8长度1..512先于解析；enum固定、字段闭合，
拒绝bool/字符串充当数字、浮点/指数/负数/非规范数字、溢出、重复/未知字段。
GET无body/幂等/审批；响应ID等于请求ID，generation非零。

SDK返回Continuation为可原样传回的字符串或null/nil；不认证MAC，不隐式
重试/无限翻页/跨进程保存。token版本1、epoch16/auth32字节、after非零，
state/revision/epoch与当前/先前页一致且严格推进，after≥末行。rows≤limit、
examined≤工作预算且≥rows；rows严格递增、符合filter。空过滤页可以有token。
新层为O(body bytes)有限解析，不分配全目录，不引入网络/ML/JSON第三方依赖。
服务409沿用APIError/ApiException的不可重试code，网络与服务期限独立。

## 验证计划与失效范围

L1：共享金标/u64::MAX/默认端点、请求边界、固定DTO闭合/重复键/整数类型、
cursor数组/版本/身份/推进、合法空页、最大256行/4096工作/128KiB页、越界
声明/未知长度流/只读拒绝body及options、超时/取消/关闭或资源释放。
Go用注入RoundTripper验证读取不会超过cap+1；Java用真实本机HttpServer，
命名检查逐项记账，不把main退出0视作未枚举场景覆盖。

L2：完整受影响Go tests/vet/race，Java --release 8/-Xlint:all/-Werror、
所有classfile major52和原ClientContractTest；不重复已通过的Rust/Python/TS/
MCP/完整workspace或production。共享fixture只在实际交付后登记消费者。
新增ignored真实daemon E2E：复用真实三Building WAL夹具，编译的Go可执行
程序和Java客户端分别实际page/get/health/空filter/403；正常TERM/wait/重启
之后旧cursor409、catalog revision3。程序/源码/runner绑定并保留失败终态，
沙箱监听权限不足时只复用原程序申请本机loopback，不把测试移到云。

复用当前暖Cargo target，Rust1.98.1/GCC14.2.0/原musl交叉链，jobs2/
incremental0、持久ext4 TMPDIR及8 GiB guard；补新测试fixture的strict/static/
原cross，不执行不受影响的完整Rust行为回归。文档变化只补L0与确实改变的
制品输入，不扩大测试次数。新SDK单元通过不证明全产品L3、最低运行时/native
ARM64、物理HDD/性能/安全长稳；全部写生命周期/历史预算/Ready/原间歇根因
仍开放，execution_ready=false。每个源文件≤3000行，优先可复用共通原语。
