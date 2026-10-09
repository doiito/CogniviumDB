# Retention Rust客户端与MCP读取验证

- 日期：2026-10-09
- 先行设计：ADR-0430，67221a80
- 实现：14dd9ed9；等价条件/测试guard作用域修正：14bd148a
- 状态：Rust/MCP读取单元专项通过；跨语言完整封装和全生命周期仍未完成

后续Python sync/async与TypeScript新增读取已由ADR-0431专项通过，见
[语言SDK验证](RETENTION_LANGUAGE_SDK_VERIFICATION.md)。下文保留本次历史
候选的实际范围，不追改其当时尚未交付的语言状态或原受测源码身份。

## 实际交付

Rust Client提供类型化list/get/health、显式RequestOptions和固定续页编码helper。
Endpoint在网络前验证限额/固定token/filter并规范URL编码，无自定义origin、
body或隐式重试。逻辑DTO复用retention-control-api，不依赖Engine/Catalog/
物理provider。传给Transport的单次body上限为配置与业务上限的min；成功或
错误body在JSON解析前再次检查，适用于不遵守上限的注入式Transport。
typed成功decode错误归为Protocol；page校验数量、排序、filter与续页推进/
revision/epoch，客户端不认证MAC或替代服务端授权。

MCP新增三个默认关闭管理读取工具，精确allowlist显式开启；绑定credential
必须由daemon验证retention.read及system，不能通过参数覆盖。新独立模块
提供闭合schemas/typed decode/dispatch/decimal wire，既有server只薄接线，
沿用准入、取消/EOF、复杂度、timeout、全结果上限与脱敏错误机制。
所有u64输出精确十进制字符串，续页是不透明紧凑JSON字符串；无浮点舍入。
共享扩展fixture明确Rust/MCP已实现、其他语言待交付，不虚报五SDK新增覆盖。

## 冻结身份、终态与分层调度

所有证据位于本分支target/verification，源HEAD/源码/docs/runner冻结至实际
handle终态；Cargo JSON只接受成功build中实际唯一executable/filenames，保存
inventory、完整命令/输出、工具链、程序SHA与容量日志。

1. `adr-0430.client-mcp.vnlSF520`，14dd9ed9，handle97610于02:59:44 UTC
   终态0。一次client/MCP all-target/all-feature构建34.30秒；实际新9个Rust
   client、7个MCP stdio、3个MCP unit通过，行为分别0.00/0.01/0.00秒精度。
2. 该目录`l2`，相同源码，获准本机回环后的handle45987：原Client lib6、
   golden1、HTTP6、Transport SPI3，原MCP unit16、stdio12，共44相关通过。
   直接复用L1成功程序，没有再次执行新19。Engine test构建43.34秒、实际
   daemon dev构建37.76秒；新增真实SDK/MCP进程E2E1项通过，行为0.84秒。
   03:10:01 UTC终态101：strict拒绝新client的collapsible-if写法；不是
   行为失败，不记后续strict/cross为已执行。
3. 14bd148a仅把嵌套if写成等价let-chain并将3个测试MutexGuard显式词法
   scope化，不改变表达式/副作用、产品限额、deadline、并发、配置或fixture
   值。`adr-0430.client-mcp-strict.GghtG5D0`，handle61677于03:16:52 UTC
   终态0：原strict11.95秒、client/MCP no-default strict6.02秒；受影响
   tests重建7.50秒后，5个Rust页面/guard用例及1个MCP guard用例精确重测
   通过，fmt/架构/正式文档、原GCC ARM64 cross13.90秒通过。

20新增（19合同+1真实进程）与44相关，共64个唯一用例通过。最后6项为重测，
不重复加到唯一覆盖。原strict失败完整保留；没有因lint从L2或全产品起点重跑。
真实E2E明确绑定14dd9ed9，不声称14bd148a重新跑了daemon、更不拼成全workspace
整链。最终风格修改的失效范围与等价性如上；完整新组合在后续稳定批次L3验证。

### 新真实进程验证内容

由真实WAL fixture建立3个Building代际并关闭数据库，真实daemon重放；Rust
网络Client执行分页/get/health、空筛选仍有continuation及tenant-owner拒绝。
真实MCP二进制以stdio请求经Rust Client/HTTP读取同一daemon，验证全u64字符串
wire、Rust-issued token经MCP跨页、get/health、默认关闭和服务端403。daemon
正常TERM/wait后同目录重启，Rust Client和新MCP进程都拒绝原token且保留409
稳定错误；新health仍反映revision3。不是Transport mock，不是旧业务E2E。

root测试入口为
`api::retention::tests::process::client_mcp::actual_rust_client_and_mcp_read_replayed_catalog_and_fail_closed_after_restart`。
普通测试为ignored，只有显式传入Cargo-source-bound daemon/MCP后以
`--ignored --exact`执行才算覆盖；本轮已执行。daemon/MCP为dev profile。

### 归档与程序

原L1/L2唯一程序在风格修正后的再次构建前gzip -1 -n归档并解压SHA对拍；
handle81374实际完成03:13:29 UTC，archive-map/archives.sha256保留完整路径。
新client/MCP用例程序与原程序不同SHA，不能把已覆盖的原路径后来覆盖值当
作原受测程序。实际E2E三程序SHA：

- Engine test：92cc88c3e334906d0e84e063d5306b940012e8681950444e97f24f48c8a4df7d
- daemon：e1c063e3436b7ca5f9557e521544bea60b380f482ddc52b1c08e2d5e13ad202a
- MCP：9d331a3822d8d7f86e1d883bcf0e408bb384cf9aa981034c65c72d53b37164bf

14bd148a精确重测client/MCP程序SHA分别为
5cce3df75d211923970000ccde6b1d1c4bc1905bb154c4d2002ee5f9d2a74a3f、
50d6be755c3077410cca1a15b7a75d7a8301ec4aba12df99837142625e0e3f5a。

## 环境与开放门禁

固定Rust1.98.1、GCC/usr/local/gcc-14.2.0及原musl builder，jobs2/
incremental0、持久ext4 TMPDIR与8 GiB guard不变。最终专项最低可用
87,319,576,576 bytes；无云测试，Virtual Disk不作物理HDD速度结论。
新源文件最大347行，Engine保持1488行，未扩展大文件。

没有全workspace L3、production/全部配置、其他语言新读取E2E、原生ARM64、
物理HDD/性能/fuzz/安全长稳；交叉检查不是原生ARM64运行。Python sync/async、
TypeScript及完整写控制/历史预算/Ready恢复/取消回收、原1ms/Retired失败根因
仍开放。新读取未合主线，execution_ready=false；完整原始生产目标不变。
后续先按同扩展fixture补Python/TypeScript与实际客户端E2E。
