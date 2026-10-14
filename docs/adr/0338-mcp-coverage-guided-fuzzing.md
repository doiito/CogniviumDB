# ADR 0338：MCP Framing 与 JSON Validation 覆盖引导 Fuzz

- 状态：Accepted；生产状态机、独立target、本地runner与双原生定时job已实现，长期证据继续累积
- 日期：2026-09-30
- 依赖：ADR-0336、ADR-0337

## 问题

MCP现有1,024组固定framing oracle、256组畸形/合法stdio交错和真实进程突发门禁是可复现的确定性回归，但固定PRNG
不会依据新覆盖反馈调整输入，也不带AddressSanitizer，因此不能替代coverage-guided fuzz。直接fuzz测试副本同样没有
价值：生产`BoundedLineReader`若继续保留另一份逐行状态机，target通过不能证明真实reader使用的算法安全。

## 决策

1. 将逐行非换行字节计数提取为`LineLengthGuard`纯状态机，`BoundedLineReader`直接持有并调用它；超限仍映射为相同
   `InvalidData`且立即取消连接。原异步边界测试继续覆盖read/drop/EOF传播。
2. MCP crate新增默认关闭的`fuzzing` feature，仅导出`#[doc(hidden)]`的窄harness入口。普通production制品不包含该
   API；workspace `--all-features`仍编译它，防止fuzz入口腐化。harness不关闭CRC、长度、复杂度或错误检查。
3. `mcp-framing` target从输入导出1～4,096字节limit，将同一payload按whole、1、2、7、31字节等分片喂给生产
   `LineLengthGuard`，并与独立最大连续非换行run oracle对拍。任意分片必须给出相同接受/拒绝结果，无panic或溢出。
4. `mcp-json-validation` target先用正式`serde_json`解析原始字节；成功时对生产迭代validator执行输入导出的depth/node
   上限、精确shape边界和少一边界。独立迭代shape oracle证明`Ok`没有越界，Depth/Nodes拒绝各有真实超限依据；
   `request_object`必须与对象类型精确一致。
5. 新增独立`fuzz/` workspace，钉住`libfuzzer-sys 0.4.13`和两个target；初始语料只包含可审计边界样本。生成语料、
   artifact和target binary写入显式持久run root，不污染提交语料或使用`/tmp`/tmpfs。
6. 执行脚本钉住`cargo-fuzz 0.13.2`、Rust `nightly-2026-09-04`对应的`1.100.0-nightly` commit和LLVM 23.1.1，固定seed、`max_len=4096`、单case timeout与runs，
   两个target任一crash/timeout/OOM、非零退出或artifact都失败。nightly仅用于fuzz instrumentation，不改变产品Rust
   1.98.1编译合同。AddressSanitizer默认包含leak detection；只有明确不允许ptrace的受限容器本地campaign可显式
   关闭LSan，报告必须保存该限制，双原生定时job不得关闭。
7. 报告保存源码提交/dirty状态、架构、nightly/LLVM、工具版本、参数、初始/最终corpus数量与摘要、executions、coverage
   counters、峰值RSS和artifact集合。发现样本必须最小化并晋升为非fuzz确定性回归后才能关闭缺陷。
8. 本轮本机campaign用于证明target、sanitizer和语料闭环实际运行；“长期”只在定时x86-64/ARM64原生job持续成功后
   关闭。短时或固定runs结果不得写成长稳、全状态空间证明、远程transport或数据库E2E认证。

## 模块边界

- `framing.rs`只含生产byte-state与AsyncRead适配；
- `fuzzing.rs`只在feature启用时组合生产状态机、validator和独立oracle，不进入协议server；
- `fuzz/fuzz_targets`只调用harness，不复制算法；
- `scripts/test-mcp-server-fuzz.sh`只编排固定工具与持久证据，不解释业务语义；
- 所有Rust文件继续低于3,000行。

## 验收

- 原framing/stdin测试逐项不变通过，新增纯状态机边界单测；
- 两个target能在ASan coverage-guided模式完成显式runs且零artifact；
- fuzz crate锁文件、工具版本、seed、语料与报告可复核；
- stable 1.98.1 workspace tests/strict Clippy、production build、架构、正式文档、MCP E2E及主E2E继续通过；
- 文档明确区分本机campaign与长期双原生持续fuzz。

## 实施结果

`LineLengthGuard`现在是异步reader和fuzz target共用的唯一生产状态机；`fuzz/`为独立workspace，
`libfuzzer-sys`/lockfile、两组target及可审计seed corpus已固定。runner要求新建持久介质root/report，对工具链、源码状态、
instrumented `DONE` coverage counter、精确execution数、进程树RSS、corpus摘要和零artifact全部失败关闭。

本地受限容器smoke以ASan、关闭LSan的显式参数各执行1,000次：framing达到97 edges/317 features，
JSON validation达到480 edges/1,175 features，共2,000次且零failure artifact。该smoke只证明target和报告闭环，
不是长期证据。随后绑定干净提交`6081a1a`的本地x86-64有限campaign每target执行1,000,000次：
framing达到97 edges/462 features，JSON validation达到985 edges/4,198 features，共2,000,000次且零artifact。
其报告SHA-256为`c0fdd3444d64a56c856c4c8ccd0a2e95dcde6bb85fa0718705ea65cd36601034`；由于WSL2沙箱限制，
该报告显式记录LSan关闭，不关闭默认LSan门禁。独立GitHub Actions已在x86-64/ARM64原生runner上配置每周
10,000,000次/target、默认LSan开启的
独立campaign；只有远程job实际成功并持续累积后，才能逐步关闭双原生和长期门禁。
首次手动触发run `36643374798`已产生两个正确架构job，但GitHub在任何step前因账户billing/spending-limit
将它们全部拒绝。该零step外部阻塞不构成产品失败或通过，双原生与默认LSan门禁保持开放。
