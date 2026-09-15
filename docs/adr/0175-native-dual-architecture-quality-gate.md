# ADR 0175：双原生架构自证与全特性质量门禁

- 状态：Implemented；最终提交的远端原生执行仍受账户额度阻断
- 日期：2026-09-15
- 适用平台：Linux x86-64、Linux ARM64
- 关联决策：[ADR-0031](0031-cross-architecture-performance-and-io-acceleration.md)、[ADR-0038](0038-cross-architecture-backup-interchange-gate.md)、[ADR-0174](0174-verified-resident-source-schema-summary.md)

## 背景

仓库已经使用独立的 x86-64 与 ARM64 托管 runner，并在两侧生成备份后做反向读取。但仅依赖
workflow 的 runner label 不能在 job 内留下实际机器架构证据；质量命令也没有统一显式传递
`--all-features`。当可选 benchmark、算法 adapter 或诊断 feature 增加时，默认 feature 构建成功不能
证明全部可编译代码在两个 Tier 1 架构上成立。

本决策只收紧构建与测试门禁，不改变任何磁盘格式、查询结果、CRC、压缩选择或运行时 dispatch。
交叉编译和模拟器仍可提前诊断，但不能替代原生执行。

## 决策

### 原生架构自证

新增独立脚本 `scripts/check-native-architecture.sh`。调用方必须通过
`COGNIVIUM_EXPECTED_NATIVE_ARCH` 指定唯一允许值 `x86-64` 或 `arm64`；缺失、未知值或不匹配均
以非零状态失败。脚本同时验证：

1. `uname -m` 规范化后与期望一致；x86 只接受 `x86_64`/`amd64`，ARM64 只接受
   `aarch64`/`arm64`；
2. `rustc -vV` 的 host triple 架构与期望一致；
3. 两项证据必须同时成立，不能因其中一项正确而接受另一项不匹配；
4. 成功时打印期望架构、kernel machine 与 Rust host，作为 job 日志证据。

脚本不接受“cross target”参数，也不探测 QEMU。它证明的是当前执行进程和 Rust host，而不是仅能
生成另一架构目标文件。

### CI 阻断矩阵

`quality` 矩阵把期望架构显式注入自证脚本，在依赖安装和编译之前运行。随后两个原生架构执行相同
命令：

- format、gate-tool、架构和正式文档检查；
- `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`；
- `cargo test --locked --workspace --all-targets --all-features`；
- `cargo build --locked --workspace --all-targets --all-features --profile production`；
- SDK、C ABI、发布故障、旧 writer、默认/压缩/portable CRC HTTP E2E；
- 当前架构备份制品生产。

双向备份 consumer 也必须先完成目标机器的原生架构自证，再构建当前 reader 并验证另一架构制品。
任何自证、全特性质量项、producer 或 consumer 失败都保持阻断，禁止用 `continue-on-error`、条件跳过
或 x86 模拟 ARM 的结果关闭门禁。

### 本地和平台失败语义

本地 x86-64 可以运行脚本的 x86 正向与 ARM 负向合同测试，并可做 ARM64 交叉编译诊断；这些证据
不标记 ARM64 原生门禁通过。远端 job 若 `runner_id=0`、`steps=[]`，或因账单、额度、平台容量而未
启动，记录为外部阻断而不是产品失败，也不能视为通过。恢复 runner 后必须在包含候选源码的同一
提交或后继提交完整重跑。

## 模块边界

- 新脚本只负责当前进程的架构身份，不安装工具、不访问网络、不读写产品数据；
- `.github/workflows/ci.yml` 只编排期望值与质量命令，不复制规范化逻辑；
- `scripts/check-architecture.sh` 继续负责源码依赖方向、文件规模与 safe-core 规则，两者职责不混合；
- 运行时 SIMD/CRC capability 仍由相应 kernel registry 自检，本门禁不据 CPU 架构字符串选择算法。

## 验证计划

1. 当前 x86-64 主机以 `x86-64` 调用成功，并输出两项一致证据；
2. 同一主机以 `arm64` 调用必须失败；缺失值和未知值也必须失败；
3. shell 语法、formal-doc 与 architecture gate 通过；
4. 本地全 workspace all-features fmt、Clippy、test 与 production build 通过；
5. GitHub Actions 的 `quality-x86-64`、`quality-arm64`、`audit` 与两个 portable consumer 对最终
   提交全部实际执行且成功；
6. job 日志中能审计两种 producer 与两个 consumer 的 native architecture evidence。

第 1～4 项不能代替第 5～6 项。指定物理 HDD 上的 x86-64/ARM64 性能矩阵仍是独立门禁，不从功能
CI 推导性能结论。

## 实施顺序

1. 提交本设计；
2. 实现并测试架构自证脚本；
3. 接入 producer/consumer 矩阵并将 Rust 质量命令收紧为 all-features；
4. 更新测试、需求追踪和验证记录；
5. 推送后检查最终 SHA 的实际远端 job 与 annotation。

## 实现结果

架构自证及其正负合同测试已按上述模块边界实现。`quality` producer 和两个 portable consumer 均在
编译产品前执行自证；Rust Clippy、test 与 production build 已统一收紧为 workspace、all-targets、
all-features。本地 x86-64 的正向、ARM64 错配、未知值和缺失值测试通过，locked/offline
all-targets+all-features 的 test、strict Clippy 和 production build 均通过。

远端原生 job 是否实际执行单独记录在[验证记录](../NATIVE_ARCHITECTURE_GATE_VERIFICATION.md)。平台在
runner 分配前拒绝 job 时，本 ADR 的源码实现可标记完成，但最终候选的原生运行认证保持开放。
