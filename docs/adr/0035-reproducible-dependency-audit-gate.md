# ADR-0035：可复现的依赖安全审计硬门禁

状态：Accepted；工具链版本条款由ADR-0253更新
日期：2026-09-08

## 背景

CI 的依赖审计曾委托给一个会在运行时执行 `cargo install cargo-audit` 的复合 Action。该安装既没有固定审计器版本，也没有使用审计器发布时的 `Cargo.lock`。2026-09-08 的远端运行因此解析到要求 Rust 1.96 的新传递依赖，而产品工具链固定为 Rust 1.94.1；安装在扫描 CogniviumDB 的 `Cargo.lock` 之前失败。这样的红灯没有产生漏洞判断，也无法区分产品依赖风险和门禁工具漂移。

安全门禁本身必须可复现、可审计。浮动安装、静默忽略 advisory，或为了让工具安装成功而无评审地升级产品 MSRV，都不符合生产发布要求。

## 决策

以下1.94.1为当时的固定版本；当前构建/审计钉版本及版本门禁以ADR-0253为准。

1. 产品构建和审计统一使用仓库固定的 Rust 1.94.1；工具链升级必须经过双架构完整门禁。
2. CI 显式安装 `cargo-audit` 0.22.2，并使用 `cargo install --locked` 采用该版本发布时解析的依赖集合。审计器版本只在评审过的 workflow 变更中升级。
3. 安装完成后记录 `cargo audit --version`，再直接扫描仓库已提交的 `Cargo.lock`。扫描以 `cargo audit --deny warnings` 执行，使 vulnerability、unsound、unmaintained 和 yanked 结果阻断 job。
4. 不配置全局 ignore。确需例外时，必须由单独 ADR 记录 advisory ID、不可达性证明、补偿控制、负责人之外的复核证据和明确到期日；到期后门禁自动恢复失败。
5. 审计保持独立 x86-64 job；结果与 CPU 架构无关。x86-64/ARM64 quality 矩阵仍分别执行格式、架构规则、严格 Clippy、全量测试、production build 和 HTTP E2E，任一 job 失败即不满足发布门禁。
6. CI 网络失败或 advisory database 不可用视为门禁失败，不复用过期成功结果。定时审计属于后续运维增强，但不能替代每次 push 的阻断扫描。

## 验收

- 审计日志必须证明固定版本以 `--locked` 安装，并实际进入仓库依赖扫描；
- 当前 `Cargo.lock` 的扫描必须零阻断 advisory、零 denied warning；
- workflow 不得包含 advisory ignore，且工具安装失败必须保持 job 红灯；
- x86-64 与原生 ARM64 quality job 必须同时出现并通过；
- 本 ADR、workflow 与远端 run URL 一起构成门禁证据，单独的本地 `cargo test` 不得替代依赖审计。

## 影响

每个无缓存 runner 需要额外编译固定审计器，CI 时间增加，但扫描语义不再受当天 registry 解析结果支配。后续可把固定版本审计器制作为按摘要校验的内部工具 artifact；在该供应链完成前，不下载来源不明的预编译二进制，也不降低失败策略。
