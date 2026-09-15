# 双原生架构质量门禁验证记录

日期：2026-09-15  
设计：[ADR-0175](adr/0175-native-dual-architecture-quality-gate.md)

## 门禁结构

`quality-x86-64` 与 `quality-arm64` 在产品编译前同时核对 `uname -m` 和 Rust host triple，并显式执行
workspace/all-targets/all-features 的 strict Clippy、test 与 production build。两侧还执行相同 SDK、
C ABI、故障、默认/压缩/portable CRC HTTP E2E并各自产生备份。两个下游 consumer 在读取对端制品前
再次证明目标原生架构。交叉编译或模拟器结果不满足本门禁。

## 本地验证

当前执行机为 x86-64。以下结果全部通过：

```text
./scripts/test-native-architecture.sh
NATIVE ARCHITECTURE TEST PASS: native=x86-64; mismatch, unknown and missing expectations rejected

cargo test --locked --offline --workspace --all-targets --all-features
exit 0

cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings
exit 0

cargo build --locked --offline --workspace --all-targets --all-features --profile production
Finished production profile; exit 0
```

`check-formal-docs.sh`、`check-architecture.sh`、shell syntax 与 `git diff --check` 同时通过。该本地结果只
证明 x86-64 host 和通用构建合同，不证明 ARM64 原生执行。

独立 HTTP E2E 在修正过期的 Manifest v5 测试断言为当前 v6 合同后，默认、adaptive LZ4 fast低缓存、
adaptive Zstandard level 1低缓存及portable CRC四种配置全部通过。断言修正不放宽备份、WAL不变性或
恢复检查。

## 远端状态

本轮设计前的提交 `57daf51` 触发 [GitHub Actions run 34922075661](https://github.com/doiito/CogniviumDB/actions/runs/34922075661)。
`quality-x86-64`、`quality-arm64` 与 `audit` 均为 `runner_id=0`、`steps=[]`；三个 check annotation
一致说明近期账户付款失败或 Actions spending limit 需要提高。双向 portable consumer 因上游失败而
跳过。

这是 runner 分配前的外部账户阻断，不是产品步骤失败，也不能记为任一原生架构通过。包含
ADR-0175实现的候选推送后必须再次读取 job、runner、steps 与 annotation；账户恢复后还必须在包含
该实现的同一提交或后继提交取得五个实际成功 job。
