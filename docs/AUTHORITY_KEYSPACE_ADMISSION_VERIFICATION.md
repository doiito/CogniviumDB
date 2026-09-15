# Authority Key-Space 准入验证

日期：2026-09-15  
设计：[ADR-0178](adr/0178-schema-bound-authority-key-admission.md)

## 结论

Resource/Claim authority typed 页不再按面向任意用户 ResourceID 的 4,096 B 上限进行候选准入。
格式模块以生成物理键所用的同一前缀、domain、分隔符和 64 字符 identity digest 常量证明单键上界；
typed schema 注册表按 `schema_id + schema_version` 显式发布合同，query planner 只消费合同值。

当前 Resource v1 物理键为 89 B。256-row 页加一个 lookahead 的候选准入从 1,062,944 B 降至
33,145 B（-96.88%）；实际 retained 峰值仍为 31,008 B，准入/实际倍率由 34.28x 降至 1.069x。
这提升了共享父池可接纳的并发查询数量，但不等价于单查询 RSS 或设备延迟降低。

## 正确性与失败语义

- 最大允许 tenant 和逻辑 ID 输入生成的 Resource/Claim 键长度分别等于其注册上界，且均小于通用
  ResourceID 上限；键长度不随原始标识符长度变化。
- 合同只注册已知 schema/version。未知版本、未知 schema 或合同超过存储格式上限时，typed 计划在
  source I/O 前不可用并进入完整 authority fallback，不猜测未来格式。
- planner 使用 checked arithmetic 计算 K+1 slots、键 bytes、point batch、authority、projector 与
  result 上限；collector 仍逐项核对物理 ID 长度、实际 allocation 和总 retained bytes。
- 300-row 回归强制跨页执行无显式排序的 `SKIP 271 LIMIT 7`，结果保持逻辑 ID 271～277，窗口不超过
  257，且 candidate admission 小于 64 KiB。

实现提交上通过：

```text
cargo test --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --profile production --workspace --all-targets --all-features
./scripts/check-formal-docs.sh
./scripts/check-architecture.sh
```

全量测试的主库为 226 passed、2 ignored；其余 workspace crate、进程故障、HTTP/E2E、备份恢复与
兼容测试通过。ignored 项均要求显式持久介质报告或固定旧版本 writer，不被普通测试数量冒充完成。
架构门禁继续执行跨语言文件大小、依赖方向和 safe-core 约束。

## 持久介质复测

[原始报告](performance-reports/2026-09-15-engine-authority-keyspace-admission-persistent-x86_64.json)
绑定 clean revision `c57863dbb931a081d51780666dad8b8a25d1f268`，SHA-256 为
`f98294655c9984cdc78c01041131b3f5000a427d8da200f07bb3833df1ac328f`。测试数据位于 `/dev/sdd1`
ext4，而非 `/tmp`/tmpfs；配置为 4,096 个资源、8 个租户、4 KiB payload、128-row group，覆盖
Raw、LZ4 fast、Zstandard level 1 和七类 workload，每个 authority/typed 臂各 30 个交替样本。

所有 21 个 codec/workload 组合均满足：

| 检查项 | ADR-0177 基线 | 本次结果 |
|---|---:|---:|
| candidate admitted 峰值 | 1,062,944 B | 33,145 B |
| candidate retained 峰值 | 31,008 B | 31,008 B |
| candidate window | 257 | 257 |
| pages | 2 / 4 / 5 | 2 / 4 / 5 |
| continuation pages | 1 / 3 / 4 | 1 / 3 / 4 |
| 每场景结果摘要/行数种类 | 1 / 1 | 1 / 1 |

从两份报告提取每个 codec/workload 的结果摘要、行数、snapshot、scanned/filtered rows，以及删除
`candidate_admitted_bytes` 后的完整首样本 typed trace，规范排序后的 SHA-256 均为
`cd3a1875bd5856204a57139fa8e1d1a9b8686a854ad7ee3a497b3cb85a060113`。因此本次唯一可观察的查询
合同变化是计划准入值，分页、逻辑工作和存储 I/O 没有漂移。

跨两次独立 warm 运行比较，typed P50 变化范围为 -1.76%～+9.03%。由于宿主非独占、样本不是同轮
old/new 配对且没有 leaf block 证据，该波动不能归因于本次常数时间准入计算；报告如实保留全部原始
样本，不声称延迟加速，也不据此改变 codec、CRC、SIMD、`io_uring` 或 Direct I/O 默认策略。

## 证据边界与开放门禁

环境为 x86-64 WSL2、warm cache、非独占 `Virtual Disk`；CRC auto 选择 `x86_pclmulqdq`，但报告没有
物理控制器、转速、写缓存、RAID、录磁方式或 leaf-device 计数。因此 verdict 保持
`persistent_regression_only`，不能替代以下发布硬门禁：

- 独占物理 HDD 的 cold/warm/mixed、QD 1/2/4、维护干扰与 leaf-device I/O；
- 当前提交在原生 Linux x86-64 与 ARM64 上的全 workspace、格式互换、HTTP E2E 和性能矩阵；
- 失败 partial receipt、wire continuation与长稳。Engine result-memory父池已由ADR-0179治理，索引失败后二级
  typed路由已由[后续验证](INDEX_FAILURE_TYPED_PACK_VERIFICATION.md)关闭本地实现/回归项；其硬件认证仍开放。
