# Retention 有界目录与备份枚举验证

- 日期：2026-10-07
- 设计先行：ADR-0387，`d1a2684c`、`e69461bc`、`e43ca14a`
- 实现：`d8268777`；主线已实现本节基础合同，不代表完整公开生命周期
- 状态：Partial / focused tests passed；完整新组合、性能、原生 ARM64 与物理 HDD 待验收

## 实现与边界

目录查询拆分为 `read.rs`、`page.rs`、`statistics.rs`。next-generation 使用有序末项 checked+1；
summary 是随成功状态转换一起更新的固定大小统计，失败不改变 revision/记录。批量回收只增加一次
revision；逻辑 config/artifact 字节不是 allocator、RSS 或物理空间回收证明。

分页分别限制返回数、检查数和紧凑 JSON 行数组编码字节，筛选不命中仍消费共享工作预算并推进位置。
不可复制的返回页拥有父/子内存 reservation；进程内游标绑定实例、revision、筛选与最后检查位置。
非阻塞读锁在输出分配/候选消费前拒绝忙锁，poison 不伪装为可重试 busy。游标不是公开 HTTP token。

备份改用借用式制品 inventory，消除全目录/provider config 的复制，仍包括 Failed 且有 binding 的
代际、排除 Reclaimed；保持覆盖复制全程的原一致性锁。只改善枚举额外内存，不声称整个 BackupPlan
已变为 O(1) 或解决全局预算。未改变状态机合法转换或持久编码。

## 实际验证

在独立分支正式模型采样于 01:35:43 UTC 结束后，顺序启动本链；没有并行编译干扰采样。
证据位于主线 `target/verification/adr-0387/catalog.Qs12xW/`，01:36:26～01:38:22 UTC，整链退出 0。
测试时 HEAD=`1997c9b1` 加待提交源码，完整 tracked patch、含新增文件的源码 SHA256 清单及 dirty 清单
均保存；链末复核清单未变化后提交为 `d8268777`。保留用户 `.gitignore` 改动，未纳入提交。

| 门禁 | 结果 | 覆盖/限制 |
|---|---|---|
| retention-catalog 全组件 | 32 通过，0 忽略 | 新增 28 项；六态统计、失败原子性/溢出、借用 inventory、三重分页预算、锁竞争/poison、336 组合全目录 oracle |
| Engine retention_catalog_tests | 5 通过 | WAL/checkpoint/reopen/backup 统计一致性；新增 Failed binding 复制恢复及缺失制品拒绝 |
| 真实分页 retention runtime | 1 通过，3.24 s | 真实制品 scrub/catch-up/install/reuse，无第二次 open；不以目录专用 fixture 代替 |
| 全 workspace/all-target/all-feature Clippy | 通过，`-D warnings` | 非完整 workspace 测试 |
| 固定 GCC ARM64 全目标/全特性交叉检查 | 通过 | 非原生 ARM64 执行 |
| fmt / 架构 / 正式文档 | 通过 | 73 manifests 固定 Rust 1.98.1；3000 行门禁保持 |

成功 Cargo JSON 选择的实际测试产物 SHA256：

- Catalog：`74d189a022858e4f4d11529e309de4910c948a64e69040b2e96057c866bef9d9`
- Engine：`5cbe6ce42e1781bfa3f595d83dd910a889db5b2a2df55cbc9770bc5a5961fd20`

工具链为 Rust 1.98.1、`/usr/local/gcc-14.2.0`；ARM64 使用既定
`/base-devp/rust-builder-linux-musl-14.2.0`。编译根为 tmpfs，新增备份和真实 runtime 测试数据使用
`/dev-data` 持久 ext4。共享 Virtual Disk 不是物理 HDD，组件耗时不构成性能基准。

## 未完成

Catalog 常驻历史整体父预算、可扩展 provider 工厂/runtime、公开 register/build/activate/rollback/
catch-up/reclaim/scrub/health、共享 lease 和 HTTP/SDK/MCP 管理面仍须按 ADR-0387 继续实现。
30 对目录/备份消融、当前源码完整软件组合、原生双架构/互换、物理 HDD、RSS/长稳和全产品认证未关闭；
旧 `75d95455` 完整软件通过不移记给本次实现，`production-complete` 保持 `execution_ready=false`。
