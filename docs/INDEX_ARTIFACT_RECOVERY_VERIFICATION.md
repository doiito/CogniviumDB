# 目录绑定索引制品恢复验证记录

日期：2026-09-16
设计：[ADR-0209](adr/0209-catalog-bound-index-artifact-recovery.md)

## 实现边界

`engine/indexes/artifact_open.rs`把持久 generation 恢复拆成静态制品打开/校验与运行时增量追平两个阶段，并用
类型化失败携带阶段和 provider 稳定 reason code。启动与显式激活只会隔离静态制品阶段确认失败的非资源制品；
`INDEX_DELTA_LIMIT`等追平失败保留目录绑定文件、切换精确 fallback 并进入 rebuild queue。备份仍严格导出全部
带 binding 的目录记录，缺失或损坏时失败关闭，并在错误中给出 logical index 与 generation。

该模块为245行；拆分后`engine/indexes.rs`为2,060行，均低于3,000行硬门禁。

## 功能与反向安全验证

- 新增 `restart_catch_up_limit_preserves_catalog_bound_artifact_and_backup`：以
  `max_overlay_documents=1` 构建/激活、两次写入触发降级、维护生成第3代、再两次写入并重启；验证启动报告
  `INDEX_DELTA_LIMIT`、catalog generation保持3、runtime generation降为1、隔离计数为0、第3代出现在备份中，
  且该备份可恢复并精确查询最后一次写入。
- eager和paged全文制品篡改用例继续通过，证明真正静态损坏仍会隔离并精确降级。
- artifact与provider两类启动内存准入用例继续通过，证明资源压力不改变generation/quarantine目录，解除限制后可重开。
- 备份错误补充index/generation上下文但保留原稳定错误码与retryable属性。

## 集成验证

production HTTP E2E 使用仓库所在`${TEST_BLOCK_DEVICE}` ext4持久文件系统完成完整长流程。最终服务经历自愈和多次重启后，
脚本重新发布当前head备份、执行`verify-backup`、从该最终备份生成独立副本generation，再以只读角色启动、查询、
验证409写栅栏及拒绝前后WAL逐文件摘要不变，最后执行数据库verify。此前会在最终备份报
`claim-fulltext generation 5`文件缺失；修复后全链路通过。

运行前磁盘只余约16 GiB，容量准入按设计拒绝并返回`DEVICE_CAPACITY`。仅清理约60.2 GiB可再生成Cargo构建产物、
重新production构建后，在约71 GiB可用空间下通过；未降低1 GiB备份紧急余量，也未转移到tmpfs。

该设备由环境报告为虚拟块设备，不是指定物理HDD；结果证明持久ext4功能与容量合同，不作为物理HDD性能认证。

## 架构门禁状态

本地执行机只提供原生x86-64。当前变更已通过：

- `cargo test --workspace --all-features`，主库284项通过、5项按显式性能环境门禁忽略，其他workspace、进程故障与
  doc tests全部通过；
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`；
- `cargo build --profile production --all-features`；
- `check-formal-docs.sh`、`check-architecture.sh`、`cargo fmt --check`、shell语法及`git diff --check`；
- 上述持久ext4 production HTTP E2E。

ARM64必须由原生runner实际执行，交叉编译或模拟不能替代。远端账户付款/消费额度阻断若仍发生，只记录外部阻断，
不得宣称ARM64或双向制品消费通过。

实现提交`e71717610667eccdfe32d28a74cb97a87ded01dc`对应的
[GitHub Actions run 35053520296](https://github.com/doiito/CogniviumDB/actions/runs/35053520296)中，`audit`、
`quality-x86-64`和`quality-arm64`均在runner分配前结束且`steps=[]`；三个annotation明确为账户付款失败或spending
limit不足，portable consumer跳过。因此这是外部计费阻断而非产品步骤失败，ARM64状态保持Partial。
