# ADR-0425：统一治理的隔离字节清单，移除旧树遍历回退

- 日期：2026-10-09
- 状态：Accepted / 统一扫描及专项已完成；完整生产认证待完成
- 基线：c5c288bc；ADR-0412/0415/0417/0424

## 问题与完整目标

普通 ArtifactStore::quarantine 的 claim.deadline=None 时，当前路径在 rename
和双父 sync 后调用 checked_tree_bytes：遍历嵌套目录、分配 Vec<PathBuf>，
原始 read_dir/stat 未进入 captured governor，还将任意错误吞为 moved_bytes=0。
有 deadline 的绑定 claim 已使用隔离前的有界 flat inventory；两者结果和
治理边界不一致。完整生产目标要求所有隔离路径不逃逸 I/O/资源域，而不是
只证明新 SPI 有界。此次解决旧 fallback，不宣称完整 Retention 已完成。

## 计划与细节设计

1. 先提交本文；随后复用 quarantine_inventory，不另建算法或新账户。
2. inventory 接受原 Option<Deadline>，普通及绑定隔离均在 rename 前调用。
   None 沿用现有每次 I/O 准入策略；Some 保留原绝对期限，不放宽、刷新或
   为兼容创造新 scope。captured governor/context/parent fee 保持原 claim。
3. 保留最多64项一批、最多 MAX_ARTIFACT_FILES+1 项目录成员的旧精确边界，
   包括 Manifest；相应计量合同不变。扫描只计 regular file metadata，
   不读 payload，不遍历子目录、不跟随符号链接、不分配随成员数增长的表。
4. nested/symlink/special、超上限、字节溢出返回0（未认证，不代表空目录）；
   原 io/admission/sealed/deadline 错误必须返回，发生在 rename 前，不能
   改写为隔离成功。正常 flat generation 返回精确 metadata 字节和。
5. rename/no-replace、独占 claim、namespace 身份和双父屏障不改变；
   去掉唯一旧调用及 checked_tree_bytes 实现。故障后重试与部分耐久债务
   仍由原恢复机制负责，不能把此次扫描当成新的持久收据或 grace 合同。
6. 新测试单独放 quarantine_inventory/tests.rs，源文件均不超过3000行。

不增加 public wire 字段或持久格式。moved_bytes 原语义已有未认证0，不能用
它作为 certified empty 或完成 purge 依据；后续 typed receipt 可独立设计。
普通无 deadline API 仍不是端到端 deadline 承诺，本改动不偷换默认期限语义。

## 验证与证据失效范围

生产影响仅 Local quarantine 与共用 inventory；消费者为普通/绑定隔离、
prepared claim 和 Engine 回收，非 sweep 删除算法。L1 新增 ordinary flat
精确字节/元数据收费、nested/symlink 未认证且保留内容、原账户 cap 拒绝前
零 rename及资源归零；直接 inventory 对过期/sealed/overflow 边界按可执行
合同补测。L2 原 quarantine age/lease、prepared/claim 精确 cap 与双父恢复，
及实际 Engine 回收/债务消费者；不重跑无关后台2048目录、全CLI/SDK矩阵。
收敛后 Local/root strict、格式/架构/正式文档及原 cross。组合L3/N仍待验。

先用原失败反例证明旧路径漏计，再改生产代码，反例及必要消费者通过才记
专项完成。不重复未受影响80项，也不以窄范围成功关闭原1ms/Retired根因。
runner 使用独立证据根与持久TMPDIR、原工具链/jobs2/8GiB容量保护；容量不足
时不启动编译、不降低下限。只对已确认terminal的自有历史程序副本压缩归档，
保留原SHA与完整无损恢复，测试数据/日志/用户改动不删除。

## 实际落地

1e1d9a57旧路径计量反例24!=26真实失败；2a71fc9f统一rename前扫描并删除
旧树遍历，d6d806a5只修精确拒绝夹具。新增5/相关48项分阶段取得有效结果，
最终runner于2026-10-08 23:55:07 UTC退出0；两种strict/static/原cross通过。
证据和所有失败见[专项记录](../QUARANTINE_INVENTORY_VERIFICATION.md)。
没有全产品L3/N，不关闭原间歇性根因或其他历史父费/公开控制目标。
