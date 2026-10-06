# 稀疏运行配置与真实模型修复组合验收

日期：2026-10-06。状态：原合并基线两次完整workspace失败；后续修复源码完整workspace重检通过，production及后续阶段未完成，尚无全链路通过结论。
合并提交与受测产品/门禁脚本基线固定为`b436d9e2`；后续记录更新只修改文档，不修改活跃验收的源码。

## 已有证据与前提

主线产品/门禁脚本`aea9abde`的workspace、production、SDK/ABI及三组E2E已完成软件重检，
详见`IDENTITY_INTEGRATION_VERIFICATION.md`；首次SDK连接失败与重检记录均保留。
当前没有该旧基线的活跃构建/测试链，才允许合入新源码；用户未提交的`.gitignore`必须保留。

ADR-0363实现`a50536cf`已通过隔离软件门禁；后续`feat/sparse-real-model-acceptance`包含该实现，
并在先行ADR-0364/0365/0366后以`29004c0a`修复真实张量/opset、规范配置身份和不可满足查询预算。
原生x86-64真实模型专项、68项组件/集成、19项Engine/config、全workspace strict Clippy与固定GCC ARM64交叉通过。
不能把这些分支结果写成合入后完整组合门禁已通过，也不能忽略真实模型测试默认被ignored的事实。

## 合入与验证顺序

1. 合入已推送的`feat/sparse-real-model-acceptance`，同时带入ADR-0363；仅对文档历史状态冲突逐项合并，
   保留主线最新已完成与失败证据，不整份覆盖。生产代码出现冲突时重新设计/审查，不自动选择一侧。
2. 冻结合并产品源码与门禁脚本；使用Rust 1.98.1、原生GCC `/usr/local/gcc-14.2.0`，
   ARM64交叉固定`/base-devp/rust-builder-linux-musl-14.2.0`，所有测试根在持久`/dev-data`。
3. 先跑格式/架构/正式文档、strict Clippy、固定GCC交叉，以及显式真实模型验收（固定上游资产和native摘要）。
4. 同一合并源码跑workspace/all-target/all-feature（含660场业务恢复）、production构建、
   SDK合同/打包、C ABI与SDK/daemon/MCP E2E；每阶段日志分离，以最终退出码判断完成，失败保留。
5. 仅同步文档期间保持受测源码不变；需求追踪分别记录“合入”“专项通过”“组合通过”和开放非功能门禁。

## 本次合入与证据目录

`b436d9e2`已合入共用runtime和真实模型三项修复；生产代码自动合并无冲突。
两份验证/追踪文档的冲突已逐项处理，保留`aea9abde`完整软件通过、首次SDK连接失败及重检事实，
同时保留`29004c0a`真实模型分支专项证据。追踪表其余稀疏条目同步区分Engine专项和HTTP/daemon专项。
用户原有`.gitignore`两项修改未改动、未提交；无遗留unmerged文件。

新组合日志单独保存在主线`target/verification/sparse-real-model-integration/`，临时数据位于其`tmp/`持久目录。
真实模型使用既有固定资产`third_party/model-assets/sparse-real-model.QLxr1hVn`，执行时重新校验副本和原生库。
不设置跨worktree的`CARGO_TARGET_DIR`，SDK/ABI/E2E必须消费本主线`target/production`制品。
阶段按原计划依次执行并分别记录最终退出码；尚未执行、正在执行与通过必须区分。

当前`stages.log`记录格式、架构/工具链、正式文档、全workspace strict Clippy与固定GCC ARM64交叉全部退出0。
`real-model.log`真实模型专项已退出0，1项通过（53.23秒，另有编译时间），包含推理对拍、真实Engine生命周期、
tenant隔离、FullArtifact、重开追平与backup/restore。该项显式执行，不是默认ignored被跳过。
首次完整workspace已退出101：主库481通过、2失败、5忽略（396.86秒）。失败分别为
`streaming_snapshot_survives_every_compaction_publication_error_and_panic`的`QUERY_PAGE_EXPIRED`，
以及`managed_replica_installs_packages_as_one_verified_generation_and_is_idempotent`的`DeadlineExceeded`。
`workspace-test.log`保留原始输出，`stages.log`记录失败退出；后续production、SDK/ABI和三组E2E未执行。
相同源码、原始TTL/deadline的两项定向复核现已通过：compaction专项41.88秒，副本安装见`replica-install-recheck.log`。
`recheck-stages.log`记录两项均退出0，原默认并发完整workspace重检于2026-10-06 02:17:21 UTC退出101。
本次原两项均通过；主库仍为481通过/2失败/5忽略（150.98秒），新的失败是
`memory_ttl_tests::corrupt_later_target_is_rejected_before_wal_append`（第563行）和
`memory_ttl_tests::ttl_reaper_pages_in_stable_order_is_tenant_scoped_and_recovers`（第42行）。
两者在创建Working Memory时收到`INVALID_RESOURCE: working memory expiry must be in the future`；
需检查夹具的实时钟/expiry前提，不把它归为已证明的稀疏实现回归或无害噪声。
验证链已经终结，不再标记运行中；production、SDK/ABI和三组E2E未执行。
新阶段保留独立`workspace-recheck.log`，不覆盖首次失败，不把定向通过替代完整组合通过。
尚未证明根因；不能直接断言是模型修复回归或仅环境噪声，不能放宽期限、删除断言或跳过故障矩阵。
本机原生进程/loopback验收使用相同固定工具链和持久临时目录，没有切换云服务器、tmpfs或放宽门槛。

后续真实模型HTTP/daemon专项按ADR-0367在独立`feat/sparse-real-model-http`分支先设计再实现；
该分支不混入本次冻结源码。实现`a6fcb8bd`的本机test/debug-profile HTTP功能专项、Engine/HTTP顺序脚本、
7项配置进程回归、全workspace strict Clippy、固定GCC ARM64交叉及最终格式/架构/正式文档均已通过。
分支证据见其`REAL_SPARSE_MODEL_HTTP_VERIFICATION.md`；不计作本主线组合结果，也不替代production-profile、物理介质或原生ARM64门禁。

本组合不包含真实模型HTTP专项、原生ARM64运行、中英文领域质量、native RSS/吞吐/P99、
物理HDD、长期性能/故障、原生调用取消、第八槽、完整retention及production profile；这些工作不因合并关闭。

## 后续修复验收

ADR-0369先以`01b82e44`设计，再以`133511fb`修复TTL功能测试的业务时钟前提。
新日志和门禁见`MEMORY_TTL_TEST_CLOCK_VERIFICATION.md`；本文件保留`b436d9e2`两次失败，
不修改产品期限或将新源码结果回填为旧源码通过。新链的时钟2项与TTL完整11项已通过；
完整workspace于02:47:04 UTC因六项HTTP合同测试的本地监听权限拒绝退出101，未进入其合同断言。
原日志保留，取得沙箱外执行权限后HTTP合同六项通过；完整重检于02:58:33 UTC在推理池30 ms队列观察测试失败。
该夹具前提按ADR-0370先设计再修复；完整组合尚未通过，后续production/SDK/ABI/E2E未执行。

最新修复源码`0d7b6c4e`在保留所有失败日志后，于06:28:24 UTC完成默认并发、原期限的完整workspace重检，
最终退出0，包含主库486项及660-case恢复矩阵13项；见`SESSION_POOL_TEST_VERIFICATION.md`及
`target/verification/adr-0370/recheck-stages.log`。同一源码production构建（57分35秒）、五语言SDK、C ABI与三组E2E
随后全部通过，整链于07:32:20 UTC退出0；后续合入第八槽后的组合及新发现的原生推理遥测边界必须另行验证。
这个通过属于新修复源码，不改变`b436d9e2`和`133511fb`的历史失败，也不关闭第八槽/物理/双原生长稳门禁。
