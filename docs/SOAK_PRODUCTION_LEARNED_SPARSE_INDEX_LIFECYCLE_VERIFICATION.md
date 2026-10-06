# Production Complete learned-sparse 第八槽验证

日期：2026-10-06。状态：末态清单增强后的真实模型33窗口、完整普通回归及持久投影容量门禁通过；尚未合入主线。
设计ADR-0368（`e80ea4b3`），实现`43d5122d`，严格样式修正`53151d7a`。

## 实现范围

复用既有八槽注册表和三提交执行器；worker传递同一不可变RuntimeConfig，提交前验证plan digest。
第八槽借用已验证配置文档的规范provider配置，不再次读取模型或增加默认预算。
活动稀疏generation逐值核对runtime/catalog配置，绑定含pipeline digest的模型身份；
独立查询oracle要求strict、准确generation/head/watermark、真实learned_sparse通道、租户一致，
以及单次推理acquisition和session归还。基座查询与恢复回调复用该证明。
响应摘要按独立domain绑定稀疏trace；不含稀疏的既有Core摘要不变。

真实模型测试复用固定离线资产，在正式soak RuntimeConfig默认4 GiB父配额下执行33窗口，
计划验证32/33窗口head 728/748、base 725、原七槽、即时重放、旧/新增量witness、重开、
verified backup seed以及三个已提交前缀。使用显式ignored入口，普通测试跳过不算通过。
缺失绑定、runtime/plan漂移及伪造trace/通道/租户/推理计数有负例；所有新增文件低于3,000行。

## 执行证据

日志根`target/verification/adr-0368/`，数据位于其持久`tmp/`。使用固定Rust 1.98.1/GCC 14.2.0；
共享编译缓存为`CogniviumDB-sparse-runtime-config/target`，该缓存没有其他同时写入的构建链。
主线使用其独立target，主线结果不能移记本分支。

- `stages.log`：格式、架构/工具链和正式文档通过；首次strict Clippy因测试Guard可折叠if而退出101。
- `clippy-recheck.log`：修正样式后全workspace/all-target/all-feature严格Clippy通过，23.32秒。
- `soak-unit.log`：包含原七槽/21前缀的默认并发soak回归于02:49:55 UTC退出0，43通过、2忽略，执行1479.82秒；被忽略的真实模型/性能项不计通过。
- `real-model.log`：首次Engine专项通过（51.69秒），HTTP在选择loopback端口时被沙箱拒绝，链于02:55:05 UTC退出101，尚未执行33窗口。失败现场`tmp/.tmpcGhOsU`保留。
- `permission-real-model.log`：取得沙箱外执行权限后同源码重检，Engine/HTTP专项分别通过（13.47/13.55秒）。33窗口专项4.88秒后在索引执行处返回`INDEX_MEMORY: index provider memory budget exhausted`，整链于03:04:06 UTC退出101。失败现场`tmp/.tmpxW9icN`保留，不能计为第八槽通过或忽略默认4 GiB预算约束。
- 两轮退出均有各自阶段日志，后续固定GCC ARM64交叉和最终格式/架构/文档重检未执行；下一步先定位确切索引/内存所有者及预算组合，再设计修复。

## 开放门禁

ADR-0371（设计`250e2ef8`、实现`1037e4c4`）的[归并准入验证](FULLTEXT_MERGE_ADMISSION_VERIFICATION.md)
进一步用真实模型在第4窗口head 88定位父池拒绝，并实现按run上界同时收紧归并执行宽度与预留。
普通/profiled两个原失败回归及62项组件通过，真实Engine/HTTP通过；33窗口越过内存反例后在图通道断言失败。
ADR-0372已按先行设计实现[完整集合饱和证明](SATURATED_GRAPH_PROOF_VERIFICATION.md)，真实Database 4项及严格Clippy通过；
固定GCC ARM64交叉重检通过（1分21秒，不是原生执行）；实现`4494515e`的真实模型33窗口显式专项通过（192.26秒），
head 728/748、基座/增量、整窗重放与重开/backup restore摘要、三个提交前缀收敛全部通过。
`4494515e`完整soak/all-features默认并发回归已退出0：47通过/0失败/2忽略（219.74秒）；production-profile持久投影仍须独立验收。
先行设计`3f154409`后的独立八槽末态检查以`5881d204`实现，真实目录/收据负例等2项通过（0.51秒）；
增强后的完整33窗口已显式通过（185.69秒），末态/重开/backup restore/三个前缀独立检查均通过；
格式/架构/正式文档、严格Clippy和固定GCC ARM64交叉通过；新源码完整普通回归49通过/0失败/2忽略（193.22秒）。
production-profile默认四类20k及双10k并发持久投影1项通过（47.54秒），预留最终归零；
报告`adr-0372/projection.juvIZhU3/report.json`保留source_dirty=true，只证明共享虚拟盘容量，不是RSS、尾延迟或HDD认证。
4 GiB父预算、3 GiB模型预留和原始八槽覆盖没有改变。

第八槽真实模型功能专项已通过，但尚未完成合入后的软件验收；完整profile仍为execution_ready=false。稀疏专属读取收据尚未公开，
推理计数和FullArtifact不是物理读证明；领域质量、production-profile、native RSS/吞吐/P99、
原生调用取消、独立故障矩阵、原生ARM64互换、物理HDD与长稳仍开放。
主线当前`0d7b6c4e`会话池修复完整回归另行追踪；本分支不覆盖主线历史失败，也不包含该修复源码。
