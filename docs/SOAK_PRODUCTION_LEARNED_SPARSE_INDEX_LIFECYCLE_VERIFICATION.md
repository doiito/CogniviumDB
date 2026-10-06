# Production Complete learned-sparse 第八槽验证

日期：2026-10-06。状态：实现已提交；软件/真实模型验收进行中，尚未合入主线。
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
- `soak-unit.log`：包含原七槽/21前缀的默认并发soak回归正在执行，尚无最终退出码。
- 后续顺序是显式Engine/HTTP/第八槽真实模型脚本、固定GCC ARM64交叉和最终格式/架构/文档重检。

## 开放门禁

尚未声明第八槽专项通过；完整profile仍为execution_ready=false。稀疏专属读取收据尚未公开，
推理计数和FullArtifact不是物理读证明；领域质量、production-profile、native RSS/吞吐/P99、
原生调用取消、独立故障矩阵、原生ARM64互换、物理HDD与长稳仍开放。
主线`b436d9e2`两次完整回归失败及TTL修复新链另行追踪；本分支不覆盖那些失败。
