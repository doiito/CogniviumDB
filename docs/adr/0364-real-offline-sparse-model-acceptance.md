# ADR-0364：真实离线稀疏模型验收路径

日期：2026-10-06。状态：Accepted；先设计后实现，原生x86-64隔离真实模型功能验收通过，合并及非功能门禁开放。
证据与三次真实反例见[验证记录](../REAL_SPARSE_MODEL_VERIFICATION.md)。
关联：ADR-0279、0286、0293、0362、0363。隔离分支继承0363，不修改正在组合验收的主线源码。

## 需求与边界

现有Engine代际/增量/检索回归使用可控producer；配置负例只证明准入，不能证明真实模型可执行。
第八槽必须基于可重现的真实模型和原生运行库，而不是通过mock、占位摘要或固定返回向量启用。
本项建立真实资产→完整pipeline身份→Rust推理→公开Engine生命周期的验收路径。
生产运行继续离线，不引入Python、远程推理、隐式下载或未经审核的模型缓存。

## 模块化实施

1. 专用测试资产锁文件记录不可变来源revision、各成员长度/校验值、两架构原生CPU库发布摘要及许可证来源。
   下载是显式测试准备操作，与运行/开库路径分离；资产保存在持久third_party目录，不入Git，不放/tmp。
   大模型以官方SHA-256校验，小配置以该固定Git提交的blob身份校验；保留来源证据，不从下载结果反推可信摘要。
2. 专用Rust测试support流式计算BLAKE3并构造六角色schema 2 manifest，调用既有with_pipeline_digest和
   open_verified_bundle；不复制pipeline算法或修改现有bundle reader来自动修复身份。manifest在测试私有目录显式创建，
   原始下载资产保持不变。完整文件hash与新pipeline构造仅属于部署/fixture准备，不进入逐查询热路径。
3. 外部模型测试显式opt-in，默认测试不访问网络、不扫描用户路径、不加载native库。明确指定资产目录与native库，
   缺失/错误资产、非本机架构、摘要不符必须失败，不能打印skip后当作真实门禁通过。临时库/备份使用持久测试根。
4. 推理组件测试验证真实非零输出、规范token ordinal、单条与不等长batch、Query/Document、session归还、预算/期限拒绝。
   独立原始logits→safe Rust后处理oracle覆盖padding语义及所有输出权重，比较定义预先固定数值容差；
   如只能证明同一后端内部一致性，必须明确标注，不能称独立模型金标或中文质量验收。
5. Engine测试从已验证模型构造既有runtime配置，复用公共代际API执行真实文档ingest/build/activate/query、
   后续增量/变更/删除、重开/追平、FullArtifact、backup/restore。结果以独立稀疏dot-product oracle或明确文本witness校验，
   不能仅断言nonempty；保持BM25/dense/graph独立，不把稀疏通道接线当作四通道质量结论。
6. 测试support、资产身份、推理oracle、Engine生命周期各自分文件，每文件小于3,000行。优先复用既有API和fixtures。
   发现真实运行缺陷时先补充具体设计与确定性反例，再改生产代码，不静默放宽张量、词表、预算、deadline或得分断言。

## 验收与性能解释

记录受测源码、固定Rust/GCC、模型pipeline/native身份、实际架构和持久根。先资产准入与真实推理专项，
再Engine生命周期、受影响单元回归、strict Clippy/架构/正式文档和固定GCC ARM64交叉；合并后重跑全workspace/production/SDK/E2E。
可记录单次wall/RSS作为诊断，不把共享主机、warm-cache或声明内存配额计作原生分配/RSS、吞吐、P99或物理HDD认证。
单模型功能通过不关闭领域/中文质量、双原生对拍、故障矩阵、长稳、原生调用取消、真实内存硬上限或第八槽轮转。
第八槽和Production Complete完整profile须在后续实际接入、全部功能及相应门禁通过后才能启用。
