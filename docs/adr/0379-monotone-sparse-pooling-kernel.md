# ADR 0379：单调变换后移的稀疏池化内核

- 状态：Partial / implemented; numeric and CPU checks passed; real-model gates pending
- 日期：2026-10-06
- 关联：ADR-0378；可复用数值内核、原生双架构及模型质量门禁

## 证据与目标

9bac3905的有界批源通过12项投影、20项runtime及严格Clippy，但固定快照仍在60.679秒失败。
源取数累计60.558秒，完成232/256条，模型session获取从旧238次变为30次；不能声称批量化已提升吞吐。
父池峰值3,508,396,069 B未超过4 GiB，无session排队拒绝；不提高期限、额度或线程数。
这只定位到源路径，不等于已经测得纯模型或后处理占比。

当前共享Rust后处理在每个有效token、每个词汇上调用log1p，即使logit非正也调用log1p(0)。
对有限实数及二值mask，log1p(relu(x))单调，故可先求每个词汇的非负最大logit，最后只对
正最大值调用一次log1p。昂贵函数次数从active_tokens×vocabulary降为non_zero，
扫描复杂度与内存仍为O(tokens×vocabulary)、O(vocabulary + non_zero)。

## 模块与严格语义

保持现有独立learned-sparse-model后处理入口及plan/memory/SPI不变，不侵入Engine、索引格式或模型identity。
行主序顺序读取；masked行同样拒绝所有NaN/Inf，不能跳过损坏校验。池初始化+0，只以严格大于更新；
全masked、非正值和signed zero不产生条目。所有logit和mask合法后，先检查non_zero与工作预算，
再生成按term ID严格升序的条目。每行与有界输出块检查原deadline，失败不返回部分结果。
不增加池化缓存或复制logits，不增加模型线程。使用安全可移植Rust，不默认引入特定ISA依赖。
显式SIMD可作为后续kernel扩展，但必须用同一oracle、CPU消融和双原生证据决定，不能凭指令集名称宣称收益。

## 验证顺序

1. 保留测试专用旧逐元素变换oracle，补充有限随机bit模式、极值/subnormal/±0、mask、长度与预算反例。
   相同平台新旧条目/权重逐bit比较；固定f64参考与真实模型现有2e-4容差不放宽。
2. 在原实现先执行显式优化profile CPU A/B夹具，再切换产品内核并复测。
   1/16/128 tokens、30,522词、正负混合/稀疏/全masked等输入，交替次序多样本；
   报告每样本耗时、shape、源码和构建profile。CPU内存样本不冒充真实模型、RSS或HDD性能。
3. 真实模型单条/不等长batch/raw-logit oracle及Engine生命周期；同一固定备份60秒/4 GiB复测；
   仍须完成原65窗口、六个稀疏提交前缀、第二轮重开与backup restore。
4. 全工作区严格Clippy、主库/soak、ARM64交叉和静态门禁；后续完整组合及双原生/物理介质/长稳独立验收。

若真实模型总时间未改善，保留失败数据并继续测量源内tokenize/native/postprocess阶段，
不从数学复杂度推定整体验收通过，也不把test/debug通过当作production-profile SLA。
