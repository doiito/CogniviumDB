# ADR-0388：正式配对功能与 wall 时限双门禁

- 状态：Accepted / implemented；分支61f861ae通过专项/完整soak及质量门禁，实际模型性能未通过
- 日期：2026-10-07
- 依据：`c9f652ff` 正式 30 对完整采样的两个超 60 秒反例
- 关联：ADR-0384、ADR-0386；[完整证据](../SPARSE_FORMAL_REPEAT_VERIFICATION.md)

## 问题与目标

旧 ArmReceipt::passed 仅要求 build_elapsed_nanos 存在，所有功能正确且资源归零的
60.435/65.494 秒样本都被计作通过。launcher 只复核 summary，也无法发现此缺口。
本设计修正验收真相，不放宽原 60 秒/4 GiB，不宣称修正后数据库自然满足该时限。

## 先行合同

1. 在独立 policy 模块定义固定 build wall 上限 60,000,000,000 ns；计时仍覆盖现有整个
   build_index_generation 调用，明确不含 restore/open/source_verify/result_verify/close。
   有效证据为 0 < elapsed <= limit；缺失、零值、溢出或超过上限不通过。
2. 功能与 wall 分开判断：保留原 API 错误、六阶段和资源合同；纯时限超标不伪造 API 错误、
   不跳过已成功构建后的 result verify 和 close，更不暗示耐久提交已回滚。
   综合 passed 要求两个维度都通过。summary 分别记录功能失败和 wall 失败/无有效证据数量，
   总失败按臂计数而不是两项相加，避免重复计数。
3. 同一固定验收 policy 放入 provenance 并参与 series identity，同时放入 header/summary，
   带 acceptance contract version=2。新 launcher 要求此显式合同，不把旧报告解释为新标准通过。
   这不是数据库格式升级，也不修改旧报告；历史 v1 仅作为原始证据读取。
4. Journal 先在局部副本计算所有计数，写入并 sync 后再更新状态。超标属于普通样本失败：
   同对另一臂及后续对继续执行；失败 pair/父 bundle 保留。最终 summary all_passed=false，
   entry/launcher 非零退出，不筛掉超标样本计算 SLA。
5. Python launcher 流式、有界复核每个 arm 的原始 elapsed，拒绝 bool/float/string/缺失/零/超限；
   同时校验 header/provenance/summary 的固定 policy 和两个独立失败计数，不能只相信 all_passed。
   Rust/Python 使用相同边界 golden；不添加第三套运行时可调阈值。
6. 独立模块和测试保持每文件低于 3000 行。数据库本身的 deadline 传播、不可取消 fsync/
   已提交事务响应语义与额外发布耗时需独立后续设计；不得用验收判定修正冒充优化完成。

## 验证顺序

先添加无 sleep 的确定性反例，在旧实现证明完整功能收据超 60 秒仍被错误接受；
然后实现 policy、双维度 summary、保留失败现场及 launcher 校验。边界涵盖 None、0、
1、limit-1、limit、limit+1、u64::MAX；验证功能失败与时限失败同时存在时不覆盖原错误。

真实 Database/observer 控制 fixture 验证超标时六阶段、关闭账本归零、两臂执行、最终失败和目录保留；
这是功能控制测试，不是实际模型性能通过。launcher 用伪造成功 summary 加超标样本证明拒绝，
并保留现有截断/多帧/容量/源码制品身份门禁。专项、全 soak、strict Clippy、ARM64 交叉和静态检查后
才提交实现；新真实模型 pilot/30 对、完整软件组合和非功能认证仍须另验。

## 当前实现证据

设计efd332c2先提交，随后在隔离构建中证明旧成功收据接受60秒+1ns的反例，再实现61f861ae。
配对27项、完整soak99项/6忽略、Python9项、严格Clippy、ARM64交叉、静态与完整工具门禁通过；
见[双门禁验证](../PAIRED_WALL_ACCEPTANCE_VERIFICATION.md)。源码尚未合入主线，原正式采样性能失败仍成立。
