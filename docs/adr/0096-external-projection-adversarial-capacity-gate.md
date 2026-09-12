# ADR-0096：External Projection偏斜与并发容量门禁

- 状态：Accepted；验证入口与smoke完成，clean-tree默认规模证据待生成
- 日期：2026-09-13
- 关联：ADR-0031、ADR-0048、ADR-0083、ADR-0093、ADR-0095

## 目标

ADR-0095的1m短文本证明计划能收紧且不改变输出，但不能覆盖Analyzer展开的极端形状，也不能证明同一设备上多个构建的workspace预留确实重叠。容量上界是正确性合同，不以30样本延迟统计替代；本门禁使用少量确定性大样本验证数学边界与并发账本，延迟分布仍留给物理HDD专项门禁。

## 偏斜矩阵

production-profile、持久`/dev-data`根目录下，每个case使用新namespace、Provider、Runtime和Store，shape pass不计入build时间：

- `hot_positions`：每文档重复同一Latin term，最大化单posting positions与varint部分，term目录基数极低；
- `unique_terms`：每文档携带确定性唯一Latin term集合，放大主run记录、目录条目和目录final；
- `multilingual_long`：连续CJK unigram/bigram、Latin大小写/连字符和分隔符组合，覆盖UTF-8 term字节及lowercase扩展；
- `delete_noop`：唯一ResourceID的Delete与Noop混合，证明无最终文档时Projection、空目录、receipt和三final仍一致。

每个case断言Projection绑定、实际主展开不越界、plan scratch/final/workspace覆盖Store事实、三final可verify、scratch写删守恒、Runtime/query/capacity归零。可查询case执行命中、缺失和phrase oracle；Delete/Noop返回空结果。报告保存Projection、旧输入估算/最终证明计划、receipt、workspace、artifact、构建/open/query、CRC/codec和process I/O。

## 同设备并发门禁

两个独立Store namespace共享同一个`DeviceIoGovernor`和设备identity。包装source在首次`next`处等待双线程barrier；因为Store必须在调用builder前取得容量permit，到达barrier即证明两个任务已同时完成准入。两任务使用不同generation与路径，均完成发布、verify并释放资源。

门禁要求设备`peak_reserved_bytes`至少为两个任务各自`maximum_workspace_bytes + Manifest envelope`之和，最终`reserved_bytes == 0`、`admissions == 2`、零rejection。若可用空间不足以同时接纳，测试应在启动线程前根据同一快照明确跳过证据生成或失败，不允许barrier死锁；认证环境必须提供足够空间，不能把跳过计为通过。

## 规模与裁决

默认每个偏斜case 20,000文档，并发case每侧10,000文档；环境变量可调，但低于默认只标记`smoke-only`。报告要求clean tree（仅允许用户自有`.gitignore`修改）、新文件路径、非tmpfs。该矩阵不是吞吐SLA，不根据单样本时间启用压缩、SIMD、`io_uring`或Direct I/O。

偏斜计划必须覆盖实际值；计划/实际workspace比大于10并不直接失败，因为本门禁优先证明安全，但必须记录为下一轮计划精度优化项。任何输出/查询/CRC差异、资源泄漏、并发峰值未重叠或source摘要不一致均失败。

## 架构门禁

x86-64和ARM64执行相同输入生成器、checked算术、Projection摘要、三文件和查询摘要。固定字节摘要在两架构必须一致；时间和process I/O分架构报告，不要求纳秒相等。当前远端runner因账户付款/额度在step前阻断时，结果记为基础设施未执行，不能降级为通过。

## 实施记录

- 新增独立集成门禁`external_projection_adversarial`，四类输入均使用Provider profiler生成绑定Projection，记录旧输入估算/最终证明计划、实际workspace、artifact、receipt、查询摘要、CRC内核、Runtime/query/capacity账本。正式源文件670行，未突破3,000行门禁。
- 并发门禁不依赖sleep推测：两个构建共享同一`DeviceIoGovernor`，source首次读取前分别发出ready并等待释放；两个ready同时出现即证明Store已同时持有两份容量permit。200文档/100并发侧的`/dev-data` smoke观测到所需重叠与峰值均为110,132,520 B，2次准入、0次拒绝、最终预留为0。
- smoke发现短规模`multilingual_long`的profile生命周期证明可能比旧输入膨胀式估算更大。旧估算的workspace较小不代表其逐阶段硬帽安全；默认规模首次运行进一步证明按workspace择小会令`maximum_runs`低于真实展开量。裁决修正为存在有效Projection时始终采用profile证明，无Projection时才兼容旧估算；新增非ignored回归测试固定“安全证明优先于较小启发式数字”的合同。
- 默认规模第二次运行越过构建后，被查询共享内存门禁拒绝：20,000个命中文档的posting上界不能由原256 MiB测试池接纳。测试资源池改为2 GiB，并显式要求查询有准入、零拒绝且结束归零；不放宽Provider的查询内存估算或运行时拒绝合同。
- 提交`96b156f`对应的最新远端x86-64、ARM64与audit任务均在执行step前被账户付款/额度阻断，不能作为任一架构的通过证据；本地x86-64 strict Clippy、单元/集成编译、架构与正式文档门禁已通过。
