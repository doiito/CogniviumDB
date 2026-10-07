# 索引维护状态与代际激活验证

日期：2026-10-06。状态：Partial / implemented; regression gates running。
先行设计ADR-0376提交`33edc9ec`及epoch细化`cbc37e0c`，实现`7c3fc6c9`。
仅独立分支实现，未合入主线；不修改数据库格式、查询预算或完整profile的execution_ready。

## 实证与修复

周期worker扩展`17fb9063`的完整soak首次为58通过/7失败/2忽略（334.32秒）。
七个失败均在第二次analytics刷新后：generation 3、head 191正确，但旧代commit 98的维护标记仍存在。
独立第8窗口复现相同错误，未修改健康、水位或head断言。

新增三个真实Engine回归在旧实现全部失败：resident/paged显式替换后仍RebuildPending，
以及已失效Ready代激活后被误报Healthy。日志保留于
`target/verification/adr-0373/periodic/activation-before.log`。
初步修复后图分析6项通过（3.96秒），含自动维护及首次失效trigger原回归；该阶段尚未加入epoch，
不能替代最终`7c3fc6c9`的软件验收。

最终实现把维护状态独立到136行`indexes/rebuild_state.rs`，Engine主文件仅新增generation/epoch字段。
显式激活/回滚在现有commit gate内验证durable descriptor和精确runtime水位，安装后按真实stale状态更新队列。
自动维护不再成功后锁外无条件remove；失败票据绑定generation、trigger、attempt和durable epoch，
相同任务重复同步保留Rebuilding，回滚同代ABA由不同epoch拒绝。没有额外全库hash或模型调用。

## 当前验证

- 架构/工具链检查通过：Rust 1.98.1、73份manifest及CI/Docker固定；源码大小与依赖方向通过。
- 最终实现的主库完整默认并发回归首次489通过/1失败/5忽略（116.56秒）：
  唯一失败为既有DeviceIo测试把长TMPDIR完整路径当作DeviceIdentity，超过128字节合法上限。
  `library-after.log`保留。未改变生产身份上限；改用同一持久盘较短的
  `/dev-data/ai-test/project_report/td_agent/validation-tmp`后，该测试独立通过，完整主库重检490通过/0失败/5忽略
  （157.08秒），同一all-features test binary默认并发，日志`adr-0376/library-persistent-recheck.log`。
  该测试夹具对长路径的依赖仍需独立治理；这是主库单元回归，不是完整workspace或生产性能认证。
- `target/verification/adr-0376/`固定source为`7c3fc6c9`，初始dirty仅保留已有`:memory:.ses`。
  完整soak最终63通过/2失败/2忽略（383.86秒），11:07:46 UTC退出101，后续真实模型/Clippy/交叉未执行。
  两处夹具问题分别为Memory temporal仍断言旧base 634（独立新账本为658−6=652），以及新前缀夹具
  跳过retrieval的immutable vector base读取证明直接运行GraphRAG。`722add46`只修正测试：精确base改为652，
  恢复完整生产查询顺序；不放宽vector累计物理读取或精确head断言。两项专项通过（46.56秒），
  包含bootstrap及三次不同刷新合计12个提交前缀和29窗口Memory temporal恢复。
- 新源码`722add46`的完整soak→65窗口真实模型→严格Clippy→固定GCC ARM64交叉→静态门禁链
  于11:09:41 UTC启动，日志独立保存于`adr-0376/recheck/`，原失败日志未覆盖。
  终态以该目录stages.log为准，未结束不标通过。启动dirty记录含文档续更、保留文件及测试import的
  rustfmt换行；逐字符去除空白（含换行）后核对一致，随后单独记录入库，运行期间代码内容未改变。
  隐私环境固定ORT_DISABLE_TELEMETRY=1，TMPDIR仍在/dev-data持久盘。
- 新链完整soak最终65通过/0失败/2忽略（214.84秒），11:13:26 UTC退出0；随后真实模型65窗口
  7.08秒失败，整链11:13:33 UTC退出101，Clippy/交叉/静态后续未执行。错误为immutable vector base身份/物理扫描
  强证明失败；固定pipeline/native身份匹配，现场`.tmpRetIs5`保留。按ADR-0373追加的先行诊断计划增强有界上下文，
  该失败不撤销已通过的主库/soak专项，也不能被它们抵消；双轮真实模型仍开放。
- 按先行诊断计划提交`b1401d52`后，原固定模型/68-event计划再次失败（6.26秒）：第8窗口head 191，
  expected/trace/runtime generation均为2，anchor精确向量命中为true、未截断、8条结果；
  但degradation_count=1，向量budget_aborts从0到1，quantized_queries/code_records/pages/bytes均仍为0。
  因此下一步检查扩大计划后的向量查询准入，而不是更换模型、修改身份或降低物理扫描证明。
  `.tmpbRdGt0`现场与`real-65-diagnostic.log`保留；尚未确定具体是哪一项预算，不能只凭该计数宣称根因已修复。
- 两轮真实模型测试保留32/33窗口head 752/772与首轮重开/backup restore，再扩展至64/65窗口
  head 1501/1521；六个稀疏提交前缀及十二个新增周期前缀具备独立预期，父预算仍4 GiB。

## 开放门禁

完整workspace/production/SDK/ABI/E2E、非默认周期运行时矩阵、并发自动维护故障矩阵及性能重验仍开放。
交叉编译不代替原生ARM64，持久Virtual Disk不代替物理HDD，功能不代替24h/7d/30d长稳或安全认证。
主线`75d95455`的独立验收成绩不移记本分支，不能提前开启完整profile。
