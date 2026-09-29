# Memory Feedback 与显式巩固验证记录

- 日期：2026-09-29
- 状态：核心纵向切片已实现；发布级非功能门禁保持开放
- 设计：[ADR-0330](adr/0330-durable-memory-feedback-and-consolidation.md)、[ADR-0335](adr/0335-live-agent-memory-workflow-e2e.md)
- 本地环境：Linux x86-64；Rust 1.98.1；仓库`target/`及测试数据库位于持久工作盘

## 已实现边界

`MemoryFeedbackRecord`是不可变、同租户且绑定固定目标版本的事实。目标支持Memory、Claim、Evidence和
QueryAnswer；普通与reviewed写入分别要求`memory.write`和`memory.manage`。actor subject、authority、policy
generation及security-context digest只从已鉴权principal派生，wire body没有这些可提权字段。每个
`(tenant,target,subject)`只允许一条记录，每个目标最多256条；有序目录提供exclusive cursor和有界deadline读取。

`derive_lesson`只接受至少两个同agent、当前、未删除、未过期的Episodic版本，要求独立正向反馈且拒绝任意来源上的
负向反馈，目标固定为Reflective。`reinforce_procedure`还要求Procedural来源、两个独立正向主体、reviewed正向反馈、
成功ExecutionReceipt及reviewed Evidence。内核从所有来源的有序目录读取完整feedback集合，调用方不能通过省略ID隐藏
不利记录。

consolidation proof绑定精确来源、完整feedback/receipt/evidence ID集合、目标content/text摘要、authority snapshot、
确定性policy ID/version和evaluation timestamp。proof与带`MemoryDerivation`的目标Memory由同一个Integration/WAL
operation提交；replay重新执行策略并逐字段比较proof和目标，漂移按corruption失败关闭。audit、Outbox及Memory索引
delta与同一提交一致发布。

ADR-0331把巩固改为两遍只读形状计划：第一遍不建立与feedback规模同阶的集合，scratch准入后才建立引用排序和借用
ID去重表，随后按唯一输出形状增长同一reservation。proof JSON不再落入临时`Vec`，而是直接序列化到BLAKE3 sink；
完整DurableRecord在authority prepare前精确计数并受64 MiB WAL payload上限约束。

ADR-0332进一步把恢复校验改为借用持久consolidation/Memory的输入并直接逐字段复核，不再复制content、text、source或
构造第二份完整期望record。content的规范JSON和外层proof都直接流入BLAKE3 sink；规范feedback/receipt/evidence集合仍
物化一次。ADR-0333再将该工作集接入独立replay child与process retained-memory父池，并以不同于在线WAL/record多副本
模型的精确profile计费；资源不足保持可重试backpressure，不会伪装成corruption。

公共面已同步六个HTTP/OpenAPI端点、Rust client、Python sync/async、TypeScript ESM、MCP工具和C ABI v1.6
operation 20～25。C ABI mutation从open配置的credential派生主体和权限；旧operation 1～19数值不变。

## 已执行证据

以下本地门禁已通过：

- Engine feedback测试覆盖不可变写入、同主体唯一、幂等重放、稳定分页、跨租户/错误版本拒绝、任务回执状态绑定、
  256条单目标硬上限及上限后的幂等重放、audit/Outbox、WAL重启恢复；
- Engine consolidation测试覆盖Lesson原子派生/来源证明/幂等/WAL重启/backup restore、隐藏负向反馈失败，及Procedure
  对第二主体、reviewed feedback、成功receipt、reviewed Evidence四类证明逐项少一失败；
- 直接回放oracle先接受在线构造的规范record，再逐项篡改consolidation与派生Memory的identity、tenant、source、
  feedback/receipt/evidence、snapshot、policy、proof、content/text、MVCC interval和derivation等全部持久字段；每项都在
  apply前按corruption拒绝。共享规范JSON摘要测试证明流式结果与原保留字符串摘要逐字节相同；
- 1-byte巩固子池测试证明拒绝前后Storage/WAL head、commit、audit、Outbox、Memory及幂等状态不变，reservation归零；
  提高额度重开后同key成功。256条feedback共享同一Evidence的测试证明输出只保留一个ID且计划低于8 MiB；WAL
  payload精确边界测试证明limit接受、limit+1拒绝；
- HTTP路由测试覆盖普通/reviewed权限分离、授权先于body解析、credential派生subject/authority、feedback写/查/读和
  consolidation写/读的真实Engine路径；
- `cargo test -p cognivium-ffi --all-targets`及`./scripts/check-client-abi.sh`通过：15个Rust ABI测试、25个真实dispatch、
  committed manifest、C11/C++17 header、shared/static consumer、symbol allowlist和ASan/UBSan；本地LSan未启用；
- Python门禁通过lint、strict mypy、contract tests、可复现wheel/sdist及离线安装；TypeScript门禁通过ESLint、strict
  compile、contract tests、零漏洞audit、可复现npm tarball及离线import；
- MCP library、stdio协议与offline production build门禁通过；新增工具的schema、allowlist、adapter和dispatch均进入
  回归；
- 持久工作盘上的八组production-daemon E2E通过，覆盖默认、portable CRC、Zstd/LZ4、1-byte cache、4KiB WAL
  segment和blocked Bloom组合；format 1.3门禁验证量化候选记录、页、extent、字节及零checksum failure，不依赖已淘汰的
  format 1.2目录读取指标；
- [64×256巩固计划报告](performance-reports/2026-09-29-memory-consolidation-plan-x86-64-persistent-ext4.json)
  在x86-64 production profile上覆盖16,384条feedback、524,288个Evidence引用和32个唯一Evidence：30样本wall/线程
  CPU P95分别为18.095/16.977 ms，父池计划峰值39,846,182 bytes，33次含warmup准入后used归零且无拒绝。VmHWM
  从59,720增至63,100 KiB，仅作进程级辅助观察；测试命名空间位于ext4持久工作盘，但计时路径为resident计划且physical
  read/write bytes均为0，不能声称HDD I/O认证；
- [64×256确定性回放报告](performance-reports/2026-09-29-memory-consolidation-replay-x86-64-persistent-ext4.json)
  在x86-64 production profile上完成30样本：wall P95/P99为19.727/24.285 ms，线程CPU P95/P99为
  18.749/20.432 ms；计划峰值43,765,516 bytes，33次含warmup准入后replay child和4 GiB父池均归零且无拒绝。
  报告命名空间位于`/dev/sdd1` ext4，但resident State/已解码record使physical read/write为0，只认证算法和内存所有权；
- replay精确额度成功、少1 byte可重试失败且零apply；在线提交、WAL重开和`Database::verify`的replay admission分别为
  0、1、2并始终used=0，证明在线与恢复额度隔离且capability覆盖两条重放路径；
- [完整耐久管线报告](performance-reports/2026-09-29-memory-consolidation-durable-pipeline-x86-64-persistent-ext4.json)
  通过正式API耐久建立64 source/16,384 Feedback/524,288 Evidence引用夹具，随后执行3次warmup与30次唯一提交。
  wall P95/P99为260.849/270.725 ms，线程CPU P95/P99为110.547/115.778 ms，30次physical writes为
  43,671,552 bytes；每次WAL约1.452 MiB，online child峰值51,336,331 bytes并归零；
- 同一报告执行30次完整warm/mixed重开并逐次复核33个proof/派生Memory，wall P95/P99为2.752/2.976秒，
  replay child峰值44,914,542 bytes并归零；四个WAL不确定点的专用oracle证明不完整/完整frame重开后严格收敛为
  零次/一次逻辑提交；
- Python sync/async与TypeScript通过同一production daemon分别完成普通/reviewed feedback、GET/search、
  `derive_lesson`、proof/派生Memory读取及同key幂等重放；MCP以显式写工具allowlist完成同一工作流，并在daemon
  `verify`及同目录重启后由新stdio进程读回两条feedback和派生Memory；
- OpenAPI YAML可解析，共享endpoint manifest与Python/TypeScript实现逐项对拍；新增生产Rust文件均远低于3,000行。

## 尚未关闭的硬门禁

- 10k/100k/1m feedback偏斜、64×256并发写入干扰、deadline和受控RSS/cgroup报告；完整事务已覆盖持久Virtual Disk，
  但不能代替物理HDD cold/warm与干扰证据；
- Storage publication以及WAL其余持久边界的Error/panic/process-exit矩阵，proof/Memory/audit/Outbox/index均不可出现
  半状态的进程级证明；四个WAL Error边界的Memory巩固专用收敛oracle已经覆盖；
- 指定物理HDD的cold/warm、逐提交sync、checkpoint/backup干扰与恢复I/O证据；
- 当前提交的原生x86-64和ARM64全量门禁、跨架构持久字节消费和长期soak；
- 完整启动（WAL/pack解码、Engine State和索引重开）在受控RSS/cgroup下的峰值与资源拒绝后同目录重试；
- 协同作弊检测、feedback裁决/撤销治理及法规物理擦除仍是独立需求，不能由不可变feedback本身替代。

因此需求追踪矩阵中的durable Agent memory保持`Partial`。这里的“核心已实现”只表示功能、授权、事务、恢复和公共
接口纵向闭环，不表示未执行的规模、故障、物理介质或双原生发布认证已经完成。
