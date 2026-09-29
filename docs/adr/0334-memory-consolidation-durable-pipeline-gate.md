# ADR 0334：Memory 巩固完整耐久事务与恢复门禁

- 状态：Implemented Core；物理HDD cold/warm、干扰、cgroup与双原生认证保持开放
- 日期：2026-09-29
- 依赖：ADR-0031、ADR-0047、ADR-0060、ADR-0330～0333

## 问题

ADR-0331与ADR-0333分别证明了最大64×256形状的resident在线计划和确定性回放，但两个报告都明确排除了正式
`Database::consolidate_memory`事务中的DurableRecord编码、Storage prepare/publication、WAL frame写入、`sync_data`、
索引同步以及完整重开。只用component P95不能证明最大合法record能够通过64 MiB WAL门禁、完成耐久提交并在恢复后得到
相同proof，也不能观察实际写放大、sync尾延迟和恢复工作集。

## 决策

1. 新增opt-in持久盘完整管线门禁。夹具必须通过正式Evidence、Memory和Memory Feedback API写入，禁止直接修改
   `Engine::State`、伪造Storage head或使用不带sync的测试专用WAL；夹具建立时间单列，不混入提交样本。
2. 每个提交样本调用公开`consolidate_memory`，使用相同64个固定版本source、每source 256条feedback和32个共享
   Evidence引用，但使用唯一目标Memory ID与idempotency key。成功后逐项核对response、proof、派生Memory、WAL head、
   Storage head、ready状态和memory reservation归零。
3. 每个样本分别记录wall、当前线程CPU/run-delay、Linux进程逻辑调用与physical read/write bytes、WAL current bytes、
   Storage active/managed bytes以及commit-recovery I/O governor计数差值。报告至少30个production-profile样本并保存
   P50/P95/P99；任何计数不可用时写`null`，禁止以零代替。
4. 提交样本结束后关闭实例，并对同一持久目录执行至少30次完整重开。每次核对最终commit sequence、全部本轮proof及
   派生Memory；记录wall、CPU、进程I/O和replay memory峰值/释放。process父池还包含长期index等owner，验证其在verify
   前后返回同一基线而非错误要求全局为零。共享主机不执行全局drop-caches，除非有独占授权，
   因而这些样本必须标为warm/mixed cache，不能称为cold HDD。
5. WAL不确定性继续服从现有publication fence：故障前State/Storage不可出现未耐久目标；可能已形成完整耐久frame的
   failure在重开后允许收敛为已提交，同一幂等键重试必须返回同一结果。增加Memory巩固专用fault oracle，但不复制
   WAL或Storage协议。
6. 本门禁不授权`io_uring`、Direct I/O、异步fsync、压缩或新的磁盘格式。只有在同一durability policy和故障oracle下，
   物理HDD 30对A/B证明P95/P99或前台干扰有实质改善，且x86-64/ARM64结果均通过，才能改变默认I/O backend。

## 模块边界

- `memory_consolidation_pipeline_bench.rs`只负责编排公开API、采样和报告，不进入生产二进制；
- `memory_consolidation_tests.rs`承载领域专用故障/恢复oracle，并复用生产fault controller；
- WAL、Storage、resource governor、canonical codec和Engine事务实现保持唯一生产实现；
- 报告辅助数据结构按commit/reopen阶段分离，新增Rust文件继续低于3,000行。

## 验收

1. 可重启正式夹具包含64个source、16,384条feedback和524,288个Evidence引用；
2. 至少30次唯一完整提交全部成功，WAL/Storage/head一致，在线memory child每次释放，重复key为幂等回放；
3. 至少30次重开全部复核proof/派生Memory，replay child used归零且父池返回操作前基线；
4. 报告明确区分fixture、commit、reopen、verify，保存wall/CPU/P95/P99、record/file bytes、I/O、RSS和限制；
5. WAL短写/未sync/完整frame不确定性矩阵在重开及重试后只有零次或一次逻辑提交；
6. workspace、strict Clippy、fault-injection、E2E、架构/文档/3,000行门禁通过；物理HDD cold/warm、干扰、cgroup及
   原生双架构仍需各自证据，不得由持久Virtual Disk或warm page cache结果关闭。

## 当前证据

- [x86-64持久ext4完整管线报告](../performance-reports/2026-09-29-memory-consolidation-durable-pipeline-x86-64-persistent-ext4.json)
  使用正式API耐久写入32个Evidence、64个source Memory和16,384条Feedback，形成commit sequence 16,480；fixture
  用时334.675秒并观测到201,158,656 physical write bytes，未用直接State注入或deferred WAL；
- 3次warmup后30个唯一最大合法巩固全部成功。每个WAL增量1,451,642～1,451,644 bytes，wall P50/P95/P99为
  195.003/260.849/270.725 ms，当前线程CPU P50/P95/P99为97.725/110.547/115.778 ms；30次合计physical writes
  43,671,552 bytes，每次2个data和2个metadata admission，I/O failure为0；
- 在线child峰值51,336,331 bytes，33次准入后used归零且无拒绝。30次完整重开逐项复核全部proof/derivation，wall
  P50/P95/P99为2.602/2.752/2.976秒；replay child峰值44,914,542 bytes并归零。父池在verify前后返回相同长期
  owner基线；完整verify用时2.001秒；
- consolidation的Storage active/managed file bytes增量为0：该路径发布到当前memtable，逐提交耐久锚是WAL
  `sync_data`。因此报告证明Storage逻辑head与WAL head一致，但不把它描述成“每次提交都生成并fsync Storage文件”；
- 四个WAL不确定点覆盖partial header、payload written、before sync和installed。live State/Storage不提前发布；重开把
  完整frame收敛为一次提交、不完整frame收敛为零次提交，同key重试最终恰好一次；
- 报告SHA-256为`f72ab0667ae83b5005d61402fad9aa8132fc814ba07882bf7a9ddc8c3a87c182`。设备由环境报告为
  `/dev/sdd1` ext4 Virtual Disk；reopen physical read bytes为0且没有drop-caches，因此它关闭持久管线回归门禁，
  不关闭物理HDD cold-read门禁。
