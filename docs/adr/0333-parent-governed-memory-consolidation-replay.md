# ADR 0333：父级统辖的 Memory 巩固恢复工作集

- 状态：Implemented Core；完整启动cgroup、物理HDD与双原生认证保持开放
- 日期：2026-09-29
- 依赖：ADR-0111、ADR-0112、ADR-0331、ADR-0332

## 问题

ADR-0332消除了恢复request、第二份完整期望record以及content/proof规范JSON大buffer，但确定性策略核仍需在每条巩固
回放时建立feedback引用表、Evidence/Receipt去重表和一份规范ID输出。这些分配使用fallible allocation，却没有在分配前
进入process retained-memory父池；最大64×256输入下，恢复可绕过全进程硬上限。直接复用在线512 MiB子池也不正确：
运维人员可能为了在线负载保护调低该额度，已经耐久提交的合法记录不能因此永久无法重启。

## 决策

1. Database从process retained-memory父池派生独立的`memory-consolidation-replay` capability。child上限等于父池上限，
   但不预留整池；每条记录只按实际计划临时reservation并在验证结束释放。它不受在线巩固额度影响，同时与WAL frame、
   recovery proof、codec和State真实竞争同一父池。
2. 两遍策略核新增显式`online`/`replay`内存profile。第一遍共同计算feedback、Evidence/Receipt引用和JSON形状；scratch
   准入后才建立HashSet。唯一输出数已知后，online继续使用包含record clone与WAL上界的保守模型；replay只计一次规范
   ID输出、容器slot、字符串字节、规范JSON遍历scratch和固定envelope，不虚构第二份record或WAL buffer。
3. replay profile所有乘加必须checked，`try_reserve`失败和父池竞争分别以可重试
   `MEMORY_CONSOLIDATION_REPLAY_MEMORY`返回。恢复层只把策略/字段不一致改写为corruption，禁止把资源不足伪装成磁盘损坏。
4. WAL pack、WAL tail、`Database::verify`三条重放路径必须显式注入同一capability；普通在线apply保留在已持有的在线
   operation reservation内，不重复从replay child准入。
5. metrics独立公开replay child的used/peak/limit、admission/rejection及last/max required。成功/字段损坏/资源拒绝后
   `used`都必须归零；在线巩固不得改变replay计数。

## 模块边界

- `memory_consolidation_plan.rs`负责profile相关的checked字节模型，不持有全局资源；
- `memory_consolidation_memory.rs`提供可复用的父池capability/admission和角色化稳定错误，不了解领域策略；
- `memory_consolidation_replay.rs`负责错误分类和字段复核；
- `persistence.rs`只提供带可选replay capability的apply编排；`recovery/proof.rs`和`recovery.rs`必须显式传入；
- 新生产Rust文件继续低于3,000行。

## 验收

1. 同一最大形状在replay计划的精确额度成功、少1 byte时在任何State apply前按可重试backpressure失败，reservation归零；
2. Lesson/Procedure的pack、WAL tail、restart、backup restore和`Database::verify`继续确定通过；字段篡改仍为corruption；
3. 重开后的replay admission大于零、used为零；在线提交只增加online指标，不增加replay指标；
4. 64×256 replay在production profile、持久非tmpfs命名空间执行至少30样本，报告wall/线程CPU P95/P99、计划峰值、
   process RSS和I/O；resident数据的physical I/O为零时不得宣称HDD认证；
5. workspace/all-target/all-feature、strict Clippy、fault-injection、E2E、x86-64/ARM64编译、文档中立性和3,000行门禁通过；
6. Engine State本体、JSON解码对象、物理HDD cold/warm、cgroup/RSS、10k/100k/1m历史和原生双架构实测继续作为独立
   发布硬门禁，不能由本capability外推为全恢复内存完成。

## 当前证据

- replay工作集精确额度成功、少1 byte返回可重试`MEMORY_CONSOLIDATION_REPLAY_MEMORY`，父/子used均归零；字段篡改
  仍返回corruption；
- 在线提交后replay admission为0；WAL重开后为1，`Database::verify`后为2，三处used都为0；既有backup restore通过；
- [x86-64持久ext4报告](../performance-reports/2026-09-29-memory-consolidation-replay-x86-64-persistent-ext4.json)
  在production profile覆盖64×256=16,384条feedback、524,288个Evidence引用和32个唯一Evidence。30样本wall P95/P99
  为19.727/24.285 ms，当前线程CPU P95/P99为18.749/20.432 ms；计划峰值43,765,516 bytes，33次含warmup准入后
  replay child和4 GiB父池均归零，零拒绝；
- 报告路径位于`/dev/sdd1` ext4而非tmpfs，但计时对象为resident State和已解码record，physical read/write bytes均为0，
  因此只证明算法CPU和父池所有权，不是物理HDD恢复认证。SHA-256为
  `2f0d1805c8240cf07e7f2e90468ff16c55eb51e50217beb32eae21421fe8a5c2`。
