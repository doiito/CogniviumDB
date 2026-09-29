# Memory Feedback 与显式巩固验证记录

- 日期：2026-09-29
- 状态：核心纵向切片已实现；发布级非功能门禁保持开放
- 设计：[ADR-0330](adr/0330-durable-memory-feedback-and-consolidation.md)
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

公共面已同步六个HTTP/OpenAPI端点、Rust client、Python sync/async、TypeScript ESM、MCP工具和C ABI v1.6
operation 20～25。C ABI mutation从open配置的credential派生主体和权限；旧operation 1～19数值不变。

## 已执行证据

以下本地门禁已通过：

- Engine feedback测试覆盖不可变写入、同主体唯一、幂等重放、稳定分页、跨租户/错误版本拒绝、任务回执状态绑定、
  256条单目标硬上限及上限后的幂等重放、audit/Outbox、WAL重启恢复；
- Engine consolidation测试覆盖Lesson原子派生/来源证明/幂等/WAL重启/backup restore、隐藏负向反馈失败，及Procedure
  对第二主体、reviewed feedback、成功receipt、reviewed Evidence四类证明逐项少一失败；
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
- OpenAPI YAML可解析，共享endpoint manifest与Python/TypeScript实现逐项对拍；新增生产Rust文件均远低于3,000行。

## 尚未关闭的硬门禁

- 10k/100k/1m feedback偏斜、单目标256项和64×256最坏巩固的RSS、P95/P99、deadline及持续写入干扰报告；
- WAL每个持久边界的Error/panic/process-exit矩阵，以及proof/Memory/audit/Outbox/index均不可出现半状态的进程级证明；
- Python/TypeScript/MCP经真实production daemon执行本批六个端点的进程E2E；
- 指定物理HDD的cold/warm、逐提交sync、checkpoint/backup干扰与恢复I/O证据；
- 当前提交的原生x86-64和ARM64全量门禁、跨架构持久字节消费和长期soak；
- 协同作弊检测、feedback裁决/撤销治理及法规物理擦除仍是独立需求，不能由不可变feedback本身替代。

因此需求追踪矩阵中的durable Agent memory保持`Partial`。这里的“核心已实现”只表示功能、授权、事务、恢复和公共
接口纵向闭环，不表示未执行的规模、故障、物理介质或双原生发布认证已经完成。
