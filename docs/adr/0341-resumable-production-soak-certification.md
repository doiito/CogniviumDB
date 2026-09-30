# ADR 0341：可恢复的生产长稳认证框架

- 状态：Accepted；控制面与 Core Durable 监督器/worker 已实现，完整 production profile 与真实时长认证待完成
- 日期：2026-09-30
- 关联：ADR-0048、ADR-0053～0058、ADR-0059、ADR-0080～0083、ADR-0172、ADR-0175、ADR-0253、ADR-0328

## 背景

现有单元、集成、故障、进程退出、持久盘性能和跨架构门禁能证明离散场景，却不能证明24小时、7天和30天混合负载下
没有内存、磁盘、代际、维护债务或尾延迟的长期漂移。当前需求矩阵中“长稳和升级”因此仍是唯一整体`Missing`项。

项目尚未正式发布，不存在上一生产版本或必须读取的用户代际。分页向量也已经收敛为唯一format 1.3。此时制造一个
“上一版本”并保留旧reader/writer，只会把开发制品错误升级为兼容合同。预发布长稳认证必须验证当前单格式产品；首次正式
发布后，再以冻结的发布制品增加真实N-1升级、滚动前进、备份恢复和回滚窗口门禁。

普通测试进程连续运行30天不可审计：进程被杀、宿主重启或控制文件尾写撕裂后，无法区分已经提交但未记录、尚未执行、
报告被覆盖或中途跳过。因此需要独立、可恢复、不可冒充较高等级的认证框架。

## 决策

### 独立模块与进程边界

新增safe Rust crate `soak-certification`，只拥有计划、事件、摘要链、持久控制状态、聚合和认证判定，不依赖Engine、HTTP、
索引或具体工作负载。根产品提供独立`cognivium-soak`监督器/worker：监督器不打开数据库，worker每个窗口只打开一次
Database、执行冻结工作负载并退出。这样真实打开/恢复/RSS、进程退出和下一窗口重启都进入被测路径，也避免测试状态进入
产品事务核心。

模块固定为：

- `plan`：规范配置、时长等级、工作负载比例、资源与报告上限；
- `event`：窗口输入、操作收据、错误分类和完整性摘要；
- `wire`：固定小端事件信封与跨架构golden；
- `store`：私有目录、原子发布、重开、协调和有界扫描；
- `aggregate`：只从已验证事件流重算总量、分位数输入、漂移和最终结论；
- `runner`：监督器状态机和对象安全worker端口；
- 根二进制适配器：把冻结窗口映射到真实Database API，不把认证逻辑回填进`engine.rs`。

生产源码文件继续尽量小于3000行。crate禁止`unsafe`，不得持有数据库凭证或把secret写入Debug/报告。

### 认证等级

计划显式选择且报告不能升级等级：

| 等级 | 最小有效执行时间 | 用途 |
|---|---:|---|
| `smoke` | 无生产认证意义 | CI和开发快速验证 |
| `initial-24h` | 24小时 | 初验 |
| `candidate-7d` | 7×24小时 | 发布候选 |
| `production-30d` | 30×24小时 | 正式长稳门禁 |

有效时间是成功窗口在各自子进程中测得的单调执行时间之和；墙钟只用于识别宿主暂停、回拨和超长空洞，不能用于填补未执行
负载。计划冻结window时长、最大允许间隙、最少窗口数、最大重试、seed、目标revision、目标架构、预期格式集合和所有资源上限。
smoke即使运行更久也不能生成生产证书。

### 持久布局与恢复

认证根必须是调用方指定的专用空目录，不接受数据库根、报告父目录、符号链接、`/tmp`、tmpfs或ramfs作为正式等级：

```text
PLAN.bin
OWNER.bin
events/00000000000000000000.event
events/00000000000000000001.event
state/slot-a.bin
state/slot-b.bin
report/FINAL.json
```

`PLAN.bin`和`OWNER.bin`通过create-new、文件sync和父目录sync一次性发布。每个事件先写同目录私有temporary，完整回读后
以no-replace方式安装并同步目录；事件名是固定20位序号。事件信封绑定format、run ID、计划摘要、序号、前一事件摘要、
worker attempt、数据库head前后值、操作计数、oracle摘要、耗时、资源峰值、I/O证据和payload摘要，具有header CRC、payload
CRC、BLAKE3和全零reserved。

双槽state只是加速游标，不是权威；重开必须有界顺序扫描事件并重算摘要链、序号、计划、head和聚合。单个末尾private
temporary或落后一槽可协调；已安装事件的损坏、gap、fork、尾随、重复或未知成员全部失败关闭且零删除。事件数、单事件字节、
目录项、总控制字节和扫描内存由计划前置上限约束。

### 窗口和幂等语义

每个窗口的业务身份由`run_id + event_sequence + operation_ordinal`确定，mutation使用稳定幂等键。worker先从事件输入和数据库
实际head派生工作，依次执行有界写入、current/historical/混合检索、证据复核、checkpoint/维护、索引查询和按周期抽样的
verify/backup/restore。操作比例和数据分布由seed确定，不读取控制状态中的未验证业务结果。

若worker在数据库提交后、事件安装前退出，监督器重试同一sequence和幂等键；worker必须从数据库权威状态核对原结果，不能
重复创建逻辑对象。只有整个窗口成功并返回完整收据，监督器才安装事件。失败尝试单独形成有界diagnostic，不计入有效时间，
也不得产生成功事件或跳过序号。

备份使用认证根外的专用受管目录和有限保留数量；新备份完整验证并随机恢复后，才允许通过严格私有rename回收最旧备份。
认证报告同时保存抽样恢复的authority摘要，不能只记录API成功。

### 工作负载覆盖与不变量

生产30天计划至少覆盖：

1. 多tenant Knowledge、Resource、Memory、Evidence和ExecutionReceipt写入；
2. current、historical、中文全文、向量、混合检索和GraphRAG EvidenceBundle复核；
3. checkpoint、compaction、索引build/activate/catch-up/reclaim和后台TTL/retention；
4. 写入并发查询、backup、verify和重建干扰；
5. 周期性进程关闭重开、受控kill后同窗口恢复和备份随机恢复；
6. 内存/RSS、数据库与控制目录字节、WAL/代际/待回收债务、查询/写入/维护P50/P95/P99和错误分类；
7. 每窗口head单调、幂等重放不增加逻辑对象、索引水位不越过authority、backup摘要等于对应固定快照；
8. 最终全库verify、随机历史oracle、跨通道结果权威复核和全部资源账本归零。

单个窗口可以只执行计划确定的子集，但覆盖账本必须在认证结束前达到每类最小次数。未知错误、数据不一致、非预期降级、
资源超限、债务无界增长或P99越过计划SLO都使最终结果失败；失败不能通过忽略窗口或重启计数器清除。

### 磁盘满、密钥轮换和升级边界

- 软件级容量拒绝和恢复使用既有共享device capacity/fault端口进入每次smoke；真实near-full、ENOSPC、延迟分配写回和恢复必须
  在专用受控文件系统执行，普通生产根禁止由测试工具主动填满。
- 密钥轮换分为API credential和静态数据加密密钥。首阶段只允许在真实daemon进程边界轮换API credential文件，证明新key生效、
  旧key拒绝、在途请求语义明确且报告不含secret。静态数据加密/KMS尚未实现前，不得把API key轮换冒充KMS门禁。
- 首次正式发布前，上一生产版本升级/回滚标记为`not_applicable_pre_release`，而不是通过。正式发布时归档不可变producer、fixture、
  SBOM和格式清单；下一版本必须消费真实N-1备份/数据并完成前进、查询、再备份、回滚窗口或明确不可逆迁移，才能通过。
- 分页向量长稳只使用format 1.3。不得为长稳恢复1.0～1.2生产reader/writer。

### 报告与认证判定

最终报告只能由只读聚合器从PLAN和全部事件重新生成到不存在的新路径，包含：源码revision、dirty标记、Rust版本、OS/kernel、
native架构、文件系统和leaf-device证据、计划摘要、起止时间、有效执行时间、间隙、全部操作与覆盖、原始窗口分布文件摘要、
P50/P95/P99、RSS/磁盘/债务首末峰值、错误与重试、故障/恢复、backup restore及最终verify结果。

`production-30d`只有在原生x86-64和ARM64分别成功、目标介质矩阵完成、报告来自干净提交、事件链完整且所有功能/资源/SLO门禁
通过时才可标记对应架构/介质组合通过。两个报告不能互相替代，交叉编译、虚拟盘、smoke或云runner未执行结果不能升级认证。

## 实施顺序

1. 提交本ADR并把需求矩阵从笼统Missing拆成预发布长稳与首次发布后N-1兼容两个状态；
2. 实现独立plan/event/wire/store/aggregate crate，冻结golden、资源公式和故障语义；
3. 实现监督器/worker和最小Knowledge+query+verify+checkpoint+backup窗口，完成持久盘多进程smoke；
4. 扩展Memory、索引、GraphRAG、retention、容量拒绝、真实daemon credential轮换与kill恢复；
5. 增加24h/7d/30d、双原生和物理介质运行器，保存不可覆盖原始证据；
6. 首次正式发布后建立真实N-1 producer/consumer及回滚门禁。

第2步的plan/event/wire/store/aggregate基础已经实现：固定小端wire、CRC+BLAKE3事件链、create-new与hard-link no-replace
发布、目录同步、单写者锁、尾部pending协调、O(1)聚合内存和等级不升级判定均已进入独立safe Rust crate。ADR-0342/0343
补齐工作负载/请求/收据/诊断合同与有界进程执行器；ADR-0344已完成第3步的Core Durable纵向切片：根监督器不打开Database，
每窗口独立worker执行稳定幂等写入、current/historical/Strict查询、checkpoint、Full verify、backup和恢复验证，并通过持久ext4
三窗口及“业务提交后收据丢失”进程E2E。双槽加速状态、最终只读report和逐持久边界kill矩阵已经交付；第4步完整production
工作负载现由ADR-0350冻结模块化细节设计，其实现以及第5步真实时长/双原生/物理介质仍未完成，因此整体状态仍为`Partial`。详细证据及开放门禁见
[长稳认证控制面验证记录](../SOAK_CERTIFICATION_VERIFICATION.md)与
[根长稳Worker验证记录](../SOAK_PRODUCT_WORKER_VERIFICATION.md)。

## 验收

- plan、owner、事件、双槽state和报告均有确定wire/golden、checked长度、损坏/截断/尾随/unknown版本负例；
- 每个持久边界的Error、panic和独立进程退出只恢复到完整旧状态或完整新状态，同sequence可幂等重试；
- 控制目录未知成员、符号链接、超限、gap/fork和事件重签语义损坏零删除失败关闭；
- worker kill发生在提交前、提交后、checkpoint、backup及返回收据各阶段时，重开后不重号、不漏号、不重复逻辑对象；
- smoke在持久非tmpfs目录完成多窗口、重启、verify、backup restore和最终只读聚合，报告明确`certified=false`；
- 24h/7d/30d只在真实时长、覆盖、双原生和介质证据完成后升级；未运行即保持开放。

## 不采用

- 不用单个长生命周期进程和内存计数器充当30天证明；
- 不用覆盖写一个JSON状态文件，也不把未同步日志当恢复authority；
- 不让测试故障分支进入默认生产Engine；
- 不在共享或用户数据目录主动制造ENOSPC；
- 不把当前开发提交伪装成上一正式版本，也不为尚未承诺的分页向量旧格式恢复兼容代码；
- 不用smoke、交叉编译、tmpfs或共享虚拟盘报告冒充生产长稳认证。
