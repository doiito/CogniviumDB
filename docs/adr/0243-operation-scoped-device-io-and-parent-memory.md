# ADR-0243：repair语义验证的操作级设备I/O与父内存能力

- 状态：Partial（操作级设备准入与父内存构造已实现；全链路repair receipt未完成）
- 日期：2026-09-22
- 关联：ADR-0059、0160、0237、0238、0242

## 1. 问题

`DeviceIoGovernor::snapshot()`按设备/类别聚合，并发查询、维护和其他数据库都可更新它。
全局快照相减不能成为repair语义receipt中的operation-local backend读取或metadata证明。
`ResourceGovernor::with_device_io`还会为数据库创建新的retained-memory根；真实repair适配器
若直接使用它，就绕过已准入的repair父预算。底层限额必须在I/O前执行，不接受事后超额收据。

## 2. 句柄与账本合同

`DeviceIoGovernor::observe_operation`从调用方提供的父`SharedMemoryBudget`保留固定账本内存，
返回一个与原句柄共享相同调度/容量域的观测句柄，以及可克隆的只读observer。只有观测句柄及
其克隆的permit计入该账本；原句柄与另一观测句柄互不污染。账本记录data请求准入字节、
实际完成字节、metadata操作、失败和取消；饱和算术不得回绕。申请permit前原子预留
累计data准入字节/metadata次数，超限失败；设备准入失败则回滚该次预留。已获permit即消耗
累计配额，即使随后I/O失败，也不能通过失败重试无限绕过硬上限。

普通`receipt()`只是并发快照，不可用于终态证明。账本跟踪待准入ticket和已发permit的
合计未结项；`seal()`仅在未结项为零时原子封闭并返回不可再增长的终态收据，后续准入
失败关闭。活跃ticket/permit存在时封闭返回busy，不能把部分完成量签成终态。

每次准入的deadline取调用方与operation deadline的较早值；过期必须在设备I/O前拒绝。
未观测句柄的快路径只增加一次可预测的`None`分支，不维护无界workload映射或TLS隐式状态。
observer的固定分配由父内存reservation持有至最后一个句柄/observer释放。

`ResourceGovernor::with_device_io_and_parent_memory`使用调用方父预算的child作为数据库内存根，
保留现有子池语义；配置上限大于父上限时在打开任何数据库文件前拒绝。默认构造器保持兼容。
`DatabaseRuntime`增加只绑定一个已注册设备域的operation override：验证器注入观测句柄后，
同域bootstrap与下游`acquire_existing_directory`均返回其克隆；不同设备域或配置不匹配
失败关闭，不能悄悄退回全局未观测句柄。设备身份resolver自身的直接metadata读取仍需单独治理。

生产调用入口为`Database::open_read_only_observed`：仅接受`ReadOnlyReplica`模式，在
创建Engine前从同一设备域构造operation observer、runtime override和父预算child；
以`ExistingReadOnly`根锁打开，返回数据库与只读observer。调用者必须在数据库及
派生工作全部退出后再取终态receipt，且不能把该局部账本冒充全链路repair语义收据。

## 3. 语义与局限

当前`IoRequest::Data`不编码读/写方向，所以账本的`completed_data_bytes`只是此句柄的
设备数据操作字节，不能独自称为`backend_read_bytes`。真实只读验证器须与系统调用级零写入
门禁及专用读取路径结合，才可解释为读取；逻辑读取量还需Engine/Storage request-local
observer，不能把设备准入字节冒充逻辑读取。直接绕过governor的系统调用必须被代码审计和
trace定位，不允许以本账本的零值宣称零I/O。父内存能力本身也不代替所有下游allocation审计。

## 4. 验收

同设备双操作并发隔离、克隆共享、非观测句柄不计费、data/metadata恰好上限和少1、
准入失败回滚、permit失败/取消、deadline与unwind释放，以及父内存不足前置拒绝必须通过。
ADR-0260已接入真实Engine adapter；覆盖全链路的I/O与内存收据、系统调用级零写、物理HDD
和双原生认证仍是后续门禁。

## 5. 当前证据与剩余缺口

本机测试覆盖同设备双操作隔离、克隆共享、原句柄不污染、累计准入上限、失败准入回滚、
permit失败/取消、未结项封闭拒绝、终态收据不可增长、deadline、父预算不足和释放。
持久卷只读Engine测试经生产`open_read_only_observed`入口从同一父预算注入数据库内存根与
观测设备句柄，打开和`verify()`产生非零操作级数据/metadata收据，关闭后封闭收据；
极小限额在打开阶段失败关闭，写模式被入口拒绝。默认ResourceGovernor行为保持不变。

本机持久卷上的30对交替顺序、每对各20,000次的CPU-only准入对照中，未观测句柄
每20,000次p50为6.41 ms（约320 ns/次），观测句柄为9.10 ms（约455 ns/次）；
配对相对开销均值42.2%，bootstrap 95%区间41.7%～42.8%。这是空载准入路径的
固定CPU成本，只为repair等受审计操作启用观测句柄；不代表HDD吞吐、端到端延迟或
未观测路径在生产负载下的回归结论。原始报告保存在本机持久卷的`target-test-data/`。

同域Engine bootstrap治理I/O现已可通过operation override归属；设备身份resolver、所有
下游直接系统调用与Storage逻辑读仍未全部纳入同一请求，
也未把`DeviceIoOperationReceipt`提升成repair语义receipt的完整`backend_read_bytes`证明；
当前测试不构成生产级资源认证。
ADR-0245已给governed数据请求增加读写分类与只读准入围栏；本节早期42.2%的
CPU对照是当时无方向账本的历史结果，最新带方向计数的对照见ADR-0245，
不能把两次测试混作同一版本的性能结论。
