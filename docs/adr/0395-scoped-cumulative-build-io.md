# ADR-0395：跨阶段构建 I/O 的显式同步作用域

- 状态：Partial；7d6637e6 实现同步作用域，b91082fa 增加 CPU 基准；459 项专项通过，公开控制面/源工作预算/恢复仍未完成
- 日期：2026-10-07
- 基线：b48ee018；续接 ADR-0387、ADR-0394

## 1. 缺口与选择

Retention 固定源持有已打开的 Storage snapshot，ScratchRoot 与 ArtifactStore 同样拥有
长期 I/O 句柄。现有 DeviceIoOperationObserver 已能限制累计准入字节、元数据次数和
绝对期限，并保留实际完成字节、失败和取消。重新打开这些组件以注入 observer 会改变
快照/排他 scratch 身份；永久替换 governor 又会让已验证 provider 在构建期限后无法查询。

复用原 observer/ticket/permit/调度域，增加显式 DeviceIoScopedOperation。它绑定真实
设备域和同一操作账本；run(同步闭包) 临时将账本用于当前线程该设备的所有 governed I/O，
返回或 unwind 后解除绑定。持久读句柄不永久携带本次构建期限，可在 scope 外继续查询。
各阶段可重复调用同一 capability 的 run，余额不重置；Clone 只共享该账本。

不增加全局进程计数差分、业务私有 I/O 计数器或新的临时根，不改变物理格式、队列策略、
容量保护和默认期限。它限制的是 backend 准入请求，不是 leaf-device 物理字节或 HDD SLA。

## 2. 合同与失败关闭

1. capability 创建先检查原 absolute deadline、非零硬上限、父预算；元数据复用原固定
   observer charge。已绑定显式 observer 的 governor 不能创建新账本以补充额度。
2. 每线程最多一个活动 scope，槽位固定，不使用无界栈。嵌套 run 明确失败，不覆盖外层。
   guard 私有且非 Send，只在同步 run 内存在；作用域不会自动传播到后台线程。
3. 作用域内任何不同设备域的 governed I/O 都拒绝，而不是遗漏计账；同设备但不同显式
   observer 也拒绝。设备域以共享 Arc 身份比较，不按字符串标签或等价配置猜测。
4. acquire 在设备准入之前选择同一 observer，沿用原 ticket 原子额度预约和未准入回滚。
   IoPermit 必须持有所选 observer，即使完成/取消发生在 scope 返回后也计入原操作。
5. require_write_allowed 同样解析作用域；只读 scoped operation 拒绝 write、unclassified
   data 和 flush。metadata 的现有读写分类边界不因此升级为文件系统只读沙箱。
6. seal 复用原 unsettled-ticket 拒绝和永久关闭；过期、耗尽或 seal 后的新 run/请求失败。
   未遇 I/O 的空 run 也先检查账户可用及期限，不返回过期的假成功。
7. 作用域只适用于经过审查的同步原生路径。raw std::fs、跨线程工作和其他进程不是其
   自动覆盖范围；接入前逐项检查。异步/多设备构建需另行显式传递能力，不偷偷回退。

## 3. 模块化接入顺序

先在 resource-governor 独立 scoped_operation 模块实现，common 及 provider API 不依赖
物理分页。acquire/flush 只增加选择入口，ticket/完成收据算法复用，不复制排队逻辑。
然后用真实 Retention 工厂和 Engine 四表固定快照验证 profile、sort、publish、staging
scrub、最终重开处在同一账本中，scope 返回后的 provider 读取不能继续消耗或依赖旧期限。

公共控制面最终必须在捕获 authority/source 之前创建能力，并对各同步阶段使用同一账本。
逻辑 source 候选/投影工作另接共通工作预算：物理 I/O 限额不能约束全 resident 扫描。
这两者以及 Ready 前恢复/共享 lease 未闭合之前，仍不开放完整 build HTTP/SDK/MCP。

## 4. 验证与性能

组件测试：跨阶段/旧句柄共用额度、metadata/data 独立边界、低内存/过期/封存、未准入
回滚、scope 后完成与取消、嵌套/不同域/observer 冲突、正常/错误/unwind 解绑、线程隔离、
只读 flush 拒绝和最后 owner 归零。不得增加重试次数或放宽原期限使测试通过。

真实 Store/External Sort/Engine 测试要有完整 receipt，并证明发生实际 read/write/metadata；
用观察到的固定工作量设置不足额度，证明在准入前拒绝且无错误候选。失败不删除可能引用
的已发布制品；关闭 scope 后同一制品仍可读取。原规范输出与 FullArtifact 不变。

非激活路径只访问固定 thread-local 空槽，不分配或锁全局 mutex；激活路径最多选择并
克隆一个原 observer。新增选择开销需 production-profile 30 对 CPU 对照和端到端测量，
编译负载不得与性能采样同时运行；测量前不宣称零开销或 HDD 提速。原生 x86-64/ARM64、
持久介质功能、严格 Clippy 和完整组合仍分别验收；交叉编译不是原生执行。

### 4.1 首轮 CPU 分项方法

先量化每次准入前的 observer 选择器：以原显式 Option 选择为 baseline，与相同身份/结果的
新作用域选择分别测量无 observer、显式 observer、激活 scope 三种情况。每臂固定 200,000
次、预热后交替顺序 30 对，记录全部样本、每次成本与配对区间；产物绑定 production 配置。
这是新增选择开销的分项实验，不是完整队列/系统调用或端到端 A/B，也不独立关闭性能门禁。

## 5. 耗尽后的清理债务

预算耗尽或绝对期限到期时，Drop 中的 governed remove/sync 同样可能被拒绝。禁止在同一
操作中临时解除 scope 或给清理再建无限额度。未完成 staging/sort 目录保留为已有 namespace
reconcile 的债务；之后在独占所有权、单独受限操作中协调，不能删除已发布或潜在 Ready 引用。
资源 permit/内存所有权仍必须释放；逻辑资源归零不等于磁盘残留归零。公共控制面接入前须
覆盖这种耗尽后的恢复矩阵，现有健康/故障专项不能冒充该矩阵已完成。
