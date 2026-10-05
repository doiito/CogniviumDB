# ADR 0359：索引目录存活代际推进集合

- 状态：Implemented；独立组件/CPU门槛通过且已合入主线，完整合并回归待验收，生产非功能门禁仍开放
- 日期：2026-10-05
- 关联：ADR-0031、0356、0357、0358
- 实施顺序：独立工作树允许先行实现和组件验证；合入主线须等待ADR-0357完整回归结束，优先于ADR-0358

## 问题与复杂度要求

ADR-0357统一普通在线提交与恢复时的目录覆盖点推进，修复跨窗口目录落后。当前IndexCatalog仍对全部历史generation执行
`values_mut().filter(...)`；每种consistency先检查回退、再更新，各扫描两次。Reclaimed/Failed记录虽然不被修改，仍参与遍历。
随着轮转历史增长，每次普通提交的成本为O(历史代际数)，长期累计会形成明显放大，必须在长稳认证前消除。

该问题是已知存活成员的选择问题，不是历史文件完整性校验；使用由生命周期状态维护的派生集合。完整目录和历史记录继续保留为
权威数据，完整审计仍可全量遍历。推进成本目标为O(选中存活代际数 × log(历史代际数))，新增内存为O(存活代际key总长度)。

## 模块与状态不变量

新增独立frontier模块，内部按Synchronous、DeltaAware、EventuallyConsistent三个明确桶保存有序generation key。
不扩展provider SPI，不增加WAL或artifact格式，不用字符串匹配consistency。集合与权威entries在同一目录write guard内维护。

- Building、Failed、Reclaimed不属于集合；Ready、Active、Retired恰好属于其descriptor声明的一个桶；
- `publish_ready`与Building→Ready加入；Ready→Failed和Retired→Reclaimed移除；
- Ready→Active、Active→Retired与rollback不改变成员资格；
- 每个key必须指向同一id/generation的权威record，不保存record副本或裸指针；
- 加载与WAL恢复继续通过同一生命周期API重建派生集合；不把集合独立持久化；
- 公共API错误路径必须保持权威记录、active映射及派生集合不变。

推进先仅遍历选中桶，逐项校验record、状态、consistency和watermark非回退；全部成功后才进行第二遍point update。
缺失或矛盾成员失败关闭。生产推进不通过重新扫描全部entries来验证集合完整性；完整不变量用生命周期测试、随机状态机oracle
及显式完整校验验证。集合接口借用成员迭代，不为每次提交clone全部key。

新增一次加锁的`advance_replayable`，同时选择Synchronous与DeltaAware，保证跨桶检查失败时没有部分推进。
Engine普通提交和生命周期准备使用该入口；`advance_all`及单consistency入口复用相同内核，显式目标generation仍为点操作。
EventuallyConsistent图分析仍只能由其显式生命周期推进，保持首次stale trigger合同。

注册时的generation单调性检查改用同IndexId的BTreeMap范围最大key；`records(index_id)`使用同范围读取。
避免在构造大历史目录和查询单个逻辑索引时遍历其他索引历史。`all_records`与完整artifact审计保持明确的全量语义。

## 验证与非功能门禁

1. 覆盖register、publish_ready、mark_ready、mark_failed、activate、rollback、reclaim全部合法/非法路径；
2. 构造三类consistency混合目录，验证跨桶回退all-or-error、无关桶不变、Reclaimed/Failed永久不再推进；
3. 随机生命周期序列以直接扫描权威entries生成独立oracle，逐操作核对成员、active映射和所有watermark；
4. 与ADR-0357的在线提交、WAL重开、备份恢复及stale图分析回归组合，运行六槽25窗口/18前缀和完整生产门禁；
5. 对少量、4,096及65,536历史代际且固定存活集合执行至少30对交替样本，比较旧全扫描参考与正式推进内核，保留逐次wall/CPU、
   选中成员数、历史数和输出等价性。另记录frontier驻留key内存，明确这是目录CPU/内存基准，不声称HDD随机I/O性能；
6. 仍需原生x64/ARM64、长期轮转/回收、完整进程RSS与前台查询干扰；测试文件和报告使用持久目录。

在证据完整前状态保持Partial，不用小目录功能通过推断长期性能已完成。新模块、测试及基准按职责拆分，每文件保持3,000行以内。

## 实施细节与预先冻结的性能门槛

完整目录验证采用只读guard、逐项deadline检查和双向membership/active映射核对，不分配历史record副本；
Engine完整verify在已有一致性读锁内调用，并遵守index scrub与调用者的较早deadline。它不进入普通commit路径。
activate/rollback在任何修改前复核目标与前代的状态和membership，异常时保持三种状态集合均不变。

CPU基准保持八个replayable成员（两种consistency各四个），另一个eventual成员不推进；历史终态数为0、4,096、65,536。
旧参考使用原先两次独立加锁、每桶先检查再更新的全量扫描；候选直接调用正式`advance_replayable`。
每对两臂执行相同数量的单调commit，交替先后，计时外比较全部序列化authority、active映射及派生集合。
每个case先校准到两臂各至少10 ms且线程CPU可测，再固定相同batch次数收集30对，保存batch次数及逐次wall/CPU。

预设软件准入：0历史的P95 wall和CPU单次额外成本均不超过1,000 ns；4,096/65,536历史的配对平均CPU变化
95% bootstrap上界不高于-50%，且P95 wall/CPU均不高于旧参考的50%。计数不可用或为零不算通过。
全量等价性为硬门禁；保留每次运行报告，失败不得覆盖或通过放宽门槛掩盖。frontier内存仅报告key对象和字符串UTF-8长度
的可核验下界，明确排除BTree节点、allocator和全进程RSS；总RSS及物理介质/双原生仍单独开放。
