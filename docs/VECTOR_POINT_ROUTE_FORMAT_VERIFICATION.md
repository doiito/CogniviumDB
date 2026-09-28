# Vector Point Route格式基础验证

日期：2026-09-28
状态：Node codec/file header/staging writer/bounded batch reader/structural scrub/生产pipeline及format 1.3组合接线 complete

## 已实现

- 独立`point_route`模块及`PointRouteKey`、`PointLocator`、叶record与内部child类型；
- tenant原始UTF-8字节、随后Resource ID原始UTF-8字节的规范比较，不使用摘要决定顺序；
- tenant/ID独立前缀压缩、每16条restart及严格entry-boundary验证；
- 叶节点精确key→locator语义与内部节点闭区间child路由；
- 固定little-endian node header、首末完整key与摘要、header CRC、payload CRC和完整node CRC；
- node 16 KiB～4 MiB、字符串、entry、level、reserved、排序、范围和checked locator边界门禁；
- decoder在字符串分配前验证重建长度上限。
- 规范256字节文件header，绑定最大node、FP32文件长度、partition model/layout摘要、计数、末尾root
  locator/CRC与节点区BLAKE3；空文件为唯一表示，非空root必须恰好结束于EOF。
- `Read+Write+Seek`私有staging writer，逐条严格有序输入、有界叶/node层、child-before-parent、末尾
  root、跨物理节点叶链、最终节点区顺序readback摘要和header回填；buffered helper复用相同writer。
- 正式build plan以前置shape的record count及tenant/ID最大字节冻结最坏entry、保证fanout、leaf/node数、
  height、final/readback字节与writer peak；全部checked，单项放不下、fanout不收敛、超过8层和低报均在
  对应边界失败。stream writer要求规范plan，逐条核对shape且finish要求精确数量。
- External sorted-record typed port使用保持tuple字节序的字段转义key与固定48字节强CRC locator value；
  decoder限制长度、验证typed ID/FP32边界并要求规范重编码。对象安全借用cursor逐项驱动planned writer，
  adapter不收集完整record流，也不依赖具体sort run实现。
- 通用workspace现提供Store-owned、受容量与设备I/O治理的`Read+Write+Seek` scratch；只允许在已写高水位
  内回填，完成后以64 KiB窗口完整读回计算BLAKE3，再按普通range source重开验证。point-route的
  consume-once emitter声明正式plan final上界，成功后才返回summary，且不暴露路径。
- Provider-neutral `ArtifactSourceCursor`以O(1)状态把受治理positioned source适配为严格边界内的
  `Read+Seek`；PointRoute External run cursor复用通用run reader的plan摘要、record CRC、body BLAKE3与
  完整预验证，并继续逐条执行PointRoute wire/locator规范验证。
- 独立PointRoute workspace外排内核按真实owned record字节及record数双限切块，以普通scratch产生初始
  run，以seekable scratch和固定fan-in最小堆执行多轮归并；块内与跨run重复键都失败关闭。每个输出在
  删除输入前完成Store摘要和通用run完整重开验证，并记录实际scratch字节/条目峰值与最终run大小。
- 生产pipeline shape以常量空间精确累计key总量、字段独立最大值和同record tuple最大值；组合plan分别
  覆盖sort peak、最终run+tree scratch及tree scratch+final。独立构建内核统一处理空/非空输入，在返回
  唯一tree scratch前完成强摘要重开、structural scrub和sort scratch回收；篡改plan在首条source和首个
  workspace I/O前拒绝。
- `ArtifactByteSource`批量reader只常驻header，严格有序/唯一输入、候选预算预扣、逐node I/O/deadline
  扣账、批内物理node去重和逐层offset顺序调度；查询结果为all-or-error。
- parent/child位置、level、CRC、精确fence与subtree count交叉验证，root count绑定header；locator在返回
  前重新验证FP32文件边界。内存估算显式覆盖output、双frontier、visited和前缀解压工作集。
- 独立原子metrics覆盖root/node读取、字节、共享候选、命中/缺失、source/CRC失败、预算/deadline拒绝
  及单层最大任务数，并支持并发reader共享观测而不共享请求预算。
- 独立structural scrub从header末尾顺序读取全部node，以增量BLAKE3和后序proof stack验证无gap节点区、
  唯一root、全部parent/child locator/fence/count、全局leaf键顺序及leaf物理链；visitor只产生严格有序
  record，且所有locator先验证FP32局部边界。报告类型不宣称`FullArtifact`。
- scrub I/O/deadline逐段扣账，空树零node I/O；公开保守内存估算覆盖最大fanout×height proof stack、
  prefix展开和node读取工作集，scrub读取/node/digest失败进入独立metrics。

固定单条fixture的node BLAKE3为：

```text
2fb2a30dd70fd62583bf70d729fde39311a23ca4361eaa4e6e301678dc5dd263
```

## 验证

```text
cargo test -p cognivium-index-vector-paged point_route --all-features --no-fail-fast
cargo clippy -p cognivium-index-vector-paged --all-targets --all-features -- -D warnings
cargo check -p cognivium-index-vector-paged --target aarch64-unknown-linux-gnu --features blake3/pure
```

26项定向测试通过，覆盖40条跨restart叶、跨tenant内部范围、精确/缺失路由、重复键、node限制、
locator文件边界、固定golden、空/非空header、identity/root/计数绑定，以及对完整node和header每一个
byte分别翻转后的拒绝。10,000条fixture进一步证明多层树递归计数、child-before-parent、child CRC、
全部叶链、末尾root、最终节点摘要，以及buffered/streaming逐字节相同。3,000条批量oracle同时覆盖
命中/缺失、node共享、逐层offset顺序、候选预算少1零node I/O、过期零node I/O、I/O少1无结果、root
损坏、重签校验和但parent fence错误、空/乱序batch、显式内存单调性和4路并发隔离。strict Clippy
和ARM64纯Rust交叉检查通过。另以3,000条多层树证明structural scrub逐条有序visitor、精确I/O字节/
  调用、完整归约和内存合同，并覆盖I/O少1、过期零额外读取、有效校验和orphan root、错误节点区摘要、
有效树但断裂leaf链与规范空树。整个crate为152项通过、2项介质测试按环境显式忽略；交叉检查不替代
原生ARM64运行与双向工件互换。

10,000条、16 KiB node的固定shape plan冻结为leaf保证容量256、internal保证容量171、leaf/node上界
40/41、高度2、final/readback上界672,000/671,744字节及writer peak 189,398字节；实际输出逐项不超
上界。测试另覆盖空计划、超8层不收敛shape、输入少/多于声明及被篡改计划的拒绝。

5,000条sorted cursor与buffered helper逐字节相同；tuple前缀、跨tenant和UTF-8顺序与typed比较一致，
48字节value的每一bit翻转均被拒绝，并覆盖非法escape/trailing、cursor中途错误与逆序输入。

通用workspace/store回归为62项通过、3项持久介质测试显式忽略；API为36项，资源治理42项通过。
seekable测试覆盖同文件读写回填、实际EOF/高水位一致、完整摘要重开、计划峰值，以及声明上限以内仍
试图越过已写高水位制造稀疏洞的拒绝。共通verified copy另覆盖64 KiB分块次数、长度/摘要/源I/O错误
及错误后的consume-once语义。真实LocalArtifactStore测试以5,000条记录串联seekable scratch、两次
structural scrub、强摘要copy final、final重开、scratch删除、Manifest原子发布及发布后精确查询，并以
`full_artifact=false`明确不冒充FP32双向证明。strict Clippy、架构、正式文档与ARM64交叉检查均通过。
seekable scratch另覆盖中途可重试错误、计划越界、panic、独立进程写入prefix后退出及全部八个Store I/O/
发布故障点；每个case均验证generation不可见、staging可收敛、capacity归零并可健康重试。

5,000条规范记录另经通用External Sort `RunWriter`、受治理source cursor和PointRoute run cursor生成树，
与buffered oracle逐字节相同；run中部单bit损坏和不同plan摘要均在树写入前拒绝。source cursor独立覆盖
Start/Current/End、EOF、空读、负位置及越过EOF且失败不移动位置。

Artifact-workspace排序实现已抽为算法无关的crate私有内核，point-route层仅保留typed source adapter、
codec、plan门禁、稳定错误域和run wrapper；下述输出、收据及生命周期回归保持不变。新的10,000条乱序
E2E在持久`LocalArtifactStore`工作区把每run上限压到73条，实际生成137个初始run、
完成5轮fan-in=3归并，归并时scratch实际峰值为138个条目；最终run逐条驱动正式tree writer，随后完成
scratch structural scrub、强摘要verified copy、final重开与二次scrub，删除全部scratch后才发布Manifest，
发布后点查结果与输入一致。独立负例覆盖跨初始run重复键、冻结source shape漂移、错误duplicate policy及
规范空输入零run/零scratch。通用外排组件33项单元测试、2项故障矩阵、1项进程reconcile通过，1项物理
介质性能测试显式忽略。

pipeline新增对抗fixture把最长tenant与最长Resource ID置于不同record，证明sort maximum使用同record
tuple最大值而非错误相加两个独立最大值；同时覆盖规范plan重建、scratch/final生命周期上界、plan篡改
零source/零I/O拒绝，以及空source生成单一256字节已scrub tree scratch且没有sort run。

## 开放项

Store-owned seekable staging、typed emitter、通用run reader桥接、第二sort及独立PointRoute生产pipeline
plan/build kernel已经验证，并已接入分页Provider的format 1.3 external workspace producer。Point Route从最终FP32页
派生，发布前组合`FullArtifact` scrub执行FP32反向等势证明；真实Store构建、发布、重开、KNN与rerank E2E通过。

完整数据库备份恢复已由ADR-0322关闭，完整组合层的系统化Error/panic/进程退出矩阵已由ADR-0324关闭；reader随机
property/fuzz及持久介质性能仍未关闭；
`preferred_format`保持不变。
