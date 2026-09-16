# ADR-0218：可恢复复制的物理HDD精细性能门禁

状态：Accepted；先实现可复现测量，再裁决默认参数或高级I/O

实现状态（2026-09-16）：第1步阶段observer已接入decode/CRC、append、payload sync、ledger encode/create/write/sync/replace、恢复重验、
最终payload sync/rename和目录sync；关闭路径不读取时钟，observer panic被隔离且不改变存储结果。第2步已交付同mount三arm交替配对工具、
原始总wall/线程CPU/process I/O/leaf block delta与阶段分位报告；第3步已接入Raw/adaptive LZ4 fast/adaptive Zstandard level 1与低熵/页内50%混合/高熵的
跨架构确定性矩阵，逐arm记录probe、编码、实际Raw回退、压缩页数和encoded/decoded比。虚拟持久盘smoke验证九个case与全部认证拒绝；干扰与cold-cache
仍待实现。第4步将64 MiB最大原子record作为独立默认case shape接入，使用64 MiB+16 B完整frame、至少两页且不拆record；认证关闭该case
会fail-closed。第5步已实现六arm轮换，25%/50%/75%保存请求比例和实际verified页；未记账尾页arm在`PagePayloadSynced`注入错误并保留observer，重开证明
旧ledger页数、截断与单页重传后发布。干扰与cold-cache仍待实现。
第6步增加单机原生身份门禁：报告同时规范化编译target、`uname -m`内核和`rustc host`，三者只接受x86-64/ARM64别名且必须完全一致；仿真、交叉
host、未知架构或人工标签不能产生认证组件。双架构报告聚合仍不得由单机字段替代。
第7步新增共通严格聚合器和opt-in脚本：输入只能是两个有界、非符号链接的schema v2组件，必须分别为原生x86-64/ARM64、同一clean revision、零本地拒绝、
完整63 case×至少30 sample×6 arm；聚合逐case/sample比较内容寻址package digest，并拒绝重复case、arm缺失、零时长、错误重传语义或矩阵差异。输出使用
create-new持久文件并绑定两个输入及package矩阵BLAKE3。当前聚合状态只能是`dual_native_component_passed`，双向制品消费、独立warm/cold、三类干扰和部署SLO
完成前固定`production_hdd_certified=false`。

## 双向制品互换协议

性能报告中的相同package digest只证明确定性生成等价，不证明一侧实际消费另一侧的文件。互换门禁因此使用独立的create-new fixture目录、控制清单和消费回执：

1. producer在其原生架构生成两个不同package：一个完成原子发布，另一个只持久化前缀页及ledger后正常释放writer；fixture不得包含控制清单以外的旁路数据；
2. 控制清单绑定schema、producer原生target/kernel/Rust host、clean source revision、两个完整manifest、确定性数据recipe、已验证前缀页数和整个fixture树摘要；
3. 将fixture逐字节复制到另一原生架构。consumer先只读验证已发布package的manifest、encoded payload、逐页codec/CRC和records，再打开中断package；打开时
   `verified_pages`必须等于producer清单，随后只生成缺失后缀、完成发布并再次执行完整验证；
4. consumer以create-new文件输出回执，绑定producer/consumer身份、输入树摘要、恢复前缀、重传bytes、两个最终package digest及验证后的record范围；不得修改控制清单；
5. x86-64→ARM64与ARM64→x86-64两条方向都必须成功，聚合器校验四个独立路径、相同clean revision、互补身份以及回执对控制清单和组件报告的交叉绑定。

fixture中的中断状态必须使用生产ledger编码和正常drop形成，不允许测试伪造JSON；复制后consumer不得依赖producer进程、绝对路径、native endian、CPU backend或外部数据库。
任一未知文件、symlink、前缀页数漂移、已发布payload损坏、ledger损坏、codec不可用或回执覆盖都失败关闭。

实现状态：第8步已实现独立producer/consumer fixture、Raw/LZ4/Zstandard确定性页、已发布package验证、真实中断ledger续传、树摘要、clean revision与
target/kernel/Rust-host原生身份检查，以及create-new消费回执；同架构测试已完整执行生产store、decoder和ledger状态机。
第9步已将两向回执纳入聚合：只接受x86-64→ARM64和ARM64→x86-64、同组件clean revision、两个不同fixture树、有效树/package摘要及非零恢复守恒；通过后
仅移除artifact-consumption缺口，warm/cold、三类干扰和SLO三项仍使生产认证保持false。

第10步的运行场景与SLO证据契约由[ADR-0219](0219-replication-hdd-operational-slo-certification.md)定义。它要求每架构分别生成
`warm/cold × idle_qd1/query_read/checkpoint_write`六份报告，并由显式部署SLO逐条求值；自由文本cache声明或合并干扰平均值不再作为完成证据。

## 背景与问题

可恢复下载为每页增加payload durability与ledger durability，换取进程退出后最多重传一页。现有复制性能报告只测固定64 KiB页、三次完整package
publish/verify，且使用共享虚拟持久盘。它不能分离编码、页验证、append、payload sync、ledger发布、冷启动前缀重验和最终rename，也不能据此选择页尺寸、
默认codec、Direct I/O、`io_uring`或额外SIMD实现。

本ADR只定义测量与发布裁决。它不以理论优势授权生产开关，也不把`/tmp`、tmpfs、warm page cache、交叉编译或模拟架构标签当成通过。

## 基准结构

新增独立的opt-in production-profile resumable benchmark，不扩大全库普通测试时间。benchmark root与报告必须位于调用方指定的同一持久filesystem；
拒绝`/tmp`、`/dev/shm`、tmpfs、ramfs、覆盖已有报告和未绑定源码revision。工作目录使用唯一私有名称，正常结束后清理，失败时保留路径供诊断。

每个case使用相同logical records生成六条配对arm：

1. `final_sync`：现有不可恢复writer，只在package完成时执行payload与目录耐久化，作为吞吐下界对照，不冒充相同恢复语义；
2. `resumable`：每页完整执行decode/CRC/coverage、append、payload sync、ledger next write/sync/replace和目录sync；
3. `resume_25`、`resume_50`、`resume_75`：分别写至25%/50%/75%页边界后释放writer，重开顺序重验前缀，再完成剩余页和rename发布；
4. `resume_unledgered_tail`：先写至50%稳定前缀，再在下一页`payload sync`完成而ledger尚未创建的精确故障点返回注入错误；释放不健康writer后重开，必须证明
   verified page保持旧值、未记账尾部被截断且只重传该页一次，再完成发布。该arm必须使用同时携带observer与fault controller的test-only入口，不能因注入而丢失
   decode/CRC、append和payload-sync观测。

比例位置按页数整数计算；candidate页数过少时可出现相同实际split，但报告必须保存请求比例与实际页号。物理认证的每个case页数必须足以形成三个严格递增split，
否则拒绝。六条arm在每个样本中整体轮换，不能只轮换前三条而让故障arm固定处于热缓存尾部。

每条arm必须输出相同manifest、encoded payload摘要、record序列与最终不可变package；顺序随机或交替，不能固定让某arm总是先运行。筛选报告允许3次，
发布认证每个case至少30个有效配对；报告必须区分candidate与certification，样本不足永远不能标记通过。

## 数据矩阵

- 页目标：16 KiB、64 KiB、256 KiB、1 MiB、4 MiB、16 MiB；另含64 MiB最大原子record，不能拆页；
- codec：Raw、adaptive LZ4 fast、adaptive Zstandard level 1；压缩arm必须报告实际Raw回退页，不能只按请求codec分类；
- 数据：低熵、50%混合、高熵，使用固定跨架构generator与seed；
- package：candidate每arm至少256 MiB，物理HDD certification每arm至少1 GiB；
- 恢复位置：25%、50%、75%页边界及payload已sync但ledger未推进的一页尾部，按上述六arm协议独立保留原始样本；
- 干扰：空闲QD1，以及受控前台query读和checkpoint写；每类单独报告，不能混合平均；
- cache：warm与受控cold分开。无法证明cache状态时标记unknown并禁止物理HDD结论。

## 精细观测

生产路径提供只读、低基数的阶段observer；关闭observer时必须是零分配、零系统调用快路。每个case记录：

- encode/probe、接收端decode+CRC、append、payload sync、ledger create/write/sync/replace、stage directory sync、恢复重验、最终rename与双父目录sync的count、bytes、
  wall P50/P95/P99/max；
- 总wall、当前线程CPU、process read/write syscall与bytes、设备governor logical/metadata/sync收据；
- Linux leaf block设备的read/write sectors、I/O millis、in-flight与discard前后checked delta；
- filesystem、mount、allocation unit、kernel、Rust host、CPU capability、实际CRC backend、请求/实际codec、压缩比、重传bytes与恢复页数；
- leaf设备model、rotational标志、调度器、queue depth、独占声明、虚拟化声明、报告与源码SHA-256。

所有计数使用checked或饱和累计；observer失败不能改变存储状态。wall分位数保存原始样本，统计脚本输出配对ratio、median、P95及bootstrap 95%区间，
不只输出平均值。

## 参数与算法裁决

默认页尺寸按真实工作负载加权选择，同时满足：恢复重传上界、package吞吐、page-sync P99和前台干扰P99。任何页尺寸若在任一架构出现损坏、进度越界、
P99超过部署SLO或相对当前默认P95回归超过5%，即拒绝；空间节省不能覆盖尾延迟失败。

CRC继续使用同字节格式的runtime dispatch。新增手写SIMD只有在x86-64与ARM64分别完成portable/现有hardware/candidate三臂30对后才可进入生产：CRC单阶段CPU
至少改善15%，端到端P95至少改善5%，95%区间不跨零，且高熵/非对齐/短页/64 MiB页golden完全一致；任一架构不通过则保持现状。

codec默认切换要求低熵和混合case的实际写入字节、总wall及P95同时改善，高熵Raw回退的CPU与wall回归上界不超过3%，并在前台干扰下不恶化P99。
不允许只凭压缩比或warm verify速度切换。

`io_uring`候选必须通过相同文件格式和fault矩阵，只替换I/O执行SPI；相对现有受治理buffered路径，端到端P95与P99至少改善10%，线程CPU不回归3%以上，
设备写放大不增加，取消、短进展、队列耗尽、sync和进程退出均恢复到相同三态。Direct I/O另需对齐buffer内存治理、尾页处理和读改写证明。未达到阈值时
代码可保持实验feature，但生产构建和默认配置必须关闭。

## 双原生与硬门禁

x86-64和ARM64必须各自在原生kernel与Rust host上生成报告，并互换消费manifest、ledger和payload。两侧都运行格式、fault、E2E与性能矩阵；交叉编译只证明
可构建。物理HDD认证要求解析到真实rotational leaf、独占宿主、无未知slave、报告cache策略与干扰源；任何Virtual Disk、网络卷或设备身份不明只产生
软件candidate证据。

CI硬门禁检查报告schema、源码revision、原始样本数、设备声明、两架构artifact摘要和统计阈值。任何一项缺失、NaN、溢出、报告覆盖或不同mount均失败关闭。

## 实现顺序

1. 先实现可恢复路径阶段observer与零成本关闭测试；
2. 实现同mount benchmark workspace、原始样本report和candidate脚本；
3. 在当前持久虚拟盘运行小规模smoke，只验证工具与守恒；
4. 接入原生x86-64/ARM64报告与互换门禁；
5. 最后在目标物理HDD执行30对矩阵，再决定页尺寸、codec或高级I/O开关。

在第5步完成前，复制性能状态保持Partial，Raw默认及现有buffered I/O不变。
