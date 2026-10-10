# 有界驻留排序验证与同步尾延迟

- 日期：2026-10-10；该轮算法及原生组合通过，HTTP两项失败保留
- 先行设计488abf87 / [ADR-0446](adr/0446-budgeted-resident-retention-sort.md)
- 最终受测源码a51a92a7；未合主线、未发布，`execution_ready=false`

后续ADR-0447已修复register/fail的异步执行线程阻塞，当前新候选的真实HTTP
write/build/read三项均在原期限通过，见[最新专项](RETENTION_HTTP_DISPATCH_VERIFICATION.md)。
本报告的两项失败仍为该轮真实终态，不能据一次新成功声明历史慢同步根因
全关闭；以下“当前”指该报告受测时点，最新状态以需求追踪首节为准。

## 实现与范围

13064c22增加共通buffer内核、显式ResidentSorter与Retention排序适配；54bf5a43
按冻结count一次预分配槽位，避免逐行扩容。只有原SortPlan容纳完整单run
（包括空输入）才选择驻留；大输入继续原外排。实际输入仍重扫并验证exact
count/totals/maxima/capacity、表类型、原ordinal及所有duplicate策略。

预留原admission.main_memory_bytes，不扩大run/rows上限，不绕过codec注册与
计划复算；借用输出、Arc最后lease保留父费用。原绝对deadline在接收/结束/
输出解码检查，不重置。驻留无文件、不声称跨进程恢复；失败沿原固定源重建。
最终data/tree、locator、Manifest耐久同步及FullArtifact重开/scrub未削弱。
零sort_io不等于零构建I/O。所有新源文件小于3000行。

58d1b84f先细化恢复矩阵，28ab9fd3将旧单条夹具扩展为resident单条与不同
tenant的两套关联四表；后者rows-per-run=1确保真实multi-run，不删旧外排
债务断言。原metadata cutoff、新账户恢复、原账本封存、已发布代保护和1秒
到期不延长均保留。a51a92a7只使适配枚举的两分支统一有界装箱。

## 环境与证据

Rust1.98.1、GCC `/usr/local/gcc-14.2.0`、原musl交叉链、jobs2、incremental0、
8GiB容量保护。TMPDIR/data在持久ext4 `/dev/sdd1`，但为共享Virtual Disk，
不是物理HDD；未专门清盘、未上云、未改main用户.gitignore。

证据均在功能工作树`target/verification/`，每段保留冻结源码/runner SHA、
实际命令、stdout/stderr、程序SHA及归档；未因观察超时重启同一handle。

| 目录/源码 | 真实终态 |
|---|---|
| `adr-0446.diagnostic.gT84zLQQ` / a06b733c（c74422f5程序） | 42007 exit1，sandbox拒绝ptrace；未执行用例 |
| 同目录`approved` / 同程序 | 2210，03:00:26 UTC exit0；精确runtime1通过，3.85秒，旧同步计数基线 |
| `adr-0446.l1.xjPnjsVl` / 13064c22 | 68268，03:08:58 UTC exit0；resident8、Retention3通过 |
| `adr-0446.l2.8x4UKaHH` / 54bf5a43 | 68030，03:11:45 UTC exit101；sort45通过，Retention114通过/2恢复夹具失败；后续阶段未执行 |
| `adr-0446.resume.slULckGW` / a51a92a7 | 57741，03:28:26 UTC exit0；原失败2、factory19、resident3通过；原默认并发root132通过/0失败/4忽略，147.17秒；strict/default/static/原cross及相关消费者通过；错误回收过滤器0项，不计通过 |
| `adr-0446.consumers.h77xJpkF` / 同a51a92a7 | 18827，03:33:56 UTC exit101；正确回收15、资源1通过，daemon构建完成；HTTP build触发原5秒客户端超时；后续阶段未执行 |
| `adr-0446.http-diagnostic.lohHx5tn` / 同程序 | 50892，03:41:34 UTC exit101；原失败HTTP build经strace仍超时，HTTP write返回408；原生精确runtime1通过、56.09秒；保留失败，不挑绿 |

Engine编译56.47秒（guard57.051秒），root strict19.39秒（20.156秒），daemon
编译40.69秒（41.043秒），原cross21.05秒（22.040秒）；不是实际用例wall。
原cross仅编译，不能替代原生ARM64执行。

实际程序SHA-256，Engine/daemon gzip归档与lib测试程序副本保留：

```text
Engine     7aacc5fd1286938fcd40e00b0151e68998555a2d7fd8a256aa81000b07eb84cf
daemon     d8a997440e49b88bb5351682edbb58bc309e0d6df417c2badabfc4c62bfc3344
Retention  aa810a9a26379447ead27593092c00094f14b1957c74a589db6e3a2a9aa2802f
```

## 覆盖、去重与复用

诊断目录`summarize.sh`已实际校验清单：**342不同用例有通过证据，12新/330
相关**，分为sort45、Retention116、root181；不是一条全部绿灯的产品链。
9个resident算法case（含实际disk输出对拍、所有duplicate语义、预算/capacity/
shape/codec/期限、最后lease退款和4096槽位不扩容）与3个Retention新case均
有执行证据。相同最终文件逐字节等价，resident与multi-run均完整scrub。

sort45来自未变54bf5a43 crate及实际副本；Retention116是旧114正例与最终
factory21/resident3去重，包括修复后原2项。`source-reuse.diff`证明共通sort、
root源码未变；Retention生产差异只有resident dispatcher装箱，当前3个直接
适配正负/字节对拍及21个factory消费者已重验。物理格式/reader算法未变，
不重复全部旧子集，但不伪造最终116项同次全模块运行。

root181包括默认并发132、reaper3、索引消费者7、core backup1、API unit22、
正确回收15及资源生命周期1。最后strace精确runtime已在132内，只计一次。
该实际组合包含Ready33、activate/rollback66个真实Exit/TERM/KILL，及Ready/
activate/rollback各20、共60个WAL Error/Panic场景；嵌套场景不重复累计case。
4 ignored不计覆盖，回收15明确跳过旧process矩阵，不称完整回收N认证通过。

0445原组合7项失败本次在新程序、原默认并发/期限/cap下均通过。这证明当前
组合的结果，不抹去历史间歇或证明所有存储尾延迟已修复。HTTP两项失败仍
阻止集成；旧SDK/旧HTTP的历史成功不能替代当前失败。

## 工作量与真实同步证据

同精确runtime完整用例，旧trace225次fsync/fdatasync，新trace197次；
projection-scratch从33次降至5次，精确减少28次，新trace中没有
`.cognivium-sort-`引用。新resident单元实际sort_io全零，多run仍有真实run、
codec、write/read/sync；没有取消最终持久字节的同步。

旧完整同步耗时累计3.189843秒，新55.389114秒；用例总wall分别3.85/56.09秒。
这是不同时段共享虚拟介质的观察，**不能声称wall加速百分比**。原publish-open
默认并发本次1.112358秒，最后strace精确运行3.967265秒，均在原10秒内；
其余fixture初始化/恢复也包含在56.09秒里，不能全部算作该产品阶段。

HTTP build首次未追踪运行在原客户端5秒超时，追踪运行重现同边界。实际
trace中schedule.data同步0.318906秒、schedule.tree 0.818206秒、chunk.data
2.263146秒，随后chunk.tree同步尚未完成便由测试超时结束进程。说明必要
制品同步确有明显尾延迟；strace有干扰，不能由此断言唯一原因或宿主责任。
HTTP write仅记录408/预期200，缺少当时错误body及daemon日志，不能臆造更
精确错误码或把它自动归因于相同sync。首次失败及诊断重复失败均保留。

## 下一步与开放门禁

先细化最终制品发布的durability barrier及预算/期限失败诊断，区分算法工作、
每文件同步、目录同步、WAL和运行环境。评估有界批量同步或其它I/O技术前，
必须定义“所有成员耐久后才发布Manifest/目录”的不变量、故障/掉电矩阵、
父内存与线程/设备资源包络，再实测；不直接删fsync或放宽原5/10/30秒门禁。
HTTP write需补脱敏、有界失败诊断后定位，而不是不停盲重跑。

新切换HTTP/SDK/MCP、独立公开catch-up/scrub/reclaim、长稳窗口预检、新L3/
production、30对A/B/RSS/P99、物理HDD、双原生/互换、安全/fuzz/长稳仍开放。
详见[需求追踪](REQUIREMENTS_TRACEABILITY.md)；不将342个正例或cross称为
全产品生产认证。

归档后已独立解压校验Engine/daemon SHA，与表中实际程序一致。纯报告更新后
仅执行diff/格式/架构/正式文档L0，均终态0，不重建或重复重型链；main用户
.gitignore仍为`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。
