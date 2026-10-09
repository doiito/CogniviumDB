# Retention昂贵操作共享准入验证

- 日期2026-10-09；先行设计9797fba5 / ADR-0437
- 生产实现b3cc7938；30825884仅追加测试，生产行为未变
- 状态：本单元已实现并取得专项L1/L2/strict/static/cross证据
- 分支feat/retention-runtime-spi，未合主线；全产品execution_ready=false

## 实现与边界

Engine retention_runtime独立admission模块，以每DB一个AtomicBool及不可克隆
RAII owner实现非排队准入，竞争返回RETENTION_OPERATION_BUSY。Active重开
从begin_open前至重验、安装/清理始终持有permit；准入后再次检查精确缓存。
成功准入/释放不分配堆内存；busy沿用Error字符串。工厂/算法SPI没有Engine锁。

candidate open及revalidate统一处理Result；OpeningAttempt在unwind/提前退出时
只清理自己的attempt，不清除fence、其他attempt或旧verified handle。异常诊断
用bool记录，Drop不分配/格式化且不unpoison，紧凑health包含异常中止标记。
精确复用、无Active、普通delta同步/查询/reaper不占用昂贵permit。

本次实际接入Active重开；后续build/Ready、isolated scrub/catch-up协调器必须
复用同一permit，低层内核仍permit-agnostic。没有新增HTTP/SDK/MCP写入口，
不改持久格式、原deadline/内存/I/O cap、默认并发、故障样本或完整生产目标。

## 行为反例与真实终态

证据根位于本分支target/verification，保留冻结源码/runner摘要、命令、Cargo
JSON、stdout/stderr、程序SHA/归档及终态；运行中未更改HEAD/源码/文档。

| 候选 / 证据根 | handle / UTC终态 | 实际结果 |
|---|---|---|
| eef8ce68 / adr-0437.baseline.ajAFMUIl | 6065 / 11:45:32 exit101 | 编译成功，第二次重开实际进入range-open，返回注入Corruption而非busy |
| 30825884 / adr-0437.iteration.MuEYsxdC | 17698 / 11:50:51 exit0 | 原反例及permit/runtime/清理16项通过 |
| 同30825884 / adr-0437.l2.vibTz0Hr | 12641 / 11:53:59 exit0 | 其余所选L2、strict/static/原cross通过 |
| 同30825884 / adr-0437.identity.IapAY74e | 25614 / 11:55:09 exit0 | 仅补两组件no-run JSON/实际路径核对、SHA/归档，不重跑测试 |

反例使用现有restore入口及阻塞ArtifactStore；第一线程到range-open后才发起
第二次，并始终先释放/join再断言，旧失败不留下阻塞线程。修复后第二请求
无第二次I/O，不改attempt或诊断；第一请求失败后可再次准入，原父费用退款。
保留原失败，不修改注入错误来迎合新期望。

## 去重覆盖与调度

| 范围 | 有效成功用例 | 程序执行wall（秒） |
|---|---:|---:|
| permit / 新runtime准入 / state清理与原紧凑读取 | 5 / 6 / 5 | 0.00 / 2.62 / 0.00 |
| 其余Engine runtime消费者 | 13 | 8.02 |
| retention_projection / control / Catalog | 12 / 19 / 29 | 1.44 / 2.33 / 5.74 |
| recovery / backup / Claim批量转换 | 13 / 2 / 5 | 8.22 / 0.07 / 3.78 |
| HTTP retention（不含进程helper） | 14 | 1.25 |
| retention-runtime crate / Paged factory | 16 / 26 | 0.00 / 14.70 |

共165不同用例：新增14（permit5、runtime6、state3），相关151。L2不重复L1
state与新runtime子模块；CPU bench、进程/SDK helper未执行，不计成功。本轮
无监听沙箱失败，不默认重跑全Engine、WAL/Storage全量、workspace、production、
全SDK/MCP/E2E或无关N。

真实八文件分页制品证明final-open/catch-up成功后，重验Err与panic都能清理、
退款并再次安装；替换失败/unwind保留旧provider/head，最后新head安装成功。
held permit期间精确复用返回同一Arc且不重扫，provider查询正常；既有实际
Engine Active用例证明业务upsert/delta及reaper仍可提交。8线程竞争精确一owner，
跨DB独立/线程移交、错误/unwind释放、较新attempt/fence/poison均有具名断言。

反例编译guard wall34.041秒，正向35.041秒；组件编译0.88/5.43秒，Paged
执行14.70秒；root all/default strict guard wall11.038/10.037秒，原cross
12.038秒。L2整体11:52:18～11:53:59，编译/guard等待不是性能测量。

## 程序与环境身份

| 实际程序 | SHA-256 |
|---|---|
| Engine（L1及所选Engine L2共用） | 735d0dc9b30043af16eac52d2035fedbb764e72384e8e7a9f5783274828dc80d |
| retention-runtime组件 | 5055820003d256b10f84bfe8dcaa26c4b85f87acdc6635630e551ec13fc48462 |
| Paged factory组件 | 225ef4b8cba8e71266ead5a29e0a25d23b511df9b5a92beb7a88635ed01b2966 |

Engine由冻结源码、Cargo JSON、运行前后SHA及归档绑定；两组件由L2实际Running
路径与随后同候选no-run JSON交叉核对后归档，不伪称额外执行测试。root两种
strict、fmt、3000行/依赖架构、正式文档及原ARM64 cross通过；cross不是原生。

Rust1.98.1(48a229ceaefd4985c50990b14116b6d856af0985)/LLVM22.1.8，
/usr/local/gcc-14.2.0及原/base-devp/rust-builder-linux-musl-14.2.0脚本，
jobs2/incremental0/8GiB容量保护不变。测试/TMPDIR位于持久ext4/dev/sdd1共享
Virtual Disk，非物理HDD；未专门清盘或使用云服务器。main仅保留用户原
.gitignore，SHA仍0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 开放项

后续ADR-0438已将原生build/Ready协调接入同一permit并补齐原生故障/进程及
精准prepare交错，见[后续验证](RETENTION_BUILD_READY_VERIFICATION.md)。后续默认
并发原期限失败仍开放，不将本次历史专项成功替代新组合或网络生命周期验收。

下一单元实现固定Building/source/预算/permit的build协调、exact-seed恢复、
final-open后短Ready gate/原幂等收据，补齐公共Ready完整故障/进程矩阵。
本次原子准入不等同该交付。精准Storage prepare后过期交错、激活/回滚/追平/
回收/scrub、五SDK/MCP管理写、长稳预检仍开放；原主线1ms/Retired间歇根因、
新组合L3/production、双原生/互换、物理HDD、30对/RSS/P99、断电/安全/fuzz/
长稳等硬门禁不变，未合主线/未发布。
