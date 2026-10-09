# 后台已修改树独占保护专项（ADR-0426）

- 日期：2026-10-09；下表使用当日UTC日志时间。
- 分支：feat/retention-runtime-spi；设计1ff6e36c，实现3b4ff88c。
- 行为候选279f6bbf增加实际Engine维护合同；21399966仅移除无调用的旧包装。
- 结论：6项新增及68项相关覆盖分别通过，共74项唯一覆盖；不是全产品L3/N。

## 实际反例、失败与补缺

证据根位于该工作树target/verification；每轮有独立runner/命令、源码/HEAD、
Cargo JSON、inventory、程序SHA、日志与原8GiB capacity guard。所有失败保留。

| 证据根（adr-0426.前缀） | 候选 | 实际终态及覆盖 |
|---|---|---|
| partial-lock-counterexample.OCyW6e5V | 5fbb9cde | 00:02:26 / 101；新增测试未导入trait，编译失败，未运行行为 |
| partial-lock-import-completion.UsTOMpQn | 1c00c6b4 | 00:03:04 / 101；真实旧实现反例：reader能取得部分删除树的shared lock；0通过/1失败 |
| retained-protection.LPf55ZBr | 279f6bbf | 00:11:13 / 101；Local59、实际Engine14通过；新daemon构建成功；strict因旧same包装无调用失败，后续检查未执行 |
| strict-completion.J4wY9Yl8 | 21399966 | 00:13:46 / 0；仅删除10行私有无调用包装，补两种strict/static/原cross，重建并绑定新daemon；不重复73项已通过行为 |
| actual-worker.hRPqcwSK | 21399966 | 00:59:20 / 0；本机授权loopback，实际新daemon worker E2E 1项通过，2.86秒；不是授权等待时长 |

具体handle13360/6611/44064均确认terminal，终态source/runner/program/压缩归档
摘要复核通过后才写文档。不同候选的行为和检查范围分别记账，不拼成一条
不存在的整产品链；21399966无可达函数、测试或输入变化，实际daemon则重新
构建绑定该候选。没有因为观察超时重启，没有延长期限/cap或缩小既有样本。

## 实现边界

后台Active在TreeCleanup推进前保存原父费用的独占句柄，覆盖Error和unwind。
正常推进/错误后仍未修改的计划释放保护，保持旧unmutated-defer合同；一旦
删除成员或目录，锁持有至完整树收据及namespace父sync成功。RootRemoved
也保留原opened inode，不能因路径消失而提前放开保护或丢失已删除字节。

新shared/exclusive reader不能在已修改树窗口间进入，避免这一类后到lease
长期阻挡该树及后续候选。只持有一个原账户收费句柄，不新建队列/账户；
namespace/commit/State不跨窗口持有，其他generation仍能发布与隔离。
严格borrowed/owned oldest模式保持原每窗释放generation的合同。

GenerationProtection原fstat返回已验证identity并提供纯getter；新guard与
candidate身份复核，每窗named仍治理。旧guard的I/O期限不刷新、不跨窗调用
其旧deadline方法；所有后续FS仍由原Sweep governor/context及本窗预算控制，
捕获的外层deadline/sealed/cap不逃逸。sizeof-based原父费包含新增identity。

## 覆盖、计数与真实消费者

新增6项：Local5（实际partial shared拒绝并完成后续树；Error/Panic的原pin与
完成收据；其他generation仍能隔离及Drop归零；替换inode零删除；过期/sealed
拒绝且保护不丢失）；Engine1（实际system maintenance逐窗删除、partial
shared/exclusive拒绝、2树10字节且head不变、完成后费用归零）。

相关68项：Local54=background8、generation5、borrowed12、owned8、claim14、
inventory5、独立pin1、只读1；Engine既有purge7、债务worker5、公开回收1；
实际daemon worker1。旧mutated-active测试改成更强的禁止后到reader，仍校验
原计划和1树5字节完整收据；未修改计划的旧defer测试不删除。ignored不计通过。

原background8执行97.46秒，包括32/2048目录相同batch父峰值、work1/7/64
及130候选busy延后；原样本不减少。这个wall不是HDD或算法性能认证，也不能
与ADR-0424的145.16秒直接比较为提速。新增Local5执行0.50秒，Engine purge8
执行1.59秒；编译Local2.82秒、Engine36.23秒、daemon33.08/28.66秒，分列记账。

E2E复用未变测试源码及原程序，源文件与0c74f6b3逐字节SHA一致；最终daemon
路径由成功Cargo JSON声明并与测试内编译路径匹配。实际ready地址、有限HTTP
调用、停机/wait和durable purged=30/bytes=150一致，包含真实busy file lease，
释放后下一周期实际清理，head保持0。没有用旧daemon替代新生产程序。

| 实际程序 | 原字节SHA-256 |
|---|---|
| Local测试，279f6bbf | 7990593c777400f602ee06e707929864dc9b3515a5a1cbc604c9d49242b0adcd |
| Engine测试，279f6bbf | fa4e58f07883679600266fb35d90c1c13260a4a2d24a207afad029eab002baa5 |
| 首daemon，279f6bbf | 224f1a40ca873867eebd5be3ef6a30f1c02bfbadfc06924c282a798f93025d77 |
| 实际E2E daemon，21399966 | e5827f902d37e57699f43769cc73749ff199c25b097c6a1f3c942dcc8caaa923 |
| 未变E2E测试程序 | f38c45ce5daeeca12f4ac5a5c3bd69c2690357e8cb5acc33bc60478105a91355 |

Engine和两个daemon以bin.gz无损归档，解压SHA均与原程序一致；独立archives.sha256
绑定压缩身份，不用gzip字节冒充执行程序。本轮未删除用户数据或历史失败。

## 环境及未关闭项

Rust1.98.1、GCC14.2.0/原musl链、jobs2、incremental0、遥测禁用和持久ext4
TMPDIR不变。全部轮次guard最小可用9,332,596,736字节，不降低8GiB；没有
连接云服务器。两种strict与格式/架构/正式文档通过，原ARM64 cross通过，
不是原生ARM64或互换验收。所有变动源文件<3000行，engine.rs仍1477行。

本单元关闭协作后到reader进入已修改后台树的阻塞，不宣称永久namespace锁、
未协作raw变更或进程退出/取消后的逐成员持久计量已解决。完整cancel/reset、
持久逐代grace、公开Retention HTTP/SDK/MCP、历史常驻父预算及Ready恢复，
原主线namespace1ms/Retired并发根因、新L3/production/全配置与客户端、
原生双架构/HDD/30对性能/RSS/P99/安全/断电/长稳仍开放。默认后台disabled，
未合入主线，execution_ready=false，原始全产品生产目标不缩小。
