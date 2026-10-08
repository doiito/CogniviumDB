# 回收恢复会话与Engine同步屏障验证

- 日期：2026-10-08
- 先行设计：ADR-0417 f35669d6；反例细化0b637038；Engine接线25909ed1
- 实现：5c0be914/33fed277、1586b8b7/c63bc314；Engine 3a0da8fc，测试815c319b
- 状态：Local专项通过；Engine新合同/真实矩阵/静态门禁通过，组合消费者超时仍开放
- 独立feat/retention-runtime-spi，未合入主线；不是全局债务、L3或生产N认证

## 实现合同与边界

ArtifactStore的恢复SPI默认unsupported，未知适配器不能假装耐久完成。
Local会话借用原Store及同一可变ResourceBudget，固定父费用、原observer/
context/绝对期限随所有权保留，逃逸或跨线程不换池、不补充allowance。
真实quarantine目录exclusive锁与两个父目录FD构成固定双sync屏障，不枚举
quarantine，不全量hash payload。普通、prepaid、bound、uncertain publish及
sweep共用namespace协议；try-lock冲突返回retryable busy，不反向等待死锁。

session成功后缺失项为AbsentAfterBarrier，不报告新隔离bytes、健康、purge
或free space；原位项仍需实际generation exclusive与Catalog key/digest
完整绑定。屏障失败不返回可消费会话。保留目录FD的不可变dev/inode身份，
后续fresh named metadata比较，消除6次重复fstat；平面inventory精确费用
为64-entry量子数+19，不改4097-entry上限、产品期限或I/O/内存cap。

Engine历史Index恢复抽成84行indexes/reclamation_recovery模块。只读路径不
启动写会话；空集、fresh excluded_commit均不sync。写路径一次begin，失败
令整个选择集pending；成功逐项使用Catalog原digest，只有成功新receipt计
bytes。候选/Manifest I/O预算checked算自实际选择数，两个调用方传原配置
窗口，Local取outer更紧值。不回退旧无绑定quarantine或contains=false跳过。

上述受测Engine仍all_records clone且持State读锁跨I/O。后续0418/0419已按
[全局债务验证](ENGINE_GLOBAL_ARTIFACT_DEBT_VERIFICATION.md)接线借用页、原父费和
锁外Index/Retention续跑；这些新结果不移记为本报告旧候选通过。
常驻历史费用与bounded sweep仍待交付，不能说全产品有界完成。

## 全部实际阶段（UTC，失败不删除）

| 候选/证据目录 | 实际handle与终态 | 覆盖与失败 |
|---|---|---|
| 33fed277 / adr-0417.local.Ok52WBGE | 69450，14:45:47，101 | fmt通过；新增测试两处sum类型歧义导致4个编译错误，未运行测试 |
| d942544f / adr-0417.local-corrected.QHHT0cMV | 33157，14:48:08，101 | 新会话11通过/1 child忽略；旧Local105通过/2失败/4忽略；API/strict未执行 |
| c63bc314 / adr-0417.local-fix.bZUdJUqs | 65654，14:53:47，0 | 会话11、原失败2、直接消费者31、API44通过；2个独立child harness忽略；组件strict通过 |
| 234aceaf / adr-0417.engine-negative.UVw0CM8V | 27865，15:03:48，101 | 真实公共回收已commit并rename第一代；旧协调报告pending=1而非2，反例失败；后续断言未运行 |
| 815c319b / adr-0417.engine-fixed.z0XPKnJN | 96311，15:20:35，101 | 新Engine5通过，原batch/完整88场矩阵14通过/1 child忽略；Retention11通过/1期限失败，后续阶段未执行 |
| 同815c319b / adr-0417.completion.MaxS47hc | 13267，15:31:04，0 | 精确原失败单项诊断1通过；补缺startup/请求16、default消费者18、架构/正式文档、两种strict与原ARM64 cross通过；原组合失败未关闭 |

Local两处真实失败分别为shared guard权限错误被namespace费用检查遮蔽，
以及旧oracle65+6不包含新协议实际65+25。先保留输入/runner/程序摘要，
再按细节设计提前只读mode检查、保留私有FD身份，使实际费用为65+19。
仅重跑原失败与受影响消费者，不重跑未受影响整个107项或全workspace。

## 新合同及组合消费者

Local实际11项覆盖已rename未sync的重试、4个sync点Error/Panic共8场、
真实Exit/TERM/KILL三场、完整key/digest、只读/零candidate/期限/内存不足
零FS、累计预算、escaped observer/sealed、相反锁顺序、独立reader和父目录
替换/symlink拒绝。原prepared消费只余1字节、generation保护和既有跨进程
消费者亦在直接范围重新执行。ignored child由父显式执行，不自算通过。

Engine5项从实际build/activate/public reclaim及WAL/Storage提交构造债务：
Renamed panic后第一代已移动，屏障Error必须pending=2、零新移动/bytes，
重试只计第二代，重开/同key重放不重复；其余覆盖空集零sync、过期零IO、
immutable拒写、逃逸独立reader最终释放及内部有效但Catalog digest不符。
完整0416矩阵本轮重新执行28+14+42+4=88场；不是复用旧候选分段成绩。
startup16包含真实持久索引回收→只读拒绝原位Reclaimed→可写重开重试、
rollback/catch-up/backup/restore、幂等与只读树不变；default18不包含故障
feature，不能与all-feature相加充当全产品或不同配置的独立用例总数。

本轮健康Retired消费者在candidate_open.rs:155的publish_and_open出现
DEADLINE_EXCEEDED；原build_ready的30秒贯穿bind/build/publish/open未改，
测试未到达整批回收与roundtrip断言。原12项默认并发组合结果保留。
同一实际程序的单项诊断82.26秒通过，证明该次实际roundtrip，不证明并发
组合根因已关闭。观察主机load约23～32，但不足以断言资源竞争就是原因。
下一步需逐段真实I/O/调度诊断与对应并发复核；不延长期限或挑绿。

## 身份、成本与门禁

每段都冻结受测HEAD/源码/文档及untracked集合，Cargo JSON绑定程序、命令/
工具链/持久mount、8GiB容量保护保留；全部具体handle已确认终态。
修改前及最终source/runner/实际all-feature程序SHA已复核。default程序由
Cargo真实Running路径绑定，测试结束及cross后SHA一致。报告为后续纯说明，
不把新文档HEAD冒充受测生产源码。

```text
all-feature Engine  74b1fab7e87c14c8e27cdc8d04d2a60f7ea9dfa628ebad954d2f45d91a48cfa1
default Engine      35adcecce7a83efc416175621c4c646cbaf77ea6f4f0d9a988182369ad84a30b
local.Ok52WBGE      d02cf8b1c34f9f737b8186b9194c3b900857765d4339103caba77e16987aedb5
local-corrected     59415abcb44bf52620849a9d4bec3c1538e4bdb545bd412593d66cb46e4c3e8d
local-fix           aae1f7625f0325ac071dcc3e10fa00f2583a470c52cd77d7e32411cc7fca29d3
engine-negative     eba6566142ecc7025047183443eb64ea7ec382f3919b4a581f76c9cadf3ec517
engine-fixed        ec9ee9f97e7814a90965367c818dd4f2ec660fbbd84e9b6bd7696877d37b83c5
completion          df3b795baad4c9bccd5efb29596fbf0fcd6f4f600a4f00fa2a15b915b56ded95
```

后六行是各阶段stages.log SHA；失败与补缺分别记账，不改写原终态。

Rust1.98.1、GCC14.2.0/原musl链、jobs2、默认并发、原cap/deadline不变。
TMPDIR在持久ext4 Virtual Disk，未用云服务器；cross非ARM64原生、虚拟盘
非物理HDD。矩阵本轮599.88秒，不能将调度wall或metadata减少6次外推吞吐
收益。失败后只补缺和单项诊断，未重复88场、workspace/production/全SDK/E2E。

原主线RecoveryPack 1ms失败、此Retired并发组合超时、全局债务、其他生命周期
组合、Ready收养、公开Retention HTTP/SDK/MCP、新主线L3与全部N均开放。
不满足可集成/可发布条件，execution_ready=false；原完整生产目标保持。
