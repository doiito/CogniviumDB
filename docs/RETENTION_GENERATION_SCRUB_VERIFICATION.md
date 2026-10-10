# Retention原生代际scrub验证

- 日期：2026-10-10；原生专项通过，相关L2两项失败未关闭
- 设计：077238d4，[ADR-0453](adr/0453-native-retention-generation-scrub.md)
- 实现：9ec92ba2；测试修正/补充29213b43、3f752559
- 最终受测源码：3f752559；后续说明文档不改变该程序身份
- 分支：feat/retention-runtime-spi；未合主线/未发布，execution_ready=false
- 用法：[显式完整校验](RETENTION_GENERATION_SCRUB.md)

后续ADR-0455已独立实现并验证HTTP scrub，见[HTTP专项](RETENTION_HTTP_SCRUB_VERIFICATION.md)。
下文保留3f752559原生单元当时的结果与未接线快照，不重写旧失败或程序身份。

## 范围与模块

control-api的inspection合同、Engine共通inspection准备会话、scrub编排与
收据分模块实现；engine.rs仅薄导出，各源文件不超过3000行。沿用factory SPI、
原ArtifactStore代际锁、父内存、device read-only observer、非排队permit和
run_engine错误语义，没有按provider名称分支或复制CRC/codec/hash实现。

每次完整重开并校验真实不可变base，provider保持真实读pin直到最终Catalog
目标复核。响应明确scope=base_artifact，不证明当前overlay、全部authority
历史或全库健康。Ready/Active/Retired及只读副本可用；不写WAL/audit/outbox/
Catalog、不安装/修复/回收、不清fence。HTTP/SDK/MCP新scrub尚未接线。
本次没有变更依赖、持久格式、原硬预算/deadline、默认并发或故障场景数量。

## 环境与完整证据

本机Rust1.98.1/GCC14.2.0，原ARM64 musl交叉链；jobs2/incremental关闭、
8 GiB容量保护，TMPDIR和数据在持久ext4。共享Virtual Disk不是物理HDD认证。
未上云或专门清盘，main工作树用户.gitignore摘要仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

下面目录均位于本功能工作树target/verification，保留源码/runner SHA、真实
命令/stdout/stderr、阶段wall与程序归档。运行期间冻结HEAD及tracked输入。

| 目录 / 源码 | 真实终态 |
|---|---|
| adr-0453.l1.DvtqvSmq / 9ec92ba2 | handle95001，09:56:21 UTC exit101；DTO4通过，原生15通过/1失败：响应owner存活时错误要求父费回到基线 |
| adr-0453.l1-fix.G3PpUg3v / 29213b43 | handle78623，10:02:34 UTC exit0；精确三项通过：父费生命周期、头/尾篡改和恢复、Reclaimed零I/O拒绝 |
| adr-0453.l2.kY6CyNjv / 29213b43 | handle83007，10:29:18 UTC exit101；Clippy发现DTO测试Default后字段赋值，后续未执行 |
| adr-0453.l2-final.uN6i7Qm9 / 3f752559 | handle18024，10:36:02 UTC exit101；strict通过，DTO21/runtime16通过，paged114通过/2失败 |
| adr-0453.l2-resume.7doNUjEj / 同3f752559 | handle96599，11:30:50 UTC exit1；只续未执行阶段：artifact173、control78、runtime29及四HTTP通过；静态/default/cross通过；末态clean检查被本runner生成的Python缓存触发 |
| 同resume的postflight.sh / 同3f752559 | handle63820，11:32:49 UTC exit0；仅核验原输出、去重清单、源码/程序/runner与gzip归档身份，不重跑产品；明确module_l2_passed=false |

首个失败仅修正测试父费断言：收据存活时retained基线+2048，drop后父/子账户
均回基线。补验实际data尾字节损坏而不只header；还原字节后新scrub重新成功。
Reclaimed由原WAL Catalog事件构造，并非交付公开物理回收API。Clippy只作
等价初始化修正，不屏蔽告警。9ec92ba2至最终产品源码未改，差异仅测试/说明。

续跑的daemon-profile诊断import生成了唯一cargo_artifact.cpython-311.pyc。
确认来源后将其整个缓存目录移动到resume/runner-python-cache保留，无删除；
tracked输入/程序/runner摘要全部一致。postflight禁止写Python bytecode并确认
工作树恢复干净。原exit1不重写，不能以末态核验冒充另一轮产品回归通过。

实际程序SHA-256，gzip解压摘要已独立核验：

```text
3f752559 Engine  320c5eb30ffbf42baab933949fe7dd8283d0314d71cc569a1197647a753407e1
3f752559 daemon  c4693bff98ff279d3baa90259263bdd3d1dd8518e53de4e9ad832d6d52041c0e
```

Engine为dev/all-features测试程序；daemon是普通默认服务features/dev，实际
Cargo证据确认opt0、debug assertions及overflow checks，且无fault-injection/
hdd-benchmark/fuzzing。正常依赖图门禁通过，不将测试程序features当生产配置。

## 去重结果与行为

postflight逐个解析主harness终态并核对唯一case：**435不同用例通过，2失败，
10 ignored**。21新增通过（DTO4、原生17），414相关通过；L1子集不重复相加，
嵌套WAL/进程场景不单独累计。

| 模块 | 通过 / 失败 / ignored | 实际执行秒 |
|---|---|---|
| control-api | 21 / 0 / 0 | 0.00 |
| retention-runtime crate | 16 / 0 / 0 | 0.00 |
| retention-paged | 114 / 2 / 0 | 192.53 |
| index-artifact-local | 173 / 0 / 7 | 157.27 |
| Engine retention_control 默认并发 | 78 / 0 / 2 | 102.82 |
| Engine retention_runtime 默认并发 | 29 / 0 / 1 | 5.31 |
| 实际HTTP read/write/build/switch | 4 / 0 / 0 | 合计2.59 |

原生17覆盖实际Ready/Active/Retired/空base、每次真实读、父费与无文件变化、
头/尾损坏、共享pin/独占claim、目标漂移与无关提交、错误/unwind释放、fence
不清除及只读副本。反例还覆盖权限/代号/生命周期/未知目标、expired/零/超硬
配置、低于声明字节、metadata失败、permit/state忙及原父账户耗尽。

DTO覆盖closed JSON、未知/重复/类型/溢出、精确u64::MAX、缺省/非零/7天边界。
原Engine控制组合保留真实WAL Error/Panic及独立Exit/TERM/KILL恢复；四HTTP
只验证已有管理消费者与本轮Engine兼容，不是新HTTP scrub E2E。

root严格检查14.39秒；支持四crate测试编译19.23秒；普通daemon编译40.07秒；
原ARM64 cross16.54秒。执行、编译及审批等待分开，不将wall当产品性能。功能
稳定后只执行一次必要L2，失败后仅续未执行阶段；没有重复workspace/production/
全SDK或全配置E2E。分页和artifact全模块明显扩大本轮成本，后续影响清单应
优先明确prepare_open/range/pin直接合同，而不是默认扩为全部build/recovery。

## 两项失败：未关闭

```text
cognivium-retention-paged::build::external::tests::four_table_external_generation_is_sequential_and_tracker_complete
cognivium-retention-paged::factory::build_tests::recovery::actual_build_scope_expiry_keeps_debt_recoverable_without_extending_the_old_deadline
```

第一项真实构建超过30秒，返回DEADLINE_EXCEEDED；第二项1秒原期限在预期的
首个source replay前到期，source.calls>4断言失败。上述源码本轮未改，失败
仍真实存在。观察时宿主I/O PSI约75%～80%，剩余线程等待jbd2_log_wait_commit；
这些只是竞争线索，不能宣称已确定完整因果、硬件故障或代码无缺陷。

不以其他模块通过、隔离重跑或降低默认并发冲销。未重跑这两项碰运气；下一步
先取原期限下的精确失败/阶段sync与等待证据，区分到期夹具到达性和生产I/O
慢尾，设计修正后只补受影响L1/L2。此次完整相关L2不通过，候选不可宣称可集成。

独立公开catch-up/reclaim、HTTP/五SDK/MCP scrub、稳定批次L3/production、
历史间歇根因、双原生/互换、物理HDD、30对/质量/RSS/P99、安全/fuzz/长稳
仍开放。当前不合主线或发布，不以交叉编译替代ARM64原生或物理介质认证。
