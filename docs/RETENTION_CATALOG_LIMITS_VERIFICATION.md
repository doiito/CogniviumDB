# Retention目录硬限制验证

- 日期2026-10-09；先行设计1e49f02e / ADR-0435；实现15fe0dad
- 进程锁oracle补充设计4efa6b5d；测试修正b20519d2（生产代码不变）
- 状态：本单元L1/L2、strict/static/原cross通过；完整产品execution_ready=false
- 分支feat/retention-runtime-spi，尚未合主线；不替代原始全功能要求

## 实现与边界

独立limits模块定义四项有限默认值及checked policy，复用增量summary进行O(1)
准入；原父费用、WAL前准备对象及revision保护不变，增加完整policy快照绑定。
历史/config包含墓碑，Failed占live，Ready冻结替换不重复消耗逻辑槽位。
配置接入DatabaseConfig、daemon共通选项及JSON metrics，不做全表复制。

原私有replay先持续执行history/config和原父上限，允许Building/live过去峰值；
完整validated head后独占设回当前policy，在migration/Active安装/Ready前验证
终态；verify使用同一路径。Arc逃逸失败关闭，不另建未收费恢复目录。
policy不改变WAL/pack/provider/backup格式。公开生命周期编排仍未接线。

## 实际反例及终态

证据根均位于本分支target/verification，保留runner/完整命令、Cargo JSON、
程序SHA/归档及输入摘要；运行期间tracked输入、HEAD和runner冻结。

| 候选 / 证据根 | 实际handle / UTC终态 | 结果 |
|---|---|---|
| 72a1e014 / adr-0435.baseline.Tyg3OMLL | 44906 / 10:17:04 exit101 | 编译成功；真实Building上限1时第2条仍prepare成功并reserve，行为反例 |
| 15fe0dad / adr-0435.positive.UFVSnGpP | 73044 / 10:27:18 exit101 | 新Catalog9/Engine8/CLI3通过；实际daemon拒绝后旧oracle误要求跨进程LOCK字节不变 |
| b20519d2 / adr-0435.consumer-completion.5QiVCB4M | 40993 / 10:31:54 exit0 | 原失败精确补验、未运行L2及strict/static/原cross通过 |

原失败完整映射只有LOCK不同。原initialization代码在取得排他inode锁后写入
实际PID及换行；本单元未改锁语义。先补设计再只加强消费者断言：严格证明
旧LOCK为父PID、新LOCK为对应真实child PID，且其余全部路径/摘要相等。
无效CLI配置仍根目录不存在；有效配置成功verify也检查新owner及完整前缀。
不删除失败证据，不忽略任意其他文件，不修改原30秒进程期限或并发。

## 有效覆盖与调度

| 范围 | 成功 / 原始忽略输出 | 测试程序报告wall |
|---|---:|---:|
| Catalog全部 | 81 / 0 | 0.05秒 |
| Engine Catalog | 29 / 1 | 8.17秒 |
| Engine control读取 | 5 / 0 | 0.91秒 |
| Engine runtime | 15 / 1 | 14.75秒 |
| Engine recovery | 13 / 0 | 8.57秒 |
| Engine backup | 2 / 0 | 0.06秒 |
| daemon四项选项 | 3 / 0 | 0.00秒日志精度 |
| 显式actual-daemon进程 | 1 / 0 | 0.36秒 |

共149不同用例有效成功：新21（Catalog9、Engine8、CLI3、进程1），相关128。
Engine Catalog默认忽略的新增process已显式--ignored成功，不重复加算；
唯一未执行ignored为既有production-profile build-phase CPU A/B，不计成功。
L1子集已包含于L2，实际输出具名去重149。保留默认并发，不使用串行挑绿。

覆盖四项exact/one-over、非法policy/算术溢出、Failed及墓碑槽位、直接Ready
与冻结替换、prepared stale/policy变更、原父reserve/peak拒绝不变；原生提交
证明WAL/Storage/head/audit/receipt/全文件摘要不变。实际恢复分别拒绝四类
超额；两Building→Failed→Discard后以更低瞬态上限重启/verify/checkpoint/
backup恢复成功，随后新写受已seal当前policy限制。实际verify_stream超额拒绝
不改变在线目录，复制Arc禁止恢复目录提前发布。

Ready WAL测试使用既有合法逻辑binding夹具，不冒充完整Ready物理崩溃矩阵；
相关runtime真实构建/恢复消费者已运行，但完整公开流程仍开放。daemon执行
verify子命令，验证真实CLI/env配置和恢复，不冒充HTTP管理写E2E。

正向Catalog/Engine构建2.036/46.043秒、实际daemon11.038秒；仅process测试
修改后root构建32.039秒。L1一次、L2一次，进程原失败一次精确补验；只复用
经diff证明未变的Catalog/daemon程序和CLI结果，不重复全workspace/production/
SDK/MCP/E2E矩阵。严格Catalog1.035秒、root all-features11.037秒/default
10.037秒；fmt/架构/正式文档通过；原ARM64 cross12.037秒。这些是实测wall，
不是性能改善或P99/RSS认证。原反例编译成功与行为失败均有独立完整输出。

## 程序与环境身份

| 实际程序 | SHA-256 |
|---|---|
| 反例Catalog | 814d3b5b6a694d77ad379de9a320af0d52a9fd7dea3874c9606d3f4414668528 |
| 正向Catalog | 3a42075ec4b817298c6ef96458b9538745942fd581db24e2056ee20866c90cd6 |
| 首正向Engine | 64a1a35379b6cea2300d6d858f225f585b2903d5ca029de76d2fd40a76073f22 |
| 修正消费者Engine | 4920cc5706f0a1c0e5f8be989df6f541bc23a2e8fcf6873e01819805c695c140 |
| daemon选项测试 | 916b4e5fe3630579bc236bd1c3a1010ae9ca3907eeaf028ecfb2df998835ce1b |
| 实际daemon | ef31d6a53c9d467b39864adbe40cace092e8a3c0ffbb49d2c91538b17808a642 |

15fe0dad→b20519d2仅ADR及process测试；runner检查精确diff并核对原非Engine
程序SHA，Cargo JSON绑定新Engine。不将阶段结果拼作最终HEAD全产品L3。
归档保留被后续构建替换的真实旧程序，runner末尾核对全部实际程序。

Rust1.98.1(48a229ceaefd4985c50990b14116b6d856af0985)/LLVM22.1.8，原GCC14.2.0
及未改原musl交叉脚本；x86_64、jobs2、incremental0、8GiB容量保护。测试及
TMPDIR为持久ext4/dev/sdd1共享Virtual Disk，不是物理HDD认证。未使用云服务器，
未做专门磁盘清理，用户主worktree/.gitignore摘要仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 下一步与开放硬门禁

公开register/build/Ready单permit/短gate/幂等编排、激活/回滚/追平/回收与全部
SDK/MCP写接口、长稳注册窗口预检、完整Ready进程故障、原主线1ms/Retired间歇
根因、L3/production及全部N仍开放。raw输出复制/其余State费用未由本单元解决。
双原生/互换、物理HDD、空间压力/断电、30对性能/RSS/P99/fuzz/安全/长稳必须
按原要求完成，cross与短时虚拟盘测试不能替代。无release/合主线声明。
