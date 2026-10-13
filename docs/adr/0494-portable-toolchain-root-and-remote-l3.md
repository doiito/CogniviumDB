# ADR-0494：可移植固定工具链根与远程软件L3

- 日期：2026-10-12；状态：工具链根已实现/L2通过，八次远程L3均保留各自终态，第九次待执行
- 输入：ADR-0491失败、ADR-0493远程冻结二进制未复现
- 范围：测试基础设施与一次新的完整软件L3；不改变数据库产品行为/格式/API

## 决策背景

本机持续存在与本项目无关的高I/O负载，当前I/O full avg10曾达到84%以上；继续
启动完整L3不能形成可解释证据。获准的远程服务器为48逻辑CPU的x86-64、约
31 GiB内存和约1.5 TB可用ext4持久卷，ADR-0493已证明低负载时能正确运行冻结
ELF，但裸机缺少Rust/Cargo、Go、JDK和GCC 14.2.0。普通账户不能访问Docker，
也不采用特权账户猜测、系统安装或宿主目录改写。

现有`check-arm64-cross.sh`已经支持`COGNIVIUM_NATIVE_GCC_ROOT`和
`COGNIVIUM_RUST_BUILDER_ROOT`，但客户端SDK与Retention组合脚本仍硬编码
`/usr/local/gcc-14.2.0`。这使同版本工具链无法在普通账户的隔离目录复用。先
提供统一、失败关闭的native GCC根配置，再冻结新候选做远程原生构建L3。

## 共通工具链根设计

在`scripts/lib/gates.sh`增加单一`configure_native_gcc_14_2`函数：

1. 读取`COGNIVIUM_NATIVE_GCC_ROOT`；未设置时保持原默认
   `/usr/local/gcc-14.2.0`，本机和既有CI行为不变；
2. 根必须为绝对路径，`bin/gcc`与`bin/g++`必须可执行；
3. 两个编译器的`-dumpfullversion`必须精确为`14.2.0`，gcc target必须匹配
   `x86_64-*`；缺失、相对路径、错误架构或版本一律在任何Cargo/SDK动作前失败；
4. 校验成功后只导出`CC`与`CXX`，不修改PATH、linker flags、feature或profile；
5. `check-client-sdk.sh`与`test-retention-control-clients.sh`只调用该函数，不再
   重复路径逻辑。ARM64脚本继续用已有两个root变量和自身架构/版本校验。

新增工具测试用临时假编译器覆盖默认/显式根、路径含空格、相对根、缺失g++、
错误版本和错误target；同时保留真实默认GCC与原ARM64交叉门禁。测试不得用
`/tmp`，放在项目持久`target`下。该变化是测试基础设施能力，不降低任何版本或
架构门槛。

## 非特权远程环境

远程只使用普通账户专属目录，不安装系统包、不访问Docker socket、不写
`/usr/local`或`/base-devp`。本机在稳定准入后制作分层、内容寻址的只读包：

- Rust/Cargo 1.98.1及x86-64、aarch64标准库；
- native GCC 14.2.0和固定ARM64 musl GCC 14.2.0工具链；
- Go 1.24.2、JDK 17.0.16、Node 22.14及npm运行文件；
- 不含Cargo凭据的离线registry、项目实际Python wheelhouse及TypeScript
  `node_modules`；
- 当前受跟踪源码和legacy writer受跟踪源码快照，不上传工作树未跟踪文件、
  Git凭据、SSH材料、云账户、构建`target`或其他项目数据。

源码快照必须保留mode/symlink，并在远端创建最小本地Git仓库；`git write-tree`
须分别精确匹配冻结产品tree和legacy tree。每个包在制作后、上传后、解包前后
校验SHA-256和成员清单；禁止绝对路径、`..`、设备节点、FIFO、socket及越界
symlink。远端目录已存在即失败，不覆盖或自动删除。所有构建、TMPDIR、Cargo/
Go/npm/Python cache及证据位于同一ext4持久根，禁止`/tmp`或tmpfs。

远程runner显式设置两个工具链root和固定语言运行时PATH，验证：

- Rust/Cargo 1.98.1及commit identity；
- native/ARM64 GCC target与14.2.0版本；
- Go/JDK/Node/Python版本和所有工具二进制SHA；
- 源tree、lockfile、离线依赖清单、legacy tree、可用空间和双向loopback；
- 所有Cargo命令保持`--locked --offline`，语言包安装/构建也禁止联网。

## 完整L3顺序与运行期观测

冻结新候选后只执行一次从零顺序链，不续接0491或拼接0493：

1. preflight、loopback、fmt、architecture、formal-docs、gate-tools；
2. workspace/all-target/all-feature严格Clippy、完整测试编译和默认并发测试；
3. ARM64全workspace/all-target/all-feature交叉门禁；
4. production全workspace构建及daemon/MCP制品绑定；
5. 五SDK、C ABI sanitizer、MCP合同和五SDK daemon E2E；
6. 完整Retention控制、publication faults、legacy writer；
7. normal/zstd/lz4/portable及组合、filtered及portable-filtered八daemon E2E；
8. MCP E2E和最终源/工具/依赖/制品/容量/证据复核。

全链启动前按ADR-0491阈值取得12个间隔10秒的连续有效PSI样本；workspace实际
测试、客户端/Retention进程组合和daemon E2E组开始前分别重新准入。每个阶段
由独立进程组执行，并由独立轻量monitor每秒记录CPU/memory/I/O PSI、load、
wall与子进程存活，每10秒记录容量。远端cgroup不可写，因此全机PSI无法严格
拆分本任务与外部任务：运行期越线只标记`pressure_observed`，不能自行声称外部
污染；测试通过仍有效，测试失败则保存`failure_with_pressure_context`并另行
诊断，不自动重跑。准入越线会清零，等待超时退出75且测试不启动。

runner、monitor和manifest必须使用相对路径与脱敏命令表示；服务器地址、账户
和认证材料不得进入Git或公开证据。任一阶段非零即fail-fast、回收进程组并封存
证据；不放宽deadline、默认线程、资源cap或测试矩阵，不循环碰绿。

## 裁决与边界

只有同一源tree、runner与工具包的一次完整顺序链全部退出0，才记录该新候选的
`software_l3_pass=true`。远程x86-64从源码构建属于有效软件L3，也提供ARM64
交叉编译证据；它仍不是原生ARM64执行、x64/ARM64双向制品互换、物理HDD性能、
规模/RSS/P99、安全、断电或24h/7d/30d长稳认证。远端块设备为虚拟逻辑卷，
不得称物理HDD。全部N门禁继续开放，`execution_ready=false`。

## 工具链根实现终态

实现提交`dee136ce118bdd8a8154a520ce8e4ae29ee1145d`按本设计在共通gate helper
交付45行失败关闭解析器，两个消费者各用一行调用；新增91行专项脚本并接入既有
gate-tools。显式根支持空格但必须为绝对路径，gcc/g++均须可执行、版本精确为
14.2.0且target一致为x86-64。默认未设置时仍解析到原本机路径。

专项覆盖默认真实编译器、显式可迁移根、相对路径、缺失g++、错误版本、错误及
不一致target；完整gate-tools及架构/正式文档/格式门禁通过。五语言SDK首次因
执行沙箱禁止loopback在Rust HTTP合同处7通过/6失败并退出101，该环境拒绝原样
保留；在同一提交获得真实socket权限后，Rust 69项、Go普通/race、Java合同/TLS、
Python 323通过/1显式skip、TypeScript 80通过/1显式skip及可复现离线打包均通过。
固定ARM64 GCC 14.2.0全workspace/all-target/all-feature交叉检查以4分58秒退出0。

以上只关闭工具链根功能单元L2。远程环境包、远程从源码完整L3及本ADR列出的
全部N门禁仍未执行，不能因工具链可迁移而提前记为软件L3通过。验证见
[工具链根记录](../PORTABLE_TOOLCHAIN_ROOT_VERIFICATION.md)和
[结构化摘要](../evidence/portable-toolchain-root-0494.json)。
