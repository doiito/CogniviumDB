# 测试与发布门禁

测试触发频率及影响范围遵循[分层回归策略](REGRESSION_STRATEGY.md)与ADR-0405：
小改动L0/L1、功能单元L2、稳定功能批次/发布L3，非功能门禁按相关风险集中验收。
下文列出各领域的覆盖合同和命令，不要求每次小提交全部重跑；原期限/预算、
默认并发、样本数量和双原生/物理介质认证要求不降低。

日常迭代先跑精确单元/原失败；局部收敛后补受影响target严格检查，不在每次
编辑后跑整个crate或verify.sh。高风险功能的直接消费者仍及时验证。
当前CI仍每次push/PR执行完整双原生quality，自动分层尚未实施；不要把手工
调度策略误认为workflow已自动减少运行次数。

执行前按[日常执行卡](REGRESSION_STRATEGY.md#日常执行卡)选择范围并登记升级理由；
模块闭环运行受影响E2E，稳定集成才运行全客户端/全配置矩阵。

稳定Retention控制客户端批次使用`./scripts/test-retention-control-clients.sh`，
已接入verify.sh与CI双原生quality各一次：同源实际程序覆盖14项HTTP/五SDK/MCP
读取、管理写、切换与TERM合同。默认普通服务features/production优化，Engine
harness dev/all-features；显式`--profile dev`只作功能验证。要求干净冻结HEAD、
锁定TS依赖和持久数据根；inventory与结果闭合，0项/ignored不能绿，证据保留。
不是日常小改动必跑链，当前39不同工具/实际合同及初轮特性缺陷见
[组合门禁验证](RETENTION_CONTROL_CLIENT_GATE_VERIFICATION.md)。本地最终只执行
dev分支，完整L3/N与远程双原生未关闭；原产品期限/预算/场景不变。

ADR-0432 Go/Java新读取及真实daemon重启专项已通过，162可枚举不同列项与
原Java合同、候选/补验边界见[Go/Java验证](RETENTION_GO_JAVA_VERIFICATION.md)。
日常只跑受影响语言：Go全部tests/vet/race（fixture cwd为sdk/go/cogniviumdb），
Java --release 8/-Xlint:all/-Werror、class major52、ClientContractTest及
RetentionContractTest；后者逐项打印PASS，不将main成功冒充未列举覆盖。
真实入口为
`api::retention::tests::process::sdk_native_languages::actual_go_and_java_read_catalog_and_reject_restart_cursor`，
须绑定Cargo实际daemon、Go live绝对程序、Java绝对runtime及编译class目录到
COGNIVIUM_RETENTION_READ_DAEMON/GO/JAVA/JAVA_CLASSES，以--ignored --exact执行。
补丁仅变SDK时可逐项验证Rust输入与实际程序SHA不变再复用，不重跑其他SDK；
最新补验未重复Rust strict/cross。原Go live跳过不是本读取E2E证明，
最低运行时/双原生/物理HDD/完整生产认证仍开放。

ADR-0431 Python sync/async与TypeScript新读取已专项通过，137不同用例及失败/
源码/制品边界见[语言SDK验证](RETENTION_LANGUAGE_SDK_VERIFICATION.md)。仅对
受影响两语言升级完整回归/打包，不运行无关五SDK和workspace整链。
真实入口为
`api::retention::tests::process::sdk_languages::actual_python_sync_async_and_typescript_read_catalog_and_reject_restart_cursor`，
普通运行ignored；须显式绑定Cargo实际`COGNIVIUM_RETENTION_READ_DAEMON`、
Python/Node绝对程序`COGNIVIUM_RETENTION_READ_PYTHON`/`COGNIVIUM_RETENTION_READ_NODE`
及已冻结编译SDK根`COGNIVIUM_RETENTION_READ_SDK_ROOT`，以`--ignored --exact`
执行才计覆盖。本轮已真实执行，不代替production、最低运行时或原生ARM64。

ADR-0430 Rust SDK/MCP新增读取20新/44相关共64唯一用例专项通过；首次strict
失败、等价style后6项精确重测及源码范围见
[客户端验证](RETENTION_CLIENT_MCP_VERIFICATION.md)。相关模块回归不触发
全workspace/production/全部SDK。新真实进程用例
`api::retention::tests::process::client_mcp::actual_rust_client_and_mcp_read_replayed_catalog_and_fail_closed_after_restart`
在普通inventory为ignored；必须绑定真实Cargo源码的绝对路径
`COGNIVIUM_RETENTION_READ_DAEMON`和`COGNIVIUM_RETENTION_READ_MCP`，再
显式`--ignored --exact`执行。本轮已实际执行，但不是production或原生ARM64。

ADR-0429公共读取新26/相关107通过，具体分层、源码与首次失败保留见
[验证](RETENTION_PUBLIC_READ_VERIFICATION.md)。真实进程用例为
`api::retention::tests::process::actual_daemon_serves_replayed_catalog_and_rejects_prior_process_cursor`，
普通运行ignored；须提供同冻结源码Cargo JSON绑定的实际daemon到
COGNIVIUM_RETENTION_READ_DAEMON，以`--ignored --exact`显式执行才能记通过。
本轮是test/dev功能证据，不代替production、SDK/MCP、性能N或原生ARM64。

ADR-0428使用逻辑`lifecycle::tests`、Catalog `tests::continuations`及MAC固定
字段oracle、Engine `retention_catalog_tests::public_read_foundation`验证读取
基础；新14/相关94通过、1 child入口ignored，两种strict/static/原cross
通过，见[读取基础验证](RETENTION_READ_FOUNDATION_VERIFICATION.md)。本步没有
公开HTTP/SDK/MCP接线，不把私有Engine消费者计作公开E2E或全产品L3/N。

ADR-0427的`io::timeout_tests`覆盖准入前/交付前超时、队列所有权、原observer
退款和cap、取消及释放唤醒。新增8项与原governor102/RecoveryPack21/WAL46
分别通过；L2只排除刚通过的新增8项，未修改或跳过原namespace1ms用例。
两种strict/static/原cross通过，见[计量记录](ADMISSION_TIMEOUT_ACCOUNTING_VERIFICATION.md)。
单次namespace通过不抵消原组合失败；本轮未跑无关Engine/SDK/E2E或L3/N。

ADR-0424后台purge专项覆盖Local `quarantine_sweep::background_tests`、API可选
能力拒绝、Engine `artifact_purge::tests`、daemon `artifact_purge_options::tests`，
以及`tests/background_purge_e2e.rs`的真实daemon HTTP/重启/自动worker。
实际新增21/相关59项分阶段取得有效结果，见[后台专项记录](BACKGROUND_ARTIFACT_PURGE_VERIFICATION.md)；
只补原失败和受影响范围，不将其称为全workspace/production/L3或性能认证。
默认disabled和全部N边界见[运维](BACKGROUND_ARTIFACT_PURGE.md)。

ADR-0425使用Local `quarantine_inventory::tests`验证普通隔离计量、rename前拒绝、
损坏拓扑/期限/sealed账户；配合原claim/preparation/recovery与实际Engine债务、
回收及损坏索引启动消费者。新增5/相关48项取得有效结果，见[清单验证](QUARANTINE_INVENTORY_VERIFICATION.md)。
原2048后台专项、全CLI/SDK和完整产品链不因这个局部修正重跑；L3/N仍按批次验收。

ADR-0426后台保护专项验证Local `quarantine_sweep::protection_tests`、原background/
borrowed/owned和generation消费者、实际Engine维护及daemon worker。由于改变
跨窗口锁和原父费用，本轮保留原32/2048后台样本及work1/7/64合同；新增6/相关68
分别通过。移除无调用包装只补strict/static/cross，不重复已通过73项，见
[保护专项](BACKGROUND_MUTATION_PROTECTION_VERIFICATION.md)。原生ARM64、HDD、完整L3/N未关闭。

长期隔离清理游标按[ADR-0423专项](OWNED_QUARANTINE_SWEEP_VERIFICATION.md)验证
原store释放后的Send/'static续跑、原父extra fee准入与释放、共享故障hook、
累计完整屏障收据和sealed账户拒绝；借用/sync及实际Engine消费者执行一次L2。
该专项不启动全产品链，也不证明后台公平周期或物理HDD性能。

ADR-0367真实模型服务专项与Engine专项共用显式入口：
`bash scripts/test-sparse-real-model.sh ABSOLUTE_ASSET_DIR EXISTING_PERSISTENT_TEST_ROOT`。
ADR-0374要求原生加载前完整退出遥测，脚本为子进程设置`ORT_DISABLE_TELEMETRY=1`；手动运行任何真实模型
测试或启用稀疏模型的服务时也必须在启动前设置。缺失或非规范值按`SPARSE_NATIVE_PRIVACY`失败关闭，不依赖CI标记。
脚本顺序执行两项ignored测试，缺少资产失败，不下载模型、不回退假producer；
普通workspace仅执行ready日志身份单元，不把两项ignored算作通过。
真实HTTP专项使用Cargo构建的daemon、公开Rust SDK和管理HTTP合同，覆盖配置CLI/env、认证、
tenant隔离、build/activate/replay、delta/upsert/delete、replacement/rollback、FullArtifact与重启/备份恢复。
普通命令得到test/debug功能证据；production-profile需另外运行
`cargo test --locked --offline --profile production --test sparse_real_model -- --ignored --exact real_offline_sparse_daemon_http_acceptance --nocapture`，
并提供相同资产/持久根环境变量，不能用production build或无模型E2E代替。见[服务专项记录](REAL_SPARSE_MODEL_HTTP_VERIFICATION.md)。

工作区统一钉住Rust 1.98.1；运行`./scripts/check-rust-toolchain.sh`会同时核对
当前rustc/Cargo、所有Cargo manifest、CI及Docker构建镜像的精确版本，并由
`./scripts/check-architecture.sh`强制调用。没有官方指定的Rust LTS工具链；
版本选择和历史报告边界见[ADR-0253](adr/0253-unified-rust-toolchain.md)。
正常测试临时数据应通过`TMPDIR`指向持久卷；只有测试拒绝`/tmp`的负向夹具
允许显式使用该路径，其结果不能作为HDD性能数据。
C ABI门禁的C11/C++17头文件、shared/static及sanitizer编译必须遵循显式`CC/CXX`；本机固定GCC目录没有`cc`别名，
不能仅靠PATH选择。未设置时保留`cc/c++`的CI默认；无效显式工具路径必须失败，不能静默换编译器。

ADR-0363共用离线配置入口按[设计](adr/0363-shared-offline-sparse-runtime-configuration.md)验证：
`cargo test --locked --offline -j 2 --lib --all-features config::`覆盖严格schema、规范身份和有界文件读取；
daemon全部CLI单元、soak的`runtime_config::`、`learned_sparse_options::`和`supervisor::tests::`覆盖一致接入与参数转发。
`cargo test --locked --offline -j 2 --test soak_product_process --all-features`运行真实命令、CLI/env优先级、
非法配置零发布、计划漂移在accelerator/report恢复前拒绝以及匹配后的正常恢复；配置示例仅含占位身份，不能用作真实推理证据。
控制组件的`tests::report_admission`还覆盖写锁持有、错误/panic释放、完整/截断pending与已封存清理拒绝。
操作入口见[离线运行时配置](LEARNED_SPARSE_RUNTIME_CONFIGURATION.md)；真实模型、质量/RSS、第八槽、物理介质和双原生长期门禁仍开放。

长稳Process Executor执行`cargo test --locked --offline -j 2 -p cognivium-soak-process --all-targets --all-features`。
ADR-0361要求持续可读/EINTR的确定性工作量上限、固定exit/pipe事实的严格裁决、真实高频双pipe与TERM/KILL/wait、
以及包含耐久请求发布的公共入口时限。默认并发重复20轮，首次失败即保留日志，不降低1秒/2秒门槛。
串行和系统调用追踪仅用于诊断，不替代默认并发或性能证据；当前状态见[管道有界工作验证](SOAK_PIPE_DRAIN_VERIFICATION.md)。

ADR-0362的隔离分支`feat/sparse-pipeline-identity`实现`fcbbf6fa`补充完整推理配置身份门禁：
六个sparse/API/runtime组件127项通过、1项性能测试忽略；`cargo test --locked --offline -j 2 --lib --all-features sparse`
执行15项Engine projection、mutation与启动准入回归。规范字节golden、pipeline漂移、资源归零及artifact重开必须同时通过；
精确错误拒绝不能以任意I/O/预算错误代替。strict Clippy与固定GCC ARM64交叉通过，但不等于原生推理、质量或主线合并验收。
详情及日志见[完整管线身份验证](SPARSE_PIPELINE_IDENTITY_VERIFICATION.md)。已通过`eed603a3`合入主线，
与控制格式身份一起按[组合验收记录](IDENTITY_INTEGRATION_VERIFICATION.md)重新验证；不将分支结果计作组合通过。

Typed pack v2 字段裁剪门禁设置持久非 tmpfs 的 `COGNIVIUM_TYPED_EXTENT_ROOT` 和尚不存在的 `COGNIVIUM_TYPED_EXTENT_REPORT`，执行 `cargo test --locked --offline --profile production -p cognivium-storage-columnar format_v3::typed_extent_bench::persistent_typed_extent_ab -- --ignored --exact --nocapture`。它用 30 对交替样本比较完整 pack 读取/全字段 decode 与生产 header+目录+单字段 extent 路径，逐样本核对实际 source calls/bytes，并保存 wall、线程 CPU、进程 I/O 与 paired 区间。warm 虚拟盘结果不替代物理 HDD cold/warm、混合干扰或双原生认证；详见 [Typed Extent 验证](TYPED_EXTENT_VERIFICATION.md)。

Typed 候选续扫门禁设置持久非 tmpfs 的 `COGNIVIUM_TYPED_CONTINUATION_ROOT` 和尚不存在的 `COGNIVIUM_TYPED_CONTINUATION_REPORT`，执行 `cargo test --locked --offline --profile production -p cognivium-storage-local typed_scan::continuation_bench::persistent_typed_continuation_ab -- --ignored --exact --nocapture`。它对 Raw、adaptive LZ4-fast 与 adaptive Zstandard level 1 各执行 30 对交替 warm 样本，比较原子全量重扫与第二个 128-candidate continuation 页，逐次核对 authority oracle、游标整组跳过、source early-stop、source/process I/O 与 paired wall 区间。虚拟持久盘只认证算法和逻辑 I/O，不替代物理 HDD cold/warm、维护干扰或原生双架构认证；详见 [Typed Continuation 验证](TYPED_SCAN_CONTINUATION_VERIFICATION.md)。

## 版本化 Agent Memory 联合检索（ADR-0086）

单元/集成测试覆盖旧无 `event_time` 兼容、历史 system interval、TTL 边界、tenant、四种 kind、text any/all、event-time 半开区间、确定性排序、候选预算/deadline、wrong-domain 与可能截断完整回退，以及 `memory-fulltext`/`memory-temporal` 的 commit 水位、BM25/Scalar build/activate/rollback/restart。真实 HTTP E2E 在仓库 `/dev-data/.../target/e2e-tmp` 持久路径验证 current 联合索引、历史 authority scan、重启后持久 generation 和权威 examined 数；Rust/Go/Java/C ABI contract 同步验证 search wire。

本地 x86-64 必须通过 `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`、`cargo test --locked --workspace --all-targets --all-features`、production all-target/all-features build、architecture/formal-doc、SDK/ABI 和完整 E2E。CI 的 `ubuntu-24.04` x86-64 与 `ubuntu-24.04-arm` 原生 ARM64 job 执行同一组阻断门禁，并在编译前同时核对 kernel machine 与 Rust host；两个跨架构backup consumer也执行相同自证。缺少 ARM64 sysroot 的本地 cross compile 失败不能算产品失败，也不能算 ARM64 通过。100k默认配额30对性能报告已完成；1m、物理 HDD cold/warm或其他矩阵未执行时，功能可用不等于对应性能验收完成。详见 [Memory 检索验证记录](MEMORY_RETRIEVAL_VERIFICATION.md)与[双原生架构门禁验证记录](NATIVE_ARCHITECTURE_GATE_VERIFICATION.md)。

本机固定编译工具链位置如下，禁止凭`PATH`或通用`CC`猜测：

- 原生x86-64 GCC根：`/usr/local/gcc-14.2.0`；其中`bin/gcc`不是ARM64编译器；
- Rust musl builder根：`/base-devp/rust-builder-linux-musl-14.2.0`；
- ARM64 C/C++/archive工具：builder根下`aarch64-linux-musl/bin/aarch64-linux-musl-gcc`、`g++`和`ar`。

本地ARM64源码/依赖图诊断统一运行`./scripts/check-arm64-cross.sh`。脚本先验证原生和交叉编译器的machine，再把目标专用
`CC`/`CXX`/`AR`/linker显式传给Cargo并执行locked、offline、全workspace/target/feature检查。不要直接把
`/usr/local/gcc-14.2.0/bin/gcc`设置成`CC_aarch64_unknown_linux_gnu`；那会让x86汇编器错误处理ARM64汇编。该脚本成功仍只是
交叉编译诊断，不能替代原生ARM64测试、NEON运行时差分、跨架构互换或性能门禁。

MCP 门禁使用 `./scripts/check-mcp-server.sh` 执行locked/offline测试、strict Clippy、production build、配置失败关闭、secret脱敏及stdio协议互操作；`./scripts/test-mcp-server-e2e.sh`在仓库`target/mcp-e2e/`持久路径启动真实production daemon，并验证discover、乱序JSON-RPC响应关联、工具清单、query转发、stdout纯净、stderr审计与停机verify。该E2E不是性能测试，不得外推HDD或吞吐结论。

MCP真实进程资源门禁设置尚不存在、非tmpfs的`COGNIVIUM_MCP_PROCESS_ROOT`和
`COGNIVIUM_MCP_PROCESS_REPORT`，执行`./scripts/test-mcp-server-performance.sh`。默认以production profile分别启动
30个独立子进程，每个进程处理2,048个stateless discover或4,096个带4 KiB padding的饱和query；测试记录每个进程
独立idle/peak `VmRSS/VmHWM`、fault、CPU tick、process I/O、stdio字节和wall分布，并由进程外延迟HTTP oracle证明
上游峰值不超过8、成功/`SERVER_BUSY`响应集合完整且secret不进入stderr。报告来自shared-host stdio/loopback路径，
不是数据库吞吐、远程transport、物理HDD或长稳结论；详见[ADR-0337](adr/0337-mcp-real-process-rss-and-throughput-gate.md)。

MCP coverage-guided fuzz使用独立`fuzz/` workspace和钉住的`cargo-fuzz 0.13.2`/`libfuzzer-sys 0.4.13`。
先将`COGNIVIUM_MCP_FUZZ_ROOT`与`COGNIVIUM_MCP_FUZZ_REPORT`设为同一持久非tmpfs设备上尚不存在的路径，
再执行`./scripts/test-mcp-server-fuzz.sh`。runner精确核对`nightly-2026-09-04`对应的Rust
`1.100.0-nightly` commit/LLVM 23.1.1，
对`mcp-framing`和`mcp-json-validation`分别执行默认1,000,000次ASan instrumented run，并要求
coverage counter、精确execution数、进程树RSS、corpus摘要和零failure artifact。LSan默认开启；只有无法
ptrace的受限本地容器可显式设`COGNIVIUM_MCP_FUZZ_DETECT_LEAKS=0`，且该报告不得代替默认LSan开启的
x86-64/ARM64原生定时job。详见[ADR-0338](adr/0338-mcp-coverage-guided-fuzzing.md)。

Authorization解析器fuzz复用同一进程监督与证据格式。将`COGNIVIUM_AUTH_FUZZ_ROOT`和
`COGNIVIUM_AUTH_FUZZ_REPORT`设为同一持久非tmpfs设备上的新路径后执行
`./scripts/test-authorization-fuzz.sh`；默认对token、OIDC config/Discovery及JWKS/cache三个生产
harness各执行1,000,000次、最大输入1 MiB。`./scripts/test-oidc-miri.sh`另在持久root运行严格
provenance/alignment的纯解析与freshness/backoff测试。两个入口都固定`nightly-2026-09-04`身份并要求与native host
匹配的GCC 14.2.0；本机显式关闭LSan只能记smoke，不能替代每周x86-64/ARM64原生ASan+LSan/Miri。
详见[ADR-0513](adr/0513-oidc-adversarial-nonfunctional-and-parser-fuzz.md)。

Format 1.3六文件对抗性格式门禁执行`cargo test --locked --offline -p cognivium-index-vector-paged --test format_1_3_mutation_gate`。健康语料必须由真实External provider和仓库持久路径上的LocalArtifactStore生成；2,034个固定case会重算外层文件/Manifest摘要后覆盖六文件分层bit、header极值、截断/扩展、随机替换和文件拓扑，并单列外层信封不一致。所有case必须由正式Provider open失败关闭、无panic且不超过读取硬上限，case数和语料摘要固定。该确定性门禁不冒充长期coverage-guided fuzz或物理HDD性能，详见[验证记录](VECTOR_FORMAT_1_3_MUTATION_VERIFICATION.md)。

Format 1.3百万规模门禁需设置非tmpfs的`COGNIVIUM_FORMAT_1_3_SCALE_ROOT`和尚不存在的`COGNIVIUM_FORMAT_1_3_SCALE_REPORT`，执行`cargo test --locked --offline --profile production -p cognivium-index-vector-paged --test format_1_3_scale_performance format_1_3_million_scale_rss_and_persistent_media_gate -- --ignored --exact --nocapture`。默认形状为1,000,000×64、256 partitions、100,000训练样本、12 iterations、30 queries；低于默认值只标记smoke。测试以独立build/query子进程记录RSS/HWM，验证O(1)输入、来源投影复核、多run/merge、六文件、FullArtifact重开、自命中和资源归零。物理认证还要求显式certify、独占主机、cold/warm协议、clean tree、可证明旋转介质和非零读写sector；详见[验证记录](VECTOR_FORMAT_1_3_SCALE_VERIFICATION.md)。

resident A/B需设置非tmpfs的`COGNIVIUM_MEMORY_SEARCH_ROOT`、尚不存在的`COGNIVIUM_MEMORY_SEARCH_REPORT`以及`COGNIVIUM_MEMORY_SEARCH_RECORDS=10000|100000`，执行`cargo test --locked --offline --profile production --lib engine::memory_bench::persistent_memory_search_index_scan_ab -- --ignored --exact --nocapture`。它真实构建/发布/打开持久BM25制品，再做30对scan/index交替样本并保存环境、原始数组、P50/P95/P99、配对区间、正确性digest、process I/O和Provider内存。100k自动阻断P95不足5倍的结果；query physical read为零时只能解释为warm resident CPU路径。当前报告及不利原型见[验证记录](MEMORY_RETRIEVAL_VERIFICATION.md)。

Memory巩固完整耐久门禁需设置非tmpfs的`COGNIVIUM_MEMORY_CONSOLIDATION_PIPELINE_ROOT`和尚不存在的
`COGNIVIUM_MEMORY_CONSOLIDATION_PIPELINE_REPORT`，执行`cargo test --locked --offline --profile production --lib engine::memory_consolidation_pipeline_bench::persistent_maximum_cardinality_consolidation_pipeline -- --ignored --exact --nocapture`。测试必须以正式API耐久建立64个source、每source 256条Feedback及每条32个Evidence引用；夹具时间单列，随后至少30次唯一完整提交和30次完整重开，逐次保存wall、线程CPU、进程physical I/O、WAL/Storage增量、device governor及父子内存，并核对proof、derivation、幂等和head。默认commit/reopen P95硬门禁为1秒/5秒。共享宿主不执行drop-caches，physical read为零的重开只能称warm/mixed Virtual Disk证据，详见[ADR-0334](adr/0334-memory-consolidation-durable-pipeline-gate.md)。

Memory TTL reaper的功能门禁覆盖目录/current双向等价、分页、续期/显式删除、同key并发、请求漂移、零候选typed replay、批内后项损坏、WAL不确定性、checkpoint/backup/restart、pre-body `memory.manage`和production进程E2E。当前事务合同要求一个tenant批次只产生一个WAL commit，所有候选共享commit seq并在WAL前完整验证；错误不得暴露部分批。算法A/B设置非tmpfs的`COGNIVIUM_MEMORY_TTL_ROOT`与尚不存在的`COGNIVIUM_MEMORY_TTL_REPORT`，执行`cargo test --release -p cogniviumdb engine::memory_ttl_bench::persistent_memory_ttl_directory_scan_ab -- --ignored --nocapture`；默认100k、30对、batch 1/16/128/1000，结果逐次对拍全HashMap扫描。Linux线程CPU使用共通严格`schedstat`工具；不同arm用明确报告的计时批量后归一到ns/op。该门禁只认证resident候选选择，物理HDD上的原子批完整sync、cold/warm与前台干扰须独立执行。详见[原子批验证记录](MEMORY_TTL_ATOMIC_BATCH_VERIFICATION.md)；旧选择算法证据保留在[历史验证记录](MEMORY_TTL_REAPER_VERIFICATION.md)。

Production Complete索引生命周期前七槽门禁执行`cargo test --locked --offline --bin cognivium-soak --all-features 'workload::' -- --nocapture`以及主库`engine::index_idempotency_tests`和`api::tests::index_idempotency_tests`。八槽选择稳定，尚无typed oracle的learned-sparse槽在写入前失败关闭；build/activate/reclaim连续、同key请求漂移Conflict且head不变。前六槽软件基线已通过完整workspace和660场既有Core故障矩阵，详情见[第六槽验证](SOAK_PRODUCTION_MEMORY_FULLTEXT_INDEX_LIFECYCLE_VERIFICATION.md)。第七槽Memory temporal新增29窗口head 637/657、base 634、无artifact Structural scrub、七槽21个已提交前缀与重开/backup/restore；七类公开typed时间查询要求无全文候选及分页I/O增量，完整权威对象、范围边界、租户隔离、generation/watermark和历史路径逐一核对。旧Memory全文基座另要求真实分页读取。当前soak 35项通过/1项显式忽略，strict Clippy及引擎图分析/Memory/verify回归通过，固定GCC ARM64交叉检查和五语言SDK合同/打包检查通过；production全目标/全特性构建和SDK/MCP/daemon三组E2E通过；首次完整合并workspace退出101（deadline测试前提）；随后ADR-0361补充管道有界工作修复，`c35f7e9d`基线的构建、SDK/E2E与完整workspace（含660场Core故障矩阵）均重新通过；当前身份组合实现按独立记录重检，不能沿用合并前通过状态。详见[第七槽验证](SOAK_PRODUCTION_MEMORY_TEMPORAL_INDEX_LIFECYCLE_VERIFICATION.md)。learned-sparse槽、图分析周期重建、完整supervisor、专属故障/性能和物理/双原生/长稳仍开放。

分页全文1m规模门禁需设置非tmpfs的`COGNIVIUM_PAGED_FULLTEXT_SCALE_ROOT`、尚不存在的`COGNIVIUM_PAGED_FULLTEXT_SCALE_REPORT`，可选`COGNIVIUM_PAGED_FULLTEXT_SCALE_DOCUMENTS`（默认1,000,000），执行`cargo test --locked --offline --profile production -p cognivium-index-bm25-paged --test external_build_performance persistent_million_document_external_build -- --ignored --exact --nocapture`。它不预存输入，计时范围包括Runtime准入、spill/merge/final和Store耐久发布，另测open与Any/All/Phrase/missing；低于1m只标记smoke，单样本1m只关闭容量/资源合同，不作为延迟分布或物理HDD认证。

分页全文Projection偏斜/并发门禁需设置非tmpfs的`COGNIVIUM_PAGED_FULLTEXT_PROJECTION_ROOT`、尚不存在的`COGNIVIUM_PAGED_FULLTEXT_PROJECTION_REPORT`，可选每类文档数`COGNIVIUM_PAGED_FULLTEXT_PROJECTION_DOCUMENTS`（默认20,000）和每个并发侧文档数`COGNIVIUM_PAGED_FULLTEXT_PROJECTION_CONCURRENT_DOCUMENTS`（默认10,000），执行`cargo test --locked --offline --profile production -p cognivium-index-bm25-paged --test external_projection_adversarial persistent_projection_adversarial_and_concurrent_capacity_gate -- --ignored --exact --nocapture`。低于默认规模只标记smoke；正式门禁要求四类计划覆盖实际workspace、查询和CRC通过、所有资源归零，并在两个source首次读取前证明同设备容量permit同时持有。

分页全文External真实故障矩阵执行`cargo test --locked --offline -p cognivium-index-bm25-paged --test external_failure_matrix`。它在当前工作目录的持久`/dev-data`路径创建真实Store，先发布多run健康generation，再覆盖source、scratch写/短写/短读/损坏/reopen/retire、三个final及unwind；每次复核旧generation查询、新generation不可见、无staging残留与资源归零，最后执行健康重建。该测试不注入生产failpoint，也不替代真实断电测试。

同一分页全文故障矩阵也是ADR-0100构建阶段指标的功能门禁：健康构建要求Provider总账本及plan复核、source spill、source merge、目录布局、目录merge、final发射/复核/回收六阶段全部完成；每个普通错误必须增加总失败且至少归入一个实际阶段；unwind只增加attempt，不伪造completion/failure。Engine内分页全文E2E另断言`paged_fulltext_io.external_build`透传及重启后新进程计数归零。30对开关消融是独立性能门禁，不能用该功能矩阵替代。

ADR-0100/0101/0102阶段指标开销、耐久I/O归因与CPU纳秒消融需设置非tmpfs的`COGNIVIUM_PAGED_FULLTEXT_METRICS_ROOT`和尚不存在的`COGNIVIUM_PAGED_FULLTEXT_METRICS_REPORT`，可选`COGNIVIUM_PAGED_FULLTEXT_METRICS_DOCUMENTS`（默认1,000）与`COGNIVIUM_PAGED_FULLTEXT_METRICS_SAMPLES`（默认30），执行`cargo test --locked --offline --profile production -p cognivium-index-bm25-paged --features benchmark-internals --test external_metrics_performance persistent_external_build_metrics_overhead_ablation -- --ignored --exact --nocapture`。测试专用feature只把计量器替换为no-op，不删除任何构建工作；每对交替顺序并逐次核对制品、receipt、workspace及governor data/metadata调用/字节账本，同时保存每个enabled样本的总计时、六阶段微秒与governor service/wait并按ordinal关联。Linux CPU门禁使用当前测试线程`schedstat` execution纳秒，100 Hz进程ticks只作粗粒度诊断；非忽略的严格解析/单调测试随all-features执行。正式门禁要求wall/CPU相对回归95%区间上界及经验P95均不超过1%；即使失败也先同步报告再触发断言。

分页全文`FullArtifact`门禁见[验证记录](PAGED_FULLTEXT_SCRUB_VERIFICATION.md)。组件测试必须覆盖空制品、三种codec、重签名损坏页、预算失败释放、posting/document关系和多branch目录物理覆盖；Engine必须覆盖build→activate→verify→restart→backup/restore。上面的持久codec入口schema v2还分别记录scrub P50/P95/P99、source calls/bytes和process physical reads；正式运行至少100,000文档×30样本。报告根与输出父目录必须在非tmpfs持久文件系统，物理读为零时只可作为warm逻辑路径证据，不能关闭真实HDD cold-cache门禁。

## Manifest-bound 延迟打开与完整 scrub（ADR-0076）

Columnar 测试以可变 counting source 对拍 full/deferred 的 Raw/adaptive、多 group point/batch 与 `verify()`，并核对 metadata open 未读取 payload body、每组物理 offset 非递减。header/footer/directory/authority/page-directory/filter 损坏须在 open 阶段拒绝；未命中 payload body 损坏允许 deferred open，但命中页和 full verify 必须失败。LocalStorage 测试覆盖 Base+Run checkpoint/flush/reopen、integrity/bytes/pages metrics、正常点查、损坏页延迟发现和活动视图 scrub；Engine 集成测试在已打开数据库的 Base payload 上制造损坏，管理 `verify` 必须拒绝。

持久 A/B 设置非 tmpfs 的 `COGNIVIUM_DEFERRED_OPEN_ROOT` 和尚不存在的 `COGNIVIUM_DEFERRED_OPEN_REPORT`，运行 `cargo test --locked --offline --profile production -p cognivium-storage-local deferred_open_bench::persistent_manifest_bound_open_ab -- --ignored --exact --nocapture`。用例执行 Raw/adaptive × 1/16/128 groups × 30 对交替样本，保留完整 P50/P95/P99、配对区间、source/process I/O、跳过的页/bytes 与环境；physical read 为零时不得解释为 HDD cold-start。详见 [STORAGE_DEFERRED_OPEN_VERIFICATION.md](STORAGE_DEFERRED_OPEN_VERIFICATION.md)。

v3 minor-0/minor-1 metadata读取A/B设置持久的`COGNIVIUM_METADATA_PREFIX_ROOT`和不存在的`COGNIVIUM_METADATA_PREFIX_REPORT`，运行`cargo test --locked --offline --profile production -p cognivium-storage-columnar format_v3::metadata_bench::persistent_minor0_minor1_metadata_open_ab -- --ignored --exact --nocapture`。用例执行Raw/LZ4/Zstandard × 1/16/128 groups × 30对，锁定旧/新格式相同行语义、相同文件长度、跳过payload一致、每group调用6→3及重复32-byte page header消除，并覆盖声明长度/CRC/shape、父内存准入、短读重试、释放、跨CRC kernel和Engine restart指标。[持久组件A/B](STORAGE_METADATA_PREFIX_VERIFICATION.md)只记录非tmpfs的warm虚拟ext4结果，不替代物理HDD cold-cache或原生ARM64门禁。

## WAL v2 与旧格式切换（ADR-0055）

新增独立逐 bit IEEE/固定 v2 头 oracle，256 个 header 位翻转及每字节合法尾部、64 MiB 上限、错序/重复/错段、26 种 Manifest 损坏、旧尾部歧义保留。13 个升级边界 × Error/unwind × 三种空/非空布局，逐分支验证旧文件不变及孤儿跳号；首次 v2 业务帧另覆盖 10 点 × 两类故障 × 空/非空旧 current。进程门禁另增空/非空升级的 26 个 exit 点、26 个模拟旧 Manifest 分支和首次 v2 追加的 20 个 exit 点。旧 JSON payload 固定在 `tests/fixtures/wal-v1-resource.json`，v1 envelope/Manifest 由独立 testkit oracle 构造，Engine 验证历史、幂等、备份、两种 CRC 策略及 Raw/adaptive × Off/On。旧 368 项默认门禁不移除。

`scripts/verify.sh` 另要求干净的固定旧源码：在仓库运行 `git worktree add --detach .legacy-writer 3bc7c7e4275966c463da8f0452c25e3284d5ea40`，或设置 `COGNIVIUM_LEGACY_SOURCE` 指向该提交的干净独立目录。不要在此目录开发；门禁拒绝脏源码或错误 SHA。`bash scripts/test-wal-legacy-writer.sh .legacy-writer` 构建真实旧默认 writer，先证明可读旧夹具，再断言 v2 空/部分/完整 current 均被未知 Manifest 拒绝，WAL 文件逐字节不变。两个原生 CI quality job 自动提供该源码并强制执行；此测试的普通 ignored 状态不算通过。

当前磁盘基准 `wal_durable_io_cost` 输出 schema v2，比较同 v2 字节的三写/实际 vectored strict 路径，并区分 v2 轮转与旧格式切换。另在新 `COGNIVIUM_WAL_HEADER_REPORT` 路径运行 `cargo test --locked --offline --profile production -p cognivium-wal wal_header_cpu_cost -- --ignored --nocapture`，以同 CRC 策略测 v1/v2 header 的 CPU 安全成本；它不是相同格式或磁盘提速对照。历史 v1 报告保留原 SHA，不用新代码重解释旧样本。

## WAL 原子性与初始化（ADR-0054 历史基线）

WAL 单元矩阵覆盖 10 个追加、13 个轮转、9 个初始化、7 个恢复位置，每处 Error/unwind；另有 sync 隔离、18 种非法 Manifest、缺失文件、只读字节不变、counter/容量、帧序号与逐字节兼容、短 I/O oracle。Engine 对六类提交 × 四个追加位置验证旧业务视图、WAL/维护准入、ready 与原键重开语义。默认库使用 vectored encoder，注入库用可中断分片 encoder；二者必须字节一致。

`test-publication-faults.sh` 还运行 39 个独立进程 exit 点、13 个模拟旧 Manifest 分支、12 组 Raw/adaptive × Off/On × 部分/完整帧真实 HTTP，以及 32 线程竞争和进程强杀后的内核锁重开。它们不是断电、真实 ENOSPC 或设备写回错误认证。两个原生 quality job 都运行这些门禁；过滤 E2E 将 WAL 段目标设为 4096，并把多段 WAL/v5 Base 备份交给对端原生架构读取。

默认 feature 的真实库性能入口：在持久介质设置新 `COGNIVIUM_WAL_BENCH_REPORT`，运行 `cargo test --locked --offline --profile production -p cognivium-wal --test performance wal_durable_io_cost -- --ignored --nocapture`。每组 30 样本，比较同 CRC/字节/strict sync 的三次写基线与新追加，另测轮转+新帧、open 与只读 verify；报告保存原始样本、配对区间、`/proc/self/io` 和缓存/虚拟介质边界。该测试仅 opt-in，普通门禁跳过不等于性能通过。细节见[WAL 验证记录](WAL_RECOVERY_VERIFICATION.md)。

## WAL/Outbox共享设备容量（ADR-0104）

WAL单元测试覆盖normal/rotation计划、Manifest与64 KiB元数据envelope、紧急余量配置、共享owner竞争、拒绝零字节变化、healthy retry以及全部append/rotation Error/unwind后permit归零。Engine故障feature再对六类提交入口验证WAL/Storage/业务head、幂等、audit、Outbox和索引水位不变；释放owner后原key只提交一次。分页向量External测试断言WAL与External admissions汇入同一capacity snapshot。

性能入口设置持久的`COGNIVIUM_WAL_CAPACITY_ROOT`和不存在的`COGNIVIUM_WAL_CAPACITY_REPORT`，执行`cargo test --locked --offline --profile production -p cognivium-wal --test performance wal_capacity_admission_cost -- --ignored --nocapture`。默认30对×每臂2,048次，raw arm测共通`statvfs`，governed arm增加device metadata admission、4 KiB共享预留与RAII释放；分别保存wall、当前线程schedstat、配对区间、process I/O和capacity守恒。两个路径拒绝tmpfs；该warm元数据消融不替代WAL fsync、接近满盘、物理HDD或native ARM64。当前证据见[WAL设备容量验证](WAL_DEVICE_CAPACITY_VERIFICATION.md)。

## 备份目标共享设备容量（ADR-0105）

`backup-local`单元测试覆盖allocation unit 1/4,096/65,536、零字节、多小文件、嵌套目录、精确Manifest和溢出；确定性共享owner证明容量拒绝先于目标目录创建和source消费，释放后重试成功。fault-injection逐错误/unwind断言permit归零。Engine测试覆盖同设备拒绝的commit/Storage/WAL/index/ready零副作用、跨设备只计目标域、retryable错误映射，以及0值配置在数据根创建前失败。`scripts/test-publication-faults.sh`与`scripts/test-e2e.sh`必须继续通过。

性能入口在持久介质设置不存在的`COGNIVIUM_BACKUP_CAPACITY_REPORT`及`COGNIVIUM_BACKUP_CAPACITY_ROOT`，执行`cargo test --locked --offline --profile production -p cognivium-backup-local --test performance backup_capacity_admission_cost -- --ignored --nocapture`。默认覆盖1×1 MiB、16×4 KiB、1,024×256 B，每个shape 30对、每臂每样本256次；raw arm测同shape计划和文件系统观测，governed arm再增加Bulk metadata admission、共享capacity permit和RAII释放。harness拒绝`/tmp`、`/dev/shm`、tmpfs、脏实现源码与已存在报告。该warm准入消融不替代完整copy/sync/readback、near-full、物理HDD或原生ARM64；当前证据见[备份目标容量验证](BACKUP_DEVICE_CAPACITY_VERIFICATION.md)。

## Storage输出共享设备容量（ADR-0106）

单元与Engine集成矩阵覆盖allocation-unit rounding、Manifest/file namespace计划、overflow、共享owner拒绝、释放后重试、多Base逐文件准入、单permit不可重复记账、自动freeze提交语义、错误/unwind归零、0值配置和retryable错误映射。`scripts/test-publication-faults.sh`继续覆盖所有Storage发布错误/进程退出，`scripts/test-e2e.sh`验证完整服务链路。

性能入口设置持久的`COGNIVIUM_STORAGE_OUTPUT_CAPACITY_ROOT`和不存在的`COGNIVIUM_STORAGE_OUTPUT_CAPACITY_REPORT`，执行`cargo test --locked --offline --profile production -p cognivium-storage-local persistent_storage_output_capacity_admission_ab -- --ignored --nocapture`。默认1/16/128顺序输出、每case 30对、每臂每样本128次；raw arm测相同plan和逐文件系统观测，governed arm另增加Maintenance metadata admission、操作期Manifest guard、逐文件共享permit和RAII释放。harness拒绝`/tmp`、`/dev/shm`、tmpfs、脏实现源码与已存在报告。该warm准入消融不替代真实Base/Run编码、sync/reopen、near-full、物理HDD或原生ARM64；当前证据见[Storage输出设备容量验证](STORAGE_OUTPUT_DEVICE_CAPACITY_VERIFICATION.md)。

## 发布不确定性与恢复屏障（ADR-0053）

默认 workspace 测试覆盖共通 sticky fence、五种维护 × 九个注入点 × Raw/adaptive × 过滤 Off/On 共 180 个错误组合、20 个 unwind 组合、恢复屏障阻止孤儿回收，以及计数溢出在活动指针替换前拒绝。独立 `scripts/test-publication-faults.sh` 验证默认 feature 图没有故障能力，并在 `target/fault-injection` 隔离构建中运行 Engine WAL 前准入/提交后维护、HTTP 503/readiness、100 个进程 exit 组合的当前/模拟旧 namespace 恢复，以及四组真实 HTTP 进程与重开幂等测试。CI 的原生 x86-64、ARM64 均须通过；双向 v5 backup 门禁保留。

`cognivium-publication-probe` 只在显式 `fault-injection` feature 构建，不属于默认生产二进制。exit(86) 不运行 Rust Drop；手工构造旧 Manifest 分支是目录项回滚模型，均不是电源切断、介质写回错误或 ENOSPC 的替代认证。测试目录由持久盘上的 `TMPDIR` 决定。同一测试进程内，任何会派生外部探针的用例必须与持有数据库内核锁的同组用例串行：Unix 子进程在 `exec` 应用 `CLOEXEC` 前可能短暂继承另一测试线程打开的锁描述符，不能把测试 harness 的派生窗口误报成产品锁泄漏，也不能为消除该误报而放宽生产锁的排他语义。

性能测量使用未存在的 `COGNIVIUM_RECOVERY_BENCH_REPORT`，执行 `cargo test --locked --offline --profile production --lib publication_recovery_cost -- --ignored`，不启用故障 feature。30 对样本比较实际 Engine 健康 commit gate 与旧 mutex-only 组件；空库和 1024 × 4 KiB Base 各 30 样本记录完整校验重开及独立同步成本。测试 harness 的 unwind 与部署 abort 配置差异明确保留；不把同步分项直接相减冒充完整性能回归，也不当作 HDD 冷读认证。

## 经验证时序点查（ADR-0049）

本地最终实现 `163671a` 已通过完整 `scripts/verify.sh`：285 个工作区测试、fmt/clippy、production build、依赖方向/safe/3000 行、正式文档门禁及四组合真实 HTTP E2E；7 个 opt-in 基准默认 ignored，不计为性能通过。路由基准另外显式执行三配置共 54 个 30 样本 case，原始与不利结果见 PERFORMANCE。双原生架构和双向备份仍必须在最终提交的 CI 中通过，不能由本地 x86 结果替代。

新增独立全历史 oracle、Raw/adaptive、删除/重建与 type/schema 变化、未来/键范围剪枝、空库/空提交及 u64 最大 coverage；覆盖 freeze/compaction/任意 target checkpoint/history migration、旧文件 lease 与并发快照不混代。构造器拒绝实际文件身份、版本范围、Base 范围及 run 顺序错误。Segment 的 v2/v3、可缓存/零驻留、同 ID 多组及低版本邻居边界对拍完整行 oracle；通用归并器仍拒绝被新版本覆盖的重复 MVCC key。

损坏测试截断已打开的旧 Base：新 Run 命中成功，但历史点查、备份和重开拒绝损坏；截断胜出 Run 后点查也拒绝。HTTP E2E 在两个新版本及 closure 尚在 memtable 时，分别检查当前/历史内容、关闭区间和至少三次 delta 命中，同时 source calls/bytes、metadata calls、payload bytes 必须保持不变；四个 kernel/压缩组合均执行。

持久文件 A/B：设置 `COGNIVIUM_ROUTING_BENCH_ROOT` 和未存在的 `COGNIVIUM_ROUTING_BENCH_REPORT`，执行 `cargo test --locked --offline --profile production -p cognivium-storage-local read_view::bench::persistent_temporal_routing_ab -- --ignored --nocapture`。可选 `COGNIVIUM_ROUTING_BENCH_COMPRESSION=raw|adaptive`、`COGNIVIUM_ROUTING_BENCH_CACHE=1|67108864`；group 硬预算为 256，确保 64 MiB 组容纳性真实成立。1/4/16 Run + 单 Base，latest/old/Base/组内 missing/delta/Delete 六类，每类 30 个交替批次 × 128 点查。基线保留改造前 LocalSnapshot 的 Base 路由、run Vec 与通用合并，独立 reader/cache，逐结果对拍；两侧共用当前 SegmentReader，本基准仅隔离跨来源优化。保存原始批次、P50/P95/P99、配对区间、source/page/extent/物化及实际块读取。拒绝 tmpfs 路径；OS cache 预热，不能计作真实 HDD 冷读、完整 HTTP、独占双架构性能认证。计数以查询返回为界合并，文件读取返回错误也必须计入实际 reader 触碰。

## Repair语义零写认证

`COGNIVIUM_EXPECTED_NATIVE_ARCH=x86-64|arm64 ./scripts/test-repair-semantic-zero-write.sh`在仓库`target-test-data`持久路径用production profile构建，并以全线程`strace`运行正式admin入口。测试覆盖普通副本verify、真实repair semantic认证、候选内容损坏、缺失root lock和符号链接root lock；每项同时要求系统调用分类零写与调用前后完整目录树类型/mode/长度/摘要一致。共通解析器限制目录项、trace文件数、单文件/单行字节及总行数，并拒绝非规范thread trace、符号链接、截断、无open和异步I/O。缺少`strace`、ptrace权限、原生架构自证或持久非tmpfs路径时必须失败，不能把ignored状态记为通过。2026-09-23远端原生x86-64 ext4、Rust 1.98.1结果通过；当前提交ARM64 native CI结果仍待取得。

## 自动化层级

- 单元：模型校验、Analyzer 中文 unigram/bigram 与 Latin/offset/限额、BM25 公式和精确扫描对拍、Cosine/L2/L2-square/Inner Product/双曲距离数值边界、四种角色化归一化、确定性分层向量图 v1/v2/v3、ANN exact rerank/Recall gate/delta exact/图与向量表交叉证明、分页 scalar/页字节逐 bit 对拍、内存 exact posting 覆盖写/Delete/tenant/非单调 batch、精确十进制 `OrderedNumber` 的负数/小数/指数/大整数/传递性、Unicode lexical prefix 上界 oracle、标量 string/number posting 类型隔离和 batch 原子性、prefix seek 的租户/字段/类型隔离/更新删除/稳定 limit、共享候选收集器的去重/budget/deadline/单次扣减、带权有序树的 BTree oracle/排列/旋转/序列化/完整 u64 weight/溢出/失败不变、增广区间 AVL 的旋转/替换/删除/极值/无限 end/visitor 中止/结构校验和随机 brute-force oracle、temporal posting 的 tenant/稳定 limit/budget/deadline/整批失败不变、统计 delta overflow/underflow 原子性、typed string/number range/prefix 的 Unicode 边界/规范化别名/旧状态回退/字段级惰性补建、typed valid-time 半开边界/极值/替换删除/兼容回退；CSR/CSC foundation 覆盖 source-only/self-loop/多重边/损坏 parts/随机有序 oracle，graph provider 覆盖双向 base+delta、tenant/type/半开有效时间、稳定多跳、candidate/I/O/deadline、原子 admission 和 overlay limit；WAL codec/CRC。
- 状态机：幂等、提交序列、review/reject/verified、资源版本/tombstone、Memory TTL、CDC cursor、Ontology/ProjectionSet generation 与 CAS、索引 retired/reclaimed 终态、租户隔离。
- 恢复：正常重放、尾部半帧、CRC损坏、重启后索引一致性；共通页 codec 覆盖稳定版本身份、保留/扩展 ID 隔离、重复/缺失注册、边界检查先于 session 创建、session 复用与动态分派；Columnar v3覆盖v2 fixture只读、稳定descriptor、codec registry重复/能力拒绝、unknown optional跳过与required拒绝、扩展页 codec 写入后 eager/lazy 重开及缺失注入拒绝、dictionary/ordinal、delta-varint、RLE、bitmap、offset、header/block/footer/page-directory CRC和强摘要、encoded/decoded page双CRC、adaptive压缩确定性摘要、不可压缩raw回退、解压膨胀上限、页篡改延迟检测、codec/CRC 工作量不变量、metadata单extent、payload多页单extent与extent复用、MVCC lazy/full差分、安全full-decode快路、选择性point、有序目录seek、数据库级cache、并发duplicate decode、双维度hard budget、父预算 resident/transient/filter 竞争、source read 前拒绝、loader error/unwind、segment unregister 与外部 pin 最后 owner 释放、incremental encoder identity、非零sink region、memory/file sink逐字节恒等、`ByteSource` EOF/overflow/短读、超大group预分配拒绝、并发positioned read、同句柄完整性、path replacement pin/truncate、staged abandon/race清理、hard-link瞬时admission和随机MVCC oracle；Recovery pack 覆盖相同 session、Raw 单 CRC 与压缩双 CRC、record CRC 和工作量逐页对拍；Delta Run/Manifest v4覆盖独立envelope、outer/inner共享source、连续coverage、有序互斥Base range、跨source重复key、freeze/多层compaction/multi-Base checkpoint、early-stop、backpressure、snapshot/backup lease、orphan、bounded quarantine/purge、symlink/非UTF-8/总entry fail-closed、空间反压、residual、损坏及v1 JSON/扁平v2/v3→v4迁移；索引artifact与BM25/ANN/Claim图继续覆盖不可变发布、校验、lease、隔离、恢复和查询等价。
- 集成：真实临时目录中的 ingest、查询、verify、backup/restore。
- learned-sparse External：`cargo test --locked --offline -p cognivium-index-sparse-paged --all-targets --all-features`覆盖空输入、multi-run/multi-pass、与buffered四文件逐字节对拍、range-open/query、`FullArtifact` scrub、容量计划在source消费前拒绝，以及run header/footer/record损坏。`external_failure_matrix`再以真实Provider/Store覆盖20个Error、8个panic、16个独立进程退出case；source、scratch write/read/open/remove、四个final write/open/read的失败后均复核旧代摘要、失败代不可见、staging协调、容量归零和健康重试。`cargo test --locked --offline -p cognivium-index-artifact-local --all-targets`另覆盖发布的8个耐久阶段和严格启动inventory。测试目录用当前仓库所在的持久文件系统创建，不使用`/tmp`作为该证据。
- learned-sparse并发推理：`cargo test --locked --offline -p cognivium-index-api -p cognivium-learned-sparse-fastembed --all-targets`覆盖对象安全batch默认实现、空批/超限、部分失败不返回部分结果、FIFO不可越过、pool并发峰值、queue hard cap、共享deadline撤销和panic归还；Engine library的`sparse_generation`测试覆盖连续upsert切批、Delete屏障、结果顺序及一字节不足零推理，`learned_sparse`与HTTP metrics测试覆盖快照字段完整性、敏感信息边界和禁用态`null`。组件并发测试不使用真实模型，不能代替native allocation/RSS、吞吐、尾延迟和双原生长稳门禁。
- learned-sparse External性能：设置持久非tmpfs的`COGNIVIUM_SPARSE_EXTERNAL_ROOT`和不存在的`COGNIVIUM_SPARSE_EXTERNAL_REPORT`，执行`cargo test --locked --offline --profile production -p cognivium-index-sparse-paged --test external_sparse_performance persistent_sparse_external_build_open_query_scrub_profile -- --ignored --exact --nocapture`。默认10k documents × 16 nnz × 30样本，分别报告build+durable publish、verified open、typed query、FullArtifact scrub、scratch/final收据、process I/O和HWM RSS；真实模型推理不在该组件计时中。路径必须拒绝`/tmp`、`/dev/shm`、tmpfs和ramfs；Virtual Disk或physical read为0的结果不得关闭物理HDD门禁。
- E2E：启动服务进程，用 HTTP 完成鉴权、Context 证明、canonical semantic transaction、ShapeSet 写门禁、Ontology inference、Projection shadow build/activate/materialization、参数化双时态查询/Explain、provider-neutral exact/单侧与 bounded string/numeric range/prefix/temporal index access、多谓词 candidate intersection、双向关系端点 seek 与 restart 等价性、知识、Resource/Artifact/Chunk、Memory、Provenance、ExecutionReceipt、CDC cursor、BM25/ANN/Claim 图 shadow build/activate、Claim 图 delta、GraphRAG CSR/CSC trace 与重启等价、delta 超限精确降级与 maintenance 自愈、retired generation reclaim、checkpoint、artifact-aware backup 和重启恢复。分页向量 generation 在 build 前保留一条当前 base vector，build 后另写 overlay vector，并硬断言 directory/data/page I/O 非零；分页全文的Engine内E2E分别验证Claim/Memory base与overlay、External receipt、目录/data reads、restart及Claim backup/restore，真实HTTP进程另验证分页generation的管理API构建/激活、检索trace、清单和metrics，禁止空制品加纯overlay冒充持久分页路径通过。
- 跨架构：每个native x86-64/ARM64 quality job先以kernel machine与Rust host双证据证明当前原生架构，再分别以默认raw和adaptive Zstandard执行完整HTTP E2E，并从raw E2E导出已校验backup；下游consumer也先自证目标原生架构，`test-portable-backup.sh`只用对端架构本机production binary执行离线verify、只读HTTP authority/semantic/index查询及退出后二次verify。固定raw与压缩字节摘要、两种本地E2E和两个backup方向都是push/PR阻断门禁。
- 非功能：固定数据集的写入和查询吞吐、P50/P95/P99、恢复时间与数据库尺寸；`cognivium-query-access-bench`、关系/时态/图基准分别对拍authority oracle；`cognivium-columnar-storage-bench`在生产数据所在持久介质路径以100k/1m MVCC行验证publish/freeze/多层compaction/run reopen/point/k-way scan/checkpoint/pinned lease/reclaim/Base reopen/base+delta、v3 source/lazy I/O指标、物理放大和digest oracle，并可显式扫描row-group、16/32/64 KiB page、extent、raw/adaptive压缩、可压缩/确定性随机payload与1%/100%选择率。`/tmp`/tmpfs结果只能作算法对照，不能替代HDD/NVMe认证。所有基准逐轮校验结果、实际算子、候选或结构访问量，而不只计时。

## 合并门禁

本节的完整覆盖在策略规定的集成/发布节点执行；局部修改先做影响分析和相关
反例/模块验证。轻量检查不代表完整合并验收，不把旧通过移记给新源码。

ADR-0048 的 CRC 测试用独立逐 bit IEEE oracle 对拍 auto/portable/可用 hardware，覆盖标准向量、翻转、0～32 字节偏移、短 tail、16/32/64 KiB 与 1 MiB 边界、流式分段/clone/线程传递、不可变配置和缺失 capability。页测试分别破坏 encoded/decoded CRC、Raw 长度、版本、未知 codec、压缩流与膨胀上限；eager/lazy 共享 decoder，已有 fixed digest、损坏文件/延迟页检测继续阻断。CLI 拒绝未知 kernel；两个原生 quality job 均运行 auto/portable × Raw/adaptive 四次完整 E2E，portable 服务必须报告该 backend，跨架构备份消费者强制 portable 读取 auto 生产的制品。架构脚本禁止存储绕过 common 直接依赖 CRC 实现。

手动外排序 HDD codec 对照：设置持久非 tmpfs 的 `COGNIVIUM_EXTERNAL_SORT_BENCH_ROOT` 和尚不存在的 `COGNIVIUM_EXTERNAL_SORT_BENCH_REPORT`，执行 `cargo test --locked --offline --profile production -p cognivium-external-sort --test hdd_codec_performance persistent_raw_lz4_zstd_external_sort_ab -- --ignored --exact --nocapture`。工具对 repeated/correlated/high-entropy/knowledge-like 执行 Raw/LZ4/Zstandard 各 30 个轮换样本，计时覆盖生产 sorter/session、spill/multi-pass merge、全 run 重验、fsync、最终消费与 workspace 清理，并分层保存 logical receipt、schedstat、process I/O、governor 及可选 leaf block stat。普通运行只形成持久盘 regression；物理认证还须显式声明 sysfs 拓扑完全匹配的 `COGNIVIUM_EXTERNAL_SORT_BLOCK_DEVICES`、独占宿主、cache 协议及单个候选，并保持相关实现树干净。组件通过仍不等于完整 Engine cold/warm、混合干扰和双原生认证，精确合同见 [ADR-0122](adr/0122-external-sort-hdd-codec-certification-harness.md)。

手动 CPU 对照：设置 `COGNIVIUM_CRC_BENCH_REPORT`，执行 `cargo test --locked --offline --profile production -p cognivium-common checksum::bench::crc_kernel_ab -- --ignored --nocapture`；设置 `COGNIVIUM_CODEC_BENCH_REPORT`，执行 `cargo test --locked --offline --profile production -p cognivium-storage-columnar payload_codec::bench::checked_page_ab -- --ignored --nocapture`。报告路径与 `TMPDIR` 必须位于持久目录且报告不得已存在。前者比较旧直接依赖/共通 auto/portable；后者以旧直接 codec 分派为基线，对比版本注册表、复用 session、共享内存 reservation 与精确工作量账本，并分列 Raw 相同字节双 hash→单 CRC和成功压缩页仍保留双 CRC 的结果，以及实际 adaptive 页编码成本。30 个交替样本、批量摊薄时钟、完整输出 oracle、原始分位数和配对 bootstrap 由 `testkit::benchmark` 共用。纳秒值是每批合计，须除以报告的 iterations；这些是热内存 CPU 数据，不是 HDD 或独立主机认证。页 codec 单元门禁另覆盖多 pool 并发满额度、增长差额、拒绝后重试、算法上界谎报与 panic/unwind；recovery-pack 和 Engine checkpoint/reopen 门禁证明持久变更前拒绝、静止 used 归零且子池 peak 不超过父级 peak。

`storage-columnar/tests/crc_interchange.rs` 用两个独立进程分别在首次使用前配置 auto/portable，生成包含跨页 payload 的 Raw/adaptive 文件，逐字节比较并以 portable 读取对端生成物，核对 eager/lazy 完整行。它避免以“同一全局 kernel 下两次调用”伪装成跨 kernel 测试；临时文件服从 `TMPDIR`。

ADR-0047 验证 owned permit 并发/归属/跨线程与 Drop、pending 视图不可见与全部维护入口 fail-fast、错误数据库/provider/receipt 拒绝、取消释放及 WAL 前 flush/retry。测试占满 prepare 后剩余额度，仍须无额外 retained 分配地发布同一候选。Engine 对 ingest、promotion、Claim transition、Resource、Context、Shape 六类入口逐一验证低预算拒绝后 WAL 文件逐字节不变、序号/对象/幂等不变与 ready 成功；另覆盖旧 reader 释放后同 key 重试及 WAL 锁异常自动取消。真实 HTTP E2E 在低预算库断言 503/稳定 code/retryable、零提交和正常 ready，再以合理额度重启原库，原 key 首次成功并可幂等重放。Raw/adaptive 和两个原生架构都执行。

手动预备/发布成本：设置 `COGNIVIUM_ADMISSION_BENCH_REPORT` 为持久目录内尚不存在的 JSON，运行 `cargo test --locked --offline --profile production -p cognivium-storage-local transaction::bench::prepared_publication_cost -- --ignored --nocapture`。固定旧 reader、1k/10k × 128 B/4 KiB、30 样本，逐次验证 head/完整行 oracle 与取消后额度归还。分项不含 WAL/fsync/自动 freeze，不能作为 HDD、HTTP 或全局内存门禁。

ADR-0046 增加共享预算并发/溢出/最后所有者释放、持久 AVL 随机 BTreeMap oracle/所有旋转/排序与逆序/替换删除/floor 边界/旧 root/非 Clone value/跨线程 cursor，以及插入、替换、删除预算失败原子性测试。Delta 验证所有版本的历史快照、共享 payload 地址、零 retained 增量快照、批次中途预算失败回滚、lazy locator 脱离 writer/cursor 后仍计费、并发读取与 early stop。真实文件测试覆盖同一 pool 在 freeze/checkpoint/历史迁移和旧 writer Drop 后的 pin、反压与释放恢复、任意 target checkpoint 和 reopen。HTTP E2E 在 checkpoint 重启后追加两个 Resource 版本，检查非空 memtable、retained 指标、当前值、历史值及关闭区间。

手动非空 memtable A/B：设置 `COGNIVIUM_MEMTABLE_BENCH_REPORT` 为持久目录内尚不存在的 JSON，运行 `cargo test --locked --offline --profile production -p cognivium-storage-delta memtable::bench::active_memtable_ab -- --ignored --nocapture`。1k/10k × 128 B/4 KiB，30 组交替顺序；分别测 snapshot、snapshot+point、首 16 行 cursor、固定旧 reader 下写入和 used/peak。对照是原 BTree 深拷贝；纯写入对照不含共同 admission 校验，作为容器成本基线单列。报告保留全部样本；这是 CPU/内存实验，不计 WAL、HDD 吞吐或进程 RSS。不能把普通 CI 跳过该 ignored 测试算作性能通过。

ADR-0044 增加跨 source/group deferred point、逐 snapshot 随机历史独立 oracle、被更新版本覆盖的重复 commit、tombstone/内存 winner 零文件 payload、metadata/胜出 payload CRC 与短读拒绝、v2/v3 一致性、缓存 pin 和真实文件 freeze/checkpoint/reopen 测试。ADR-0045 的新增门禁覆盖历史增补重复/冲突/乱序/中途失败/空间限制、原 Manifest 不变、多段输出、旧 reader pin、旧 record-only Base/Run/WAL tail 迁移和幂等 reopen、对象/closure/coverage 物理头部与身份错误、提交前 projection 限额、清空内存历史后的文件 API 读取及有界逻辑 ID 顺序。HTTP restart E2E 检查历史 Claim 关闭区间，并在 Resource GET 前后比较 storage point 增量；压缩配置以 `COGNIVIUM_ROW_GROUP_CACHE_BYTES=1` 验证零缓存驻留/插入、v3 reader 与实际 metadata 读取。其他查询仍依赖全量 Engine 状态，这不是超内存 HTTP 验收。

手动 Engine 文件权威诊断：设置 `COGNIVIUM_AUTHORITY_BENCH_ROOT` 为持久目录、`COGNIVIUM_AUTHORITY_BENCH_REPORT` 为该目录内尚不存在的 JSON，执行 `cargo test --locked --offline -p cogniviumdb --lib --profile production engine::authority::bench::persistent_engine_authority -- --ignored --nocapture`。Raw/adaptive × 1-byte/64-MiB cache，1000 Resource、每个两版本、4 KiB 属性，30 个同进程交替批次，每批 64 点；当前/历史结果逐对象与旧内存路径对拍，记录读取字节、物化、P50/P95/P99、批次原始数据、checkpoint/reopen 与 Base 大小。它是 Engine API 而非 HTTP 延迟，不把引入文件 I/O 相对全内存 oracle 的成本描述为加速。

手动 Engine typed 分页介质 A/B：将 `COGNIVIUM_AUTHORITY_BENCH_ROOT` 指向持久非 tmpfs 目录、
`COGNIVIUM_AUTHORITY_BENCH_REPORT` 指向同 mount 上尚不存在的 JSON，设置
`COGNIVIUM_AUTHORITY_RECORDS=4096`、`COGNIVIUM_AUTHORITY_TENANTS=8` 后执行
`./scripts/bench-engine-typed-hdd.sh`。三 codec、七 workload、每臂 30 个交替样本逐次对拍完整结果；
当前大租户必须形成多页，页链闭合、窗口不超过257，报告保存 continuation/cursor/memory 与四层 I/O
证据。普通持久虚拟盘运行只算 warm regression；物理认证还必须满足脚本的独占 leaf、介质、cache、
控制器和写缓存声明，并补齐原生 x86-64/ARM64 门禁。详见
[Engine Typed 分页验证](ENGINE_TYPED_PAGINATION_VERIFICATION.md)。
同一工具也是 ADR-0178 的 authority key-space 准入回归门禁：Resource v1 的 257-candidate 窗口必须
报告 33,145 B admitted、31,008 B retained；未知 schema/version 的单元测试必须在 source I/O 前
回退。与前一 clean report 删除 admitted 字段后的结果、页链和完整 typed trace 必须一致，精确证据见
[Authority Key-Space 准入验证](AUTHORITY_KEYSPACE_ADMISSION_VERIFICATION.md)。

ADR-0179 的 Engine 结果内存门禁覆盖 typed、authority fallback、index、普通/索引 relationship、
Evidence、`RELATED` path、COUNT 与 EXPLAIN。`engine::query::result_memory::tests` 必须验证先准入后投影、
exact/1-byte-short、嵌套 JSON、丢弃行零投影、Top-N 替换和所有失败路径释放；
`engine::query_tests::concurrent_query_responses_share_the_child_limit_and_retry_after_drop`
必须证明并发 response 共享 child limit 且最后 owner drop 后可重试。架构脚本禁止查询执行目录新增裸结果
`Vec` 旁路。持久性能必须使用非 tmpfs 路径并至少30对；普通测试和本机 x86-64 结果不能替代持久盘
报告或原生 ARM64 门禁。详见[Engine 查询结果内存验证](ENGINE_QUERY_RESULT_MEMORY_VERIFICATION.md)。

手动结果 collector 消融：先创建持久非 tmpfs 空目录，将 `COGNIVIUM_QUERY_RESULT_MEMORY_ROOT` 指向该
目录、`COGNIVIUM_QUERY_RESULT_MEMORY_REPORT` 指向目录内尚不存在的 JSON，然后执行
`cargo test --locked --offline --profile production -p cogniviumdb engine::query::result_memory::bench::persistent_query_result_memory_governance_ab -- --ignored --exact --nocapture`。
固定4,096个源行、`SKIP 128 LIMIT 256`，两臂交替各30样本；每轮核对完整结果digest，并保存wall、
当前线程schedstat、retained/child/process峰值及drop归零。这是CPU驻留collector消融；报告位于持久盘
不等于发生了物理HDD读取，也不包含HTTP编码、socket或查询中间集合。阻断阈值为 governed/oracle
P95不超过2倍且P95绝对增量不超过每源行250 ns，两项必须同时满足。

手动query wire消融：先创建持久非tmpfs空目录，将`COGNIVIUM_QUERY_WIRE_MEMORY_ROOT`指向该目录、
`COGNIVIUM_QUERY_WIRE_MEMORY_REPORT`指向目录内尚不存在的JSON，然后执行
`cargo test --locked --offline --profile production -p cogniviumdb engine::query_wire::bench::persistent_query_wire_memory_governance_ab -- --ignored --exact --nocapture`。
固定4,096行query-shaped响应、每行384 B payload，两臂交替各30样本；逐轮核对完整wire digest、
retained/child/process峰值和最后owner释放归零。阻断阈值为governed/direct P95不超过2.75倍且P95
绝对增量不超过每个encoded byte 10 ns，两项必须同时满足。数据驻留CPU，持久目录只保存证据报告，
因此该实验不得表述为HDD I/O或HTTP socket性能。

查询分页capability的自动化门禁位于`engine::query_page_tests`与`api::tests::query_page_*`：必须覆盖原子查询顺序oracle、显式排序、SKIP/LIMIT、同token顺序/并发重放、tenant fence、前驱回收、checkpoint及后续写入后的固定快照、绝对TTL、重启失效、session容量、精确Content-Length，以及wire拒绝时新会话/结果/wire内存全部回滚。Rust、Go、Java SDK门禁还必须验证`POST /v1/query/pages`为非幂等键、body-required endpoint。该切片不产生HDD性能结论；若后续实现按逻辑键流式访问，必须在非tmpfs持久介质上另做30对oracle和I/O证据，不能复用本功能测试。

手动文件点查 A/B：设置 `COGNIVIUM_POINT_BENCH_ROOT` 为持久盘目录、`COGNIVIUM_POINT_BENCH_REPORT` 为尚不存在的 JSON 路径，运行 `cargo test --locked --offline -p cognivium-storage-local --profile production point_bench::persistent_point_history_ab -- --ignored --nocapture`。使用生产 positioned source，20 个配置各含 30 组交替次序的 eager/planned 对照；每组 128 次 point，逐次与预先生成的完整行对拍。报告包括原始批次纳秒、P50/P95/P99、配对 bootstrap 区间、source/metadata/encoded/decoded bytes、结果及文件摘要和介质环境。每个 reader 集合使用独立 512 MiB 父预算；可缓存 case 报告 resident used/peak，1-byte cache case 在计时后执行完整 transient cursor probe，要求 1,024 行 oracle、peak 非零且 used 回到基线。ADR-0069 后报告还必须保存 source/lazy extent/lazy decode 三个域的 used/peak/limit/rejections，并在 workload 和 probe 返回后断言 used 为零。这个 ignored 测试必须显式执行，普通 CI 的测试总数不能充当其性能证据。

ADR-0069 的单元/集成门禁覆盖：文件 source 额度拒绝早于 `read_exact_at` 且释放竞争额度后可重试；内存 source 不产生重复 charge；v2/v3 open、verify、full-group、lazy metadata 和 payload extent 共用显式 read-memory context；metadata/extent/page scratch 任一拒绝都不安装半成品或污染文件；cache hit 不重复 reserve，extent 替换和最后 lazy owner drop 后归零；source/decoder error 与 unwind 不泄漏。Engine 启动负例要求在创建目录前拒绝不足以容纳一个最大 source block 的父预算。完整证据见 [SOURCE_LAZY_MEMORY_VERIFICATION.md](SOURCE_LAZY_MEMORY_VERIFICATION.md)。

ADR-0070 的门禁覆盖 reservation grow/shrink 父级回滚、writer buffered/scratch 竞争、decoded-byte 切组、单行/finish 拒绝、terminal/Drop/staging 清理、Base/Run/compaction/checkpoint/history/旧格式转换的共享 pool，以及 Engine 启动预检与 used/peak/rejections 指标。手动 writer 发射 A/B 设置 `COGNIVIUM_WRITER_BENCH_ROOT` 和尚不存在的 `COGNIVIUM_WRITER_BENCH_REPORT` 到持久卷，运行 `cargo test --locked --offline --profile production -p cognivium-storage-columnar format_v3::writer_bench::persistent_group_emission_ab -- --ignored --nocapture`。它对完整 block 与 128 KiB 有界混合策略执行四种 case × 30 对并校验相同摘要、写调用和 physical write bytes；详见 [WRITER_MEMORY_VERIFICATION.md](WRITER_MEMORY_VERIFICATION.md)。

ADR-0071 的门禁用 3-byte request cap 验证 Base/Run staging 与 Manifest 的内容分块、全部 publication metadata 计数、稳定错误、重试前 namespace 不变和静止零 in-flight；另验证恢复 seal 在 orphan GC 前归入 commit-recovery，history/range checkpoint 只归入 maintenance。既有 publication Error/unwind/独立进程 exit、旧/新 generation、并发 reader 和 HTTP readiness 矩阵不得减少。手动 segment 发布 A/B 将 `COGNIVIUM_PUBLICATION_BENCH_ROOT`、`TMPDIR` 和尚不存在的 `COGNIVIUM_PUBLICATION_BENCH_REPORT` 指向持久卷，运行 `cargo test --locked --offline --profile production -p cognivium-storage-local publisher::bench::persistent_immutable_publication_ab -- --ignored --nocapture`；它拒绝 tmpfs 并执行 4 KiB/1 MiB 各 30 对完全相同耐久协议。详见 [STORAGE_PUBLICATION_VERIFICATION.md](STORAGE_PUBLICATION_VERIFICATION.md)。

ADR-0072 的门禁覆盖 0/1/64/65/128/129 entries 的目录结果与精确量子计数、entry limit、mutation 前准入拒绝和重试、单遍 future-generation 跳跃、commit-recovery/maintenance/bulk 分类及零 permit 泄漏。Manifest/source 竞态校验、非 UTF-8/symlink/special/unmanaged entry、recovery-before-GC、lease/grace/byte/file purge、空间 backpressure 和重开矩阵不得减少。手动 A/B 将 `COGNIVIUM_METADATA_BENCH_ROOT`、`TMPDIR` 和尚不存在的 `COGNIVIUM_METADATA_BENCH_REPORT` 指向持久卷，运行 `cargo test --locked --offline --profile production -p cognivium-storage-local metadata_io::bench::persistent_directory_metadata_governor_ab -- --ignored --nocapture`；它拒绝 tmpfs/ramfs，执行 0/64/4,096 entries 各 30 对并核对 name/path/file type。详见 [STORAGE_METADATA_VERIFICATION.md](STORAGE_METADATA_VERIFICATION.md)。

ADR-0073 复用相同量子并增加 collect/stream 逐边界 name/type 对拍、4,096-entry 固定峰值、255/256-byte name policy、memory estimate 溢出、父池/局部池竞争、释放后原实例重试及 Error/panic/drop 零泄漏。startup、capacity、generation、purge 和 CLI/Engine metrics 走实际生产组合。持久盘 A/B 另设置尚不存在的 `COGNIVIUM_METADATA_MEMORY_BENCH_REPORT`，运行 `cargo test --locked --offline --profile production -p cognivium-storage-local metadata_io::bench::persistent_directory_collect_stream_memory_ab -- --ignored --exact --nocapture`；两臂均受 governor 治理、使用 100,000-entry bound 和顺序无关摘要。详见 [STORAGE_DIRECTORY_MEMORY_VERIFICATION.md](STORAGE_DIRECTORY_MEMORY_VERIFICATION.md)。

ADR-0074 增加 root+quarantine bytes/entries/staged generation 单遍 oracle、130 个 future orphan、byte/entry exact boundary 与 `+1` 拒绝、实际 bytes 多输出推进、超 admission 不变、unknown/symlink/溢出 fail-closed。生产组合硬断言 4 freeze+3 compaction 只扫描 7 次、至少 4 个 Base 的 global checkpoint 只扫描 1 次，history 与 range 的每个独立维护步骤也只建一份 inventory；既有 Error/unwind/进程退出、lease、backup、旧格式与 E2E 不减少。持久 A/B 设置尚不存在的 `COGNIVIUM_CAPACITY_INVENTORY_REPORT` 与非 tmpfs `COGNIVIUM_CAPACITY_INVENTORY_ROOT`，运行 `cargo test --locked --offline --profile production -p cognivium-storage-local lifecycle::inventory_bench::persistent_operation_capacity_inventory_ab -- --ignored --exact --nocapture`。详见 [STORAGE_CAPACITY_INVENTORY_VERIFICATION.md](STORAGE_CAPACITY_INVENTORY_VERIFICATION.md)。

ADR-0075 增加 storage-api fallback、local Delta/Run/Base 混合路由、重复与输入顺序、tombstone、旧 pinned view、checkpoint/flush/reopen、exact byte boundary、行数/deadline 拒绝和 metrics 门禁；Columnar 同时覆盖 v2/v3、Raw/压缩、cache/no-cache、filter、跨 group 历史、损坏、读取前字节拒绝、同页共享 extent 与稀疏页不跨 gap。持久 A/B 设置非 tmpfs 的 `COGNIVIUM_POINT_BATCH_ROOT` 和尚不存在的 `COGNIVIUM_POINT_BATCH_REPORT`，运行 `cargo test --locked --offline -p cognivium-storage-local --profile production point_batch_bench::persistent_point_batch_ab -- --ignored --exact --nocapture`。报告必须保留完整样本、结果 oracle、metadata/page/extent calls 和 process physical read bytes；零 physical bytes 不得解释为 HDD 提速。详见 [STORAGE_POINT_BATCH_VERIFICATION.md](STORAGE_POINT_BATCH_VERIFICATION.md)。

ADR-0076 的延迟打开门禁不得替代现有 publication/backup/scrub 强校验。普通 storage 重开只对 Manifest-bound v3 延迟 payload；v2、无绑定 reader 与新发布文件仍 full open。`Database::verify` 必须在恢复流校验前执行活动 Base/Run scrub。双原生 quality job 需在 x86-64/ARM64 执行相同损坏矩阵、六组 E2E 和 production build；单机 x86-64 报告不能关闭 ARM64 门禁。

`fmt`、`clippy -D warnings`、全部测试和 E2E 必须在 Linux x86-64 与原生 Linux ARM64 两个 Tier 1 job 通过；locked production 构建不得出现未提交生成物。WAL/模型格式变化必须增加兼容或明确拒绝测试。segment/run/Manifest golden digest 在两架构必须相同。性能结果必须同时记录样本量、构建模式、机器信息、正确性校验和延迟分位数。

CLI 的 E2E 断言必须先等待命令成功并完整捕获 stdout，再检查 JSON 契约。禁止把 Rust CLI 直接接到 `grep -q`：消费者命中后提前关闭 pipe 会使生产者收到 `EPIPE`，其是否在 flush 前退出受调度和架构影响，不能作为产品失败。服务 readiness 必须同时观察进程存活；超时或进程提前退出时输出服务日志后失败。该规则属于跨架构测试 harness 的确定性要求，不改变被测命令的退出码或响应断言。

依赖安全审计按 [ADR-0035](adr/0035-reproducible-dependency-audit-gate.md) 固定审计器版本并锁定其安装依赖，再扫描仓库 `Cargo.lock`。工具安装、advisory database 获取和扫描任一失败都阻断合并；不得用忽略列表把工具链漂移或未知扫描状态转换为绿灯。

## Merkle range 修复退出恢复

ADR-0264 的默认门禁在项目持久 `target-test-data` 目录生成三处不相邻差异的多叶代际。6个执行故障点
分别执行Error/panic恢复；36个子进程case覆盖basis、source sidecar、三个range的write/fsync/proof、
双槽ledger删除/create/write/file-sync/directory-sync及最终file checkpoint。每个子进程以固定退出码终止，
父进程新开store后只请求未记账range，完成语义证明、journal发布并核对CURRENT精确等于source。另有负例
同时把两个未来range写前，要求重开失败关闭；真实loopback HTTP测试执行2个稀疏range并完成最终发布。
这些是持久虚拟盘功能/进程退出证据，不是物理断电或HDD性能证据。

## 修复发布审计与Journal回收

ADR-0265把发布故障矩阵扩展为41个case：原journal/CURRENT边界继续覆盖，新增audit next的
create/write/file-sync/replace/root-sync/readback，以及journal私有rename、staging sync、逐成员删除、
目录删除和最终sync。每个case分别执行Error、panic和独立子进程`exit(86)`，父进程只通过真实store重开、
公开恢复API和重新语义验证收敛；最终必须保留规范`REPLICA-REPAIR-AUDIT.json`，且journal和GC目录均消失。
固定codec golden、逐字段篡改、未知字段、UUID版本、256/257回收边界、特殊GC成员零删除、audit损坏和
CURRENT认证后代迁移均为默认单元门禁。execution plan v7的控制读取、audit独立写入及metadata任一总上限
少1必须在workspace I/O前拒绝。默认测试仍位于项目持久`target-test-data`，不把`/tmp`或tmpfs结果解释为
HDD性能；物理断电、机械盘30对及ARM64原生结果仍须单独取得。

## 修复语义认证资源封套

ADR-0267要求`current_generation_certification_is_repeatable_and_read_only`通过真实backup→seed副本连续认证，
除稳定的generation/profile/proof/authority身份外，还必须断言generation observer只有read、没有write或
unclassified、失败和取消，父内存peak非零且不超过limit，并在返回前释放到零。随后分别把上一轮实际
generation admitted data和metadata计数减1，必须得到`IO_OPERATION_LIMIT`且候选树逐字节不变；operation
父内存比“最大阶段+完整性+observer”少1必须在root I/O前拒绝。CLI解析还须拒绝两个显式I/O上限为0。
ADR-0266的production profile `strace`测试继续覆盖相同入口，确保新增账本没有引入写系统调用。

## 完整修复请求资源回执

ADR-0268/0269/0271由`remote_manifest_and_extents_publish_with_real_engine_receipt`在持久项目目录和真实loopback socket
完成中断后workspace恢复、独立CLI发布及重复幂等调用。发布JSON必须报告非零本地写、Manifest非零请求header、零请求body和非零
响应header/body、非零extent请求header/body及响应header/body、HTTP应用层、非密钥配置摘要、独立语义阶段和非零父内存峰值；
幂等回执必须为一次Manifest请求、零extent、零本地写且不包含语义阶段。两条成功路径都必须精确核对总逻辑读取守恒，
并报告`http_application_complete=true`。
随后将幂等路径实际data或metadata计数分别减1，必须得到`IO_OPERATION_LIMIT`；父内存少一个observer额度必须
在root内容I/O前拒绝，三个负例前后目标目录逐字节相同。独立
`repair_request_header_limit_rejects_manifest_and_extent_before_connect`必须证明Manifest与extent请求头超限均在TCP连接前拒绝。
`transport_wire_complete`必须保持false，直到Host/代理自动字段、HTTP framing/压缩、DNS、socket/TLS/TCP、重传和内核缓冲进入
经过验证的传输收据；HTTP应用层完成不能替代该门禁。

ADR-0270/0271在相同E2E中继续要求资源格式4、`local_resolver.complete=true`、本地和语义bootstrap均为非零且
`resolver_bootstrap_complete=true`；幂等路径没有语义阶段，其bootstrap总量必须精确等于本地resolver计数。
`device_io`单元门禁证明零额度和过期deadline在resolver执行前拒绝、两次metadata在一次额度下只执行第一次；
resource-governor门禁证明bootstrap计数原子采纳、总额度少一拒绝且后续governed metadata不增加bootstrap分项。
这些是调用次数与准入证明，不是物理seek、leaf block或HDD延迟证据。

## 尚需外部认证

FP16/BF16/SQ8 的默认单元与集成门禁覆盖位模式、四 metric 解码 oracle、artifact 损坏、预算、registry、量化图和 ANN FP32 精排。可选 production profile 必须把 `COGNIVIUM_QUANTIZED_PERF_REPORT` 设为持久卷绝对路径，运行 `cargo test --locked --offline --profile production -p cognivium-vector-quantized --test performance -- --ignored --exact persistent_scalar_quantizer_profile --nocapture`；测试执行至少 30 样本并报告完整 artifact/raw、build/full-scan P50/P95/P99 与合成 Recall@10。它是内存 CPU/容量 smoke，不是物理 HDD、真实领域质量或原生 ARM64认证；详见 [SCALAR_QUANTIZATION_VERIFICATION.md](SCALAR_QUANTIZATION_VERIFICATION.md)。

30 天混合负载、断电级故障、磁盘满、文件系统差异、KMS/密钥轮换、漏洞扫描、渗透测试和跨版本滚动升级需要独立环境与时间窗口。通过这些门禁前版本标识保持 Production Preview。
## 有界备份发布门禁

ADR-0056 使用独立 backup-local 的清单/路径/预算/摘要矩阵、共通 64 KiB exact copy 的短读写/Interrupted/错误 oracle、WAL visitor 与原 collecting reader 对拍，以及 metadata-only artifact export 证明。`tests/backup_integrity.rs` 覆盖 Raw/adaptive Base、WAL tail、历史/幂等、只读 CLI 和源 WAL 损坏拒绝。`tests/backup_process.rs` 在独立 feature target 执行发布边界 exit 和 source lock 的 Error/unwind 恢复；该测试二进制串行化自身两个用例，隔离并行测试线程的 `fork` 到 `exec` 锁描述符继承窗口。默认构建不得包含 backup probe 或测试注入。完整 E2E 与双向原生备份消费者在首次数据库打开前调用 `verify-backup`。

可选 30 样本组件基准：在持久目录设置 `COGNIVIUM_BACKUP_REPORT` 和 `TMPDIR`，执行 `cargo test --locked --offline --profile production -p cognivium-backup-local --test performance -- --ignored --nocapture`。分别记录内核 copy+整文件读回、流式 copy+有界读回、完整 provider 发布和只读完整性验证；前两者文件字节/同步调用相同，但复制路径和来源证明不同。完整 provider 基准使用空业务 validator，不是 Engine 备份/RTO；不能声称进程 RSS 只占 64 KiB，也不能用热缓存虚拟盘代替真实 HDD、ARM64 或并发维护认证。
完整 Engine 另设 `COGNIVIUM_BACKUP_ENGINE_REPORT`，执行 `cargo test --locked --offline --profile production --test backup_performance -- --ignored --nocapture`。Raw/adaptive 各 30 次，128 个 4 KiB Resource、一轮 checkpoint 与一个未物化更新，计量 backup 全调用、文件完整性校验和恢复打开/WAL verify；计时外核对全部资源、历史和幂等。没有写并发时全调用覆盖提交锁占用，但不是直接测得锁等待/并发 P99；无已填充全文/向量/图 artifact，不代表所有负载认证。
