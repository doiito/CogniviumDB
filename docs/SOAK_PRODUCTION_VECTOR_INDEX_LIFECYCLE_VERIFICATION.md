# Production Complete分页向量轮转验证记录

日期：2026-10-05
范围：ADR-0353第二个Claim索引槽的软件合同，不代表完整八槽认证或物理介质性能认证。

## 结论

设计提交`36ca3ec`和实现提交`eaa7458`完成了`claim-vector`生产轮转的软件切片。注册表使用不可变长稳计划生成
format 1.3、Cosine、centroid分区、segmented RaBitQ4候选与FP32最终重排的完整有界配置；通用生命周期执行器只在存在
typed query oracle时允许提交。分页全文与分页向量是当前唯一受支持的两个槽，剩余六槽在写入前失败关闭。

第二槽已经通过build、activate、reclaim精确幂等与三个已提交前缀重开、八窗口持久集成、量化物理路径计数、六文件
`FullArtifact` scrub、原库关闭重开和同窗backup/restore查询。它可以标记为“软件切片完成”，但整个
Production Complete索引轮转仍为`Partial`。

## 设计与实现证据

- `registry.rs`以checked arithmetic把`max_events * ingests_per_window`绑定为Claim容量，并显式约束tenant、页、overlay、
  query、rerank、候选模型、分区模型、训练和probe资源；任何溢出或零上限均失败关闭。
- `oracle.rs`是独立于registry和executor的可扩展typed dispatcher。向量probe同时验证catalog/runtime/trace generation、
  非零候选、目标事实的`vector_exact`通道、量化query/record/page/byte计数递增，以及budget/deadline abort不递增。
- `exact_scan_threshold = 1`确保只要tenant基座含两个以上向量，认证查询就不能绕过量化候选路径；公开分数仍由候选上的
  FP32 authority重算。
- 前缀恢复矩阵对分页全文和分页向量分别在build、activate、reclaim提交后关闭数据库，再以相同稳定请求恢复到唯一合法终态。
- 新增文件中`oracle.rs`为171行、向量轮转测试为297行；既有registry为341行、executor为560行，均远低于3,000行门禁。

## 八窗口持久集成

`production_eighth_window_rotates_quantized_vector_reopens_and_restores`在仓库当前工作目录的持久文件系统创建数据库和备份，
连续执行八个不可变窗口。每窗结束的精确head为：

`20, 44, 64, 91, 111, 135, 155, 182`

最终断言包括：

- `claim-fulltext`与`claim-vector`均只有一个active generation 2；
- 向量provider配置保存format 1.3、segmented RaBitQ4、centroid分区和阈值1；
- runtime与retrieval trace均指向generation 2，目标Claim由`vector_exact`通道返回；
- quantized query、code record、code page和code byte计数均非零，budget/deadline abort均为零；
- `Database::verify`对向量制品执行`FullArtifact`，精确检查六个文件；
- backup以head 182打开为独立数据库并再次完成typed retrieval与verify；原数据库关闭重开后结果相同。

## 已执行门禁

- `cargo test --locked --offline --workspace --all-targets --all-features -- --test-threads=1`：全工作区通过；主库
  467项通过、5项显式opt-in忽略，`cognivium-soak` 25项通过、1项显式opt-in忽略；既有660场业务/下层持久边界矩阵无回归。
- `cargo clippy --locked --offline --workspace --all-targets --all-features -- -D warnings`：通过。
- 固定`CC=/usr/local/gcc-14.2.0/bin/gcc`、对应`g++`、`gcc-ar`、`gcc-ranlib`和Cargo linker，执行
  `cargo build --locked --offline --profile production --workspace --all-targets --all-features`：8分22秒完成，退出码0。
- `./scripts/check-architecture.sh`与`./scripts/check-formal-docs.sh`：通过；架构检查覆盖72个受保护HTTP handler、
  Rust 1.98.1、73个manifest及CI/Docker工具链钉住。
- `./scripts/check-client-sdk.sh`：Rust、Go、Java 8、Python和TypeScript合同、边界、可复现制品及offline smoke通过。
- `./scripts/check-arm64-cross.sh`：使用`${COGNIVIUM_RUST_BUILDER_ROOT}`中的
  `aarch64-linux-musl` GCC 14.2.0完成全workspace/target/feature检查。
- `TMPDIR`指向仓库所在`${TEST_BLOCK_DEVICE}` ext4持久目录后执行`./scripts/test-e2e.sh`：真实production daemon完整E2E通过，
  包括分页全文、分页向量、图索引生命周期、持久delta、量化计数、backup和restart恢复。

## 未关闭硬门禁

- Claim graph、graph analytics、Resource scalar、Memory分页全文、Memory temporal和真实learned-sparse六槽的typed oracle与轮转；
- 分页向量槽专属的WAL sync/publication不确定性、独立进程exit/TERM/KILL、reader lease竞争和quarantine/purge债务矩阵；
- 独立非tmpfs性能报告中的build/open/query/scrub/reclaim延迟、RSS、scratch、逻辑/物理I/O与空间峰值；
- 指定物理HDD/NVMe的cold/warm、前台查询/写入/checkpoint/backup干扰、near-full/ENOSPC和硬件断电；
- 原生x86-64与ARM64完整轮转、NEON路径和制品互产互读；交叉检查不能替代原生运行；
- 24h、7d和30d真实长稳。

本记录不使用tmpfs吞吐、理论压缩比、短Smoke或交叉编译结果宣称物理性能，也不把通用660场回归矩阵表述为新增向量槽的
专属故障矩阵。
