# Production Complete Claim 图轮转验证记录

日期：2026-10-05
范围：ADR-0354第三个Claim索引槽的软件合同，不代表完整八槽、物理介质性能或双原生长稳认证。

## 结论

设计提交`9b212d3`与实现提交`73ff68e`完成`claim-graph`生产轮转的软件切片。第三槽使用计划绑定的边、顶点、
双向邻接、overlay和查询上限构建CSR/CSC generation 2；持久实例保留受治理的原始制品并执行三文件预算化
`FullArtifact` scrub。生命周期查询证据从单槽升级为最多八项的累计typed集合，因此第三槽启用后同一GraphRAG响应会继续证明
分页全文与量化向量路径，并新增Claim图generation、物理operator、邻接访问和`graph_proximity`结果证明。

第三槽已经通过build、activate、reclaim精确幂等和三个已提交前缀重开、12窗口持久集成、原库关闭重开与同窗
backup/restore。它可以标记为“软件切片完成”；完整Production Complete仍为`Partial`，剩余五槽及物理/长期门禁没有关闭。

## 设计与实现证据

- `registry.rs`新增独立Claim图profile，以checked arithmetic从不可变plan/workload推导全部七个provider字段；边、顶点和邻接
  超过`u32`物理ordinal或任一乘法溢出均在提交前失败关闭。
- `index-graph/artifact.rs`精确绑定metadata、edge rows和topology三个文件，复核Manifest摘要、文件集合、声明长度、总字节与
  BLAKE3；scrub在读取前一次预检完整I/O预算，少1字节不扣减，成功报告精确文件/edge/byte计数。
- catalog绑定的持久图返回`FullArtifact`；无catalog的可重建内存fallback只返回`Structural`，不会冒充轮转证据。
- `ActiveIndexExpectations`按注册表顺序收集全部活动且已有typed oracle的槽，拒绝空代际、重复kind和超过八项；尚无oracle的
  后续槽仍在任何写入前失败关闭。
- Claim图oracle同时验证runtime/trace generation、`CsrCscGraphExpand`、非零邻接访问和扩展候选，并要求至少一个非seed Claim
  通过`graph_proximity`进入结果。向量oracle要求量化query逐次前进；码记录/页/字节已有非零证据且单调，允许合法的overlay-only
  分区命中不重复读取base码页。
- 共通窗口夹具已抽取到`rotation_test_support.rs`；图轮转、向量轮转、registry、oracle和executor保持独立职责，全部源文件低于
  3,000行。

## 12窗口持久集成

`production_twelfth_window_rotates_claim_graph_reopens_and_restores`在仓库当前工作目录的持久文件系统创建数据库和备份，连续执行
12个不可变窗口。每窗结束的精确head为：

`20, 44, 64, 91, 111, 135, 155, 182, 202, 226, 246, 273`

最终断言包括：

- `claim-fulltext`、`claim-vector`和`claim-graph`均只有一个active generation 2；
- Claim图配置精确为64 edges、128 vertices、128 adjacency entries、128 overlay edges、100 query seeds、2 hops和64字节关系类型；
- runtime与retrieval trace均指向图generation 2，物理operator、邻接访问、扩展候选和非seed图通道均非空；
- 同一响应继续证明分页全文generation 2和量化向量generation 2，且严格检索没有降级或截断；
- `Database::verify`对Claim图制品执行`FullArtifact`，精确检查三个文件；
- backup以head 273打开为独立数据库并再次完成三项typed查询与完整verify；原数据库关闭重开后结果相同。

## 已执行门禁

- `cargo test --workspace --all-targets --all-features`：全工作区通过；主库467项通过、5项显式opt-in忽略，
  `cognivium-soak` 26项通过、1项显式opt-in忽略；既有660场业务/下层持久边界矩阵无回归。
- Claim图provider 9项测试通过；第三槽三个已提交前缀重开补齐矩阵和12窗口组合测试通过。
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`：通过。
- 固定`CC=/usr/local/gcc-14.2.0/bin/gcc`及对应`g++`、`gcc-ar`、`gcc-ranlib`和Cargo linker，执行
  `cargo build --locked --offline --profile production --workspace --all-targets --all-features`：7分55秒完成，退出码0。
- `./scripts/check-architecture.sh`与`./scripts/check-formal-docs.sh`：通过；架构检查覆盖72个受保护HTTP handler、
  Rust 1.98.1、73个manifest及CI/Docker工具链钉住。
- `./scripts/check-client-sdk.sh`：Rust、Go、Java 8、Python和TypeScript合同、边界、可复现制品及offline smoke通过。
- `./scripts/check-arm64-cross.sh`：使用`/base-devp/rust-builder-linux-musl-14.2.0`中的
  `aarch64-linux-musl` GCC 14.2.0完成全workspace/target/feature检查。
- `TMPDIR`指向仓库`target/e2e-tmp`持久目录执行`./scripts/test-e2e.sh`：真实production daemon完整E2E通过。
- 同一持久`TMPDIR`执行`./scripts/test-client-sdk-e2e.sh`和`./scripts/test-mcp-server-e2e.sh`：五语言SDK共享服务及MCP
  默认只读、显式Memory写入、daemon重启路径通过。

## 未关闭硬门禁

- Claim graph analytics、Resource scalar、Memory分页全文、Memory temporal和真实learned-sparse五槽的typed oracle与轮转；
- Claim图槽专属的WAL sync/publication不确定性、独立exit/TERM/KILL、reader lease竞争和quarantine/purge债务矩阵；
- 独立非tmpfs性能报告中的build/open/query/scrub/reclaim延迟、RSS、逻辑/物理I/O与空间峰值；
- 指定物理HDD/NVMe的cold/warm、前台查询/写入/checkpoint/backup干扰、near-full/ENOSPC和硬件断电；
- 原生x86-64与ARM64完整轮转和制品互产互读；交叉检查不能替代原生ARM64运行；
- 24h、7d和30d真实长稳。

本记录不使用tmpfs吞吐、resident图短测、理论复杂度或交叉编译结果宣称物理性能，也不把通用660场回归矩阵表述为新增图槽的
专属故障矩阵。
