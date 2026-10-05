# Production Complete 图分析轮转验证记录

日期：2026-10-05
范围：ADR-0355第四个索引槽的软件合同，不代表完整八槽、周期重建、物理介质性能或双原生长稳认证。

## 结论

设计提交`0bb88c9`、语义细化提交`1fd6370`与`d9f2797`、实现提交`2bc1467`完成
`claim-graph-analytics`生产轮转的软件切片。第四槽不再使用空配置，而是以不可变计划推导受限External构建参数，并在提交前绑定
当前active Claim图generation。累计typed oracle通过公开API分别分页读取PageRank score与WCC membership，同时继续证明分页全文、
量化向量和CSR/CSC Claim图三条已有物理路径。

第四槽已经通过build、activate、reclaim精确幂等及三个已提交前缀重开、16窗口持久集成、原库关闭重开与同窗backup/restore。
固定快照之后的Claim写入还证明派生结果会进入稳定的`RebuildPending`状态，oracle不会读取旧结果。它可以标记为“软件切片完成”；
完整Production Complete仍为`Partial`，剩余四槽及物理/长期门禁没有关闭。

## 设计与实现证据

- `PagedGraphAnalytics`配置profile使用checked arithmetic推导64 edges、128 vertices和256 result rows，固定两个作业、64 KiB
  LZ4页及External/layout硬上限；零容量、溢出、超过`u32` ordinal、窗口deadline不足或Claim图source缺失都在写入前失败关闭。
- 执行器只通过公开catalog与health API解析source，要求唯一active Claim图、健康runtime、同generation和不超前的catalog watermark；
  Engine再次执行权威source-generation绑定，最终catalog规范JSON必须与预期完全一致。
- fresh oracle对PageRank和WCC各读取limit 1的前两页，校验result/source generation、source snapshot、算法ID/版本、config摘要、
  收敛、非近似、非stale、顶点/边计数、typed row、分页前进和Node identity不重复。
- stale oracle要求runtime generation与catalog generation一致、runtime watermark等于authority head、catalog watermark保持最后fresh值、
  trigger位于二者之间、attempts为0且reason精确；它不向旧代际发出结果查询。
- `ActiveIndexExpectations`把base snapshot、delta watermark和freshness保存为typed状态。GraphRAG操作与backup/restore回调消费同一累计
  oracle，字符串trace或artifact存在都不能冒充图分析查询证据。
- provider的External planner、算法、格式、CRC/codec、range I/O和scrub没有复制到worker；registry、executor、共通oracle、图分析
  oracle和集成测试保持独立模块，全部源文件低于3,000行。

## 16窗口持久集成

`production_sixteenth_window_rotates_graph_analytics_reopens_and_restores`在仓库持久文件系统创建数据库和备份，连续执行16个不可变窗口。
每窗结束的精确head为：

`20, 44, 64, 91, 111, 135, 155, 182, 202, 226, 246, 273, 293, 317, 337, 364`

最终断言包括：

- `claim-fulltext`、`claim-vector`、`claim-graph`和`claim-graph-analytics`均只有一个active generation 2；
- 图分析制品格式精确为2.0，配置绑定Claim图generation 2，source snapshot为361，生命周期结束catalog/runtime watermark为364；
- PageRank与WCC各自两页typed结果通过，同一累计oracle继续证明前三槽，没有降级、截断或过期结果读取；
- `Database::verify`执行`FullArtifact`语义scrub，精确检查六个文件且检查页数大于4；
- backup以head 364打开为独立数据库并再次完成四槽typed oracle与完整verify；原数据库关闭重开后结果相同；
- 随后一次Claim transition精确提交head 365；runtime watermark为365、catalog watermark仍为364、trigger为365，reason精确为
  `GRAPH_ANALYTICS_STALE_AT_365`，从而区分“观察到新权威提交”和“派生结果已经重建”。

## 已执行门禁

- `cargo test --workspace --all-targets --all-features`：全工作区通过；主库467项通过、5项显式opt-in忽略，
  `cognivium-soak` 27项通过、1项显式opt-in忽略；既有660场业务/下层持久边界矩阵无回归。
- 图分析provider 125项通过、1项物理性能测试显式忽略；第四槽16窗口测试与四槽×三个已提交前缀恢复矩阵通过。
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`：通过。
- 固定`CC=/usr/local/gcc-14.2.0/bin/gcc`及对应`g++`、`gcc-ar`、`gcc-ranlib`和Cargo linker，执行
  `cargo build --locked --offline --profile production --workspace --all-targets --all-features`：退出码0。
- `./scripts/check-architecture.sh`与`./scripts/check-formal-docs.sh`：通过；架构检查覆盖72个受保护HTTP handler、
  Rust 1.98.1、73个manifest及CI/Docker工具链钉住。
- `./scripts/check-client-sdk.sh`：Rust、Go、Java 8、Python和TypeScript合同、边界、可复现制品及offline smoke通过。
- `./scripts/check-arm64-cross.sh`：使用`/base-devp/rust-builder-linux-musl-14.2.0`中的
  `aarch64-linux-musl` GCC 14.2.0完成全workspace/target/feature检查。
- `TMPDIR`指向仓库`target/e2e-tmp`持久目录执行`./scripts/test-e2e.sh`、`./scripts/test-client-sdk-e2e.sh`和
  `./scripts/test-mcp-server-e2e.sh`：真实production daemon、五语言SDK共享服务和MCP读写/重启路径通过。

## 未关闭硬门禁

- Resource scalar、Memory分页全文、Memory temporal和真实learned-sparse四槽的typed oracle与轮转；
- 图分析周期重建成功后的新generation，以及槽专属WAL sync/publication不确定性、独立exit/TERM/KILL、reader lease竞争和
  quarantine/purge债务矩阵；
- 独立非tmpfs性能报告中的build/open/query/scrub/reclaim延迟、RSS、逻辑/物理I/O与空间峰值；
- 指定物理HDD/NVMe的cold/warm、前台查询/写入/checkpoint/backup干扰、near-full/ENOSPC和硬件断电；
- 原生x86-64与ARM64完整轮转和制品互产互读；交叉检查不能替代原生ARM64运行；
- 24h、7d和30d真实长稳。

本记录不使用tmpfs吞吐、resident短测、理论复杂度或交叉编译结果宣称物理性能，也不把通用660场回归矩阵表述为新增图分析槽的
专属故障矩阵。
