# ADR-0038：跨架构 backup interchange 硬门禁

状态：Implemented
日期：2026-09-09

## 背景

x86-64 与 ARM64 已分别执行相同的格式、Clippy、测试、production build 和 HTTP E2E，但“两个平台各自能创建并重开自己的数据库”不能证明磁盘格式真正可互换。native endian、`usize` 宽度、浮点序列化、目录遍历顺序或未固定的 padding 都可能只在跨机器恢复时暴露。

数据库已声明 WAL、Columnar Base、Delta Run、Manifest、统计目录以及 BM25/ANN/CSR/CSC generation 都是可移植格式，因此发布门禁必须消费另一架构生成的真实备份，而不能仅比较少量 golden bytes。

## 决策

### 1. Producer/consumer 拓扑

现有完整 HTTP E2E 在每个原生 runner 上生成包含 56 个提交的数据库，覆盖知识、Resource、Memory、Provenance、Receipt、CDC、Context、Shape、Ontology、Projection、Columnar checkpoint 以及激活的 scalar/BM25/ANN/CSR/CSC generation。E2E 增加显式 export 参数，把已经由 `backup` 和 `verify` 成功验证的 backup 复制到 runner 临时目录；默认本地运行仍自动清理且不导出。

`quality-x86-64` 与 `quality-arm64` 分别上传独立、短保留期的不可变 CI artifact。下游阻断矩阵只执行两个方向：

- x86-64 producer → ARM64 consumer；
- ARM64 producer → x86-64 consumer。

consumer 必须从仓库当前提交重新构建本机 production binary，下载对端 artifact，先离线 `verify`，再只读启动并通过 HTTP 验证 commit、水位、历史 Claim、Resource、Memory、semantic projection、typed query，以及全文/向量/图 generation 实际打开和查询。不得用 producer binary、重新编码或迁移步骤掩盖不兼容。

### 2. 信任与确定性

CI artifact 只被视为传输容器，不被视为可信数据库。consumer 必须执行现有 fail-closed 校验：backup manifest 文件集合与逐文件 digest、FORMAT/CURRENT、WAL hash chain/frame、Base/run checksum与强摘要、index artifact manifest/identity/长度/摘要及 provider 结构复核。任何额外文件、symlink、截断、未知 feature、错误水位或逻辑结果差异都失败。

数据库格式不得持久化指针宽度、native endian、struct memory image、CPU feature 或平台路径。浮点相关 ANN 数据继续使用显式 little-endian IEEE-754 bits，最终候选由精确 rerank/oracle 验证。目录和 map 持久化顺序必须 canonical；consumer 不允许因架构不同重新生成 digest。

### 3. CI 生命周期与成本

producer artifact 仅服务同一 workflow run，保留 1 天；不发布 release、不包含 secret、token 或用户输入。下游 job 依赖两个 quality job 成功，因此不会消费未通过本机门禁的备份。consumer 只构建服务 binary并运行专用恢复脚本，避免重复整个写入 E2E。

该门禁在每次 push 与 pull request 阻断。未来格式 major/minor 迁移必须把“旧版本 producer → 新版本双架构 consumer”加入兼容矩阵；当前同提交互换不能替代升级兼容测试。

## 验收

1. 两个原生 runner 都导出经本机 `backup` + `verify` 的完整 backup，artifact 上传失败即阻断。
2. ARM64 使用本机 production binary 验证并读取 x86-64 backup；x86-64 对 ARM64 backup执行同样流程。
3. consumer 断言 `commit_seq=56`，历史 Claim/Resource/Memory/semantic projection 均正确，并确认 scalar/BM25/ANN/CSR/CSC generation 水位与真实查询结果。
4. consumer 不写数据库、不运行迁移、不从 WAL 重建并覆盖原制品；退出后再次 `verify`。
5. 脚本可在 `${PERSISTENT_DIR}` 等持久路径本地复现；`/tmp` 只允许 CI runner 的短生命周期 transport staging，不作为性能证据。

## 影响

CI 增加两个轻量 consumer job和备份 artifact 传输时间，换取完整持久格式的跨架构恢复证明。该门禁证明兼容性与正确性，不形成 ARM64/x86-64 性能等价声明；双架构性能仍需要独立受控 runner、样本分布和回归阈值。

## 实现与验证证据

提交 `935c0e7` 实现 producer export、短期 artifact 传递和专用 consumer 校验。2026-09-09 的 GitHub Actions run `34291536879` 中，`quality-x86-64`、`quality-arm64`、`audit`、`portable-x86-64-to-arm64` 与 `portable-arm64-to-x86-64` 五个阻断作业全部成功。该证据只覆盖同一提交、当前格式版本的双向互换；旧版本 producer 到当前 consumer 的升级矩阵仍是后续硬门禁，不能从本次结果推断。
