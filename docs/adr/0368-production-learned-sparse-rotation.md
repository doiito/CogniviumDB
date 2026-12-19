# ADR 0368：Production Complete learned-sparse 第八槽

- 状态：Implemented；严格Clippy与43项soak通过，真实模型33窗口因索引内存准入失败，软件门禁未关闭
- 日期：2026-10-06
- 关联：ADR-0350、0352、0358、0362～0367

## 计划与边界

接通既定八槽注册表的最后一槽，不改变 profile 顺序、业务身份、三提交计划或数据格式。
先完成配置与查询证明，再完成真实离线模型的整轮/增量、三个已提交前缀、重开及备份恢复测试，
最后执行软件组合门禁和独立非功能门禁。主线正在验收的源码不变，本项在独立 worktree 开发。
第八槽的软件验收不等于完整 supervisor 的 retention、图分析周期重建、容量、故障或长稳验收；
`production-complete.execution_ready` 保持 false，直到整个 profile 的所有模块真正实现。

## 配置所有权和模块设计

`RuntimeConfig` 只增加借用已冻结 `LearnedSparseConfigDocument` 的访问器，不重新读配置文件、
不再次校验/加载模型、不从 Engine 私有状态逆向构造配置。worker 向通用索引执行器传递相同 runtime。
执行器在任何生命周期提交前重新验证 runtime 的不可变 plan digest；
没有模型的既有专项显式传入 None，第八槽缺少配置必须在 build 前拒绝。

注册表 `IndexConfigContext` 同时携带可选 Claim graph generation 和可选借用稀疏配置。
`LearnedSparseRuntime` profile 直接解析已规范化的 provider JSON，不制造第二套配置默认值，
不提高用户的内存/I/O/候选上限。Engine 继续拥有 native/bundle 完整验证、pipeline 身份、模型推理、
Provider 准入、外排、页读取、父子资源治理和 FullArtifact；soak 不依赖私有 builder。

`ActiveIndexExpectations` 继续限制最多八项；独立 `indexes/sparse_oracle.rs` 拥有稀疏查询证明。
激活或从目录收集后，将计划绑定的规范 provider 配置与指定 active generation 的配置逐值比较，
绑定完整模型身份（含 pipeline digest）。缺少 runtime、配置不等或缺少模型绑定均失败关闭。
只保留固定大小身份和单次计数快照，额外内存不随历史增长；不为每次查询重推理所有历史文档。
所有源码文件保持 3,000 行以内，测试支持和整轮/前缀测试分别组织。

## 生命周期、查询与证据

复用 `build + replay → activate + replay → reclaim + replay` 执行器；继续验证精确提交序位、
唯一 active、配置、代际、runtime/catalog watermark、四文件 artifact 和 FullArtifact。
默认第 32 窗口在三提交前为 head 725，三提交后为 728；第 33 窗口为 748。
实际执行必须同时与 `WindowProgram` 计算值比较，不用手写 head 替代计划。

当前 strict retrieval 及恢复回调要求：

1. 稀疏 trace generation 等于绑定 generation，trace watermark、snapshot 和 runtime 水位等于预期 head；
2. 非零 sparse candidates，至少一个同租户的有效结果带 `learned_sparse`，所有 facts 不跨租户；
3. 无 truncated、degradation 或 index degradation；已有业务 witness 的权威验证继续保留；
4. 每次查询确实新增推理 session acquisition，所有 session 返回池，无新增 deadline/queue rejection；
5. 既有首窗口向量基座查询也执行稀疏证明，不能只查询全部位于 overlay 的当前窗口。

通用查询正确性不要求任意模型都把随机标识词的目标文档排入 sparse top-k；这属于领域质量，
不能把 BM25 的唯一词自命中假设套到学习模型。真实模型的小规模整轮专项另对固定旧/新 witness
明确要求 learned-sparse channel，证明 base 与增量不是空壳。生产 workload 的业务文本、token、
候选预算和排名算法不为通过英文模型测试而改变。

查询摘要在 sparse trace 存在时以独立 domain tag 吸收 generation、水位和候选数；
无 sparse 的既有 Core 摘要保持不变。模型身份由计划的运行摘要和每次代际配置比较绑定。
当前公开 metrics 没有稀疏专属读取页/字节收据；推理计数和 FullArtifact 不是物理读证明。
专项读收据、受控 cold-cache、真实 HDD 归因仍是独立待完成需求，不以其他索引或设备总计冒充。

## 测试设计

- 无资产普通测试：八槽顺序、缺失配置、规范配置复用、runtime/plan 漂移拒绝，缺少模型绑定拒绝；
  查询 trace 水位/代际/租户/通道/降级/推理计数/资源归还逐项负例。
- 显式 ignored 真模型测试：复用 ADR-0364 固定资产核验，不下载、不调用远程推理，不使用 fixture producer；
  使用 soak 正式 `RuntimeConfig::database_config` 的默认父配额，不能只在 Engine 特殊 8 GiB 夹具里通过。
- 整轮执行 33 窗口，包含原七槽、精确 head、即时整窗重放、基座/新增量 witness、跨租户、
  完整 verify、原库重开以及 verified backup seed 恢复；重新绑定期望并比较。
- 三个真实模型已提交前缀分别关闭重开，按同一计划只补齐剩余提交、重复重放 head 不变；
  保留七槽 21 前缀和 29 窗口普通专项，不用跳过原有断言缩小回归范围。
- 固定 Rust/GCC 的格式、架构/正式文档、严格 Clippy、ARM64 交叉及相关回归；
  主线完整验收终结且本分支专项通过后才安排合并后的全 workspace、production、SDK/ABI/E2E。

所有测试数据在持久 `${PERSISTENT_DIR}`，资产 test root 必须显式配置并拒绝 tmpfs。
默认 ignored 不算验收通过；失败现场与日志保留，不能提高既有期限或吞掉错误让矩阵变绿。
真实模型 production-profile、native RSS/吞吐/P99、取消、原生 x64/ARM64、物理 HDD、
24h/7d/30d 和完整生产故障矩阵继续独立追踪，不因第八槽功能通过而关闭。

## 归并准入修正后的诊断计划

ADR-0371源码`1037e4c4`修正小run过度预留后，真实Engine/HTTP分别通过，33窗口不再在第4窗口
内存准入失败，但在Claim图查询证明处失败；本链05:13:52 UTC退出101，现场保留。
下一步只增加有界、无业务内容的图证明失败诊断：head、期望/trace/runtime generation、访问算子、
adjacency visits、expanded/text/vector/sparse candidates及稀疏generation。保持所有原断言和查询不变，
先区分实际图路径失效、代际漂移与预融合seed重叠，不直接删除expanded/channel断言使测试变绿。
任何图证明合同修改都须在诊断结果后重新设计，并继续证明真实CSR/CSC访问和图结果正确性。
