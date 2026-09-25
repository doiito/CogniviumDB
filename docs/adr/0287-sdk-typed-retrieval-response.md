# ADR 0287：Python/TypeScript typed GraphRAG 响应与检索来源证明

- 状态：Complete（GraphRAG typed response 范围）
- 日期：2026-09-25
- 关联：ADR-0279、ADR-0280、ADR-0286、GraphRAG HTTP API

## 问题

Python 与 TypeScript SDK 已能安全发送 GraphRAG 请求，但仍把成功响应作为无类型 JSON 返回。
调用者必须猜测 Claim、Evidence、冲突关系和 trace 的字段；learned-sparse generation、watermark、
候选数和降级原因也无法通过稳定类型读取。这不满足 Agent 开发者的易用性要求，且会让错误响应形状
在业务代码深处才暴露。

## 决策

两个 SDK 为 `/v1/retrieval/graph-rag` 提供同构的 typed response：

- `EvidenceBundle`、`RankedFact`、`Claim`、`Evidence`、`TypedValue`；
- 完整 contradiction relation、evidence link、resolver 与 resolution；
- `RetrievalTrace`，包含 text/vector/sparse/graph 候选、各索引 generation、sparse watermark、
  graph access receipt 和 index degradation reason；
- 顶层 `raw` 保存完整原始对象，使新服务端字段在 SDK 升级前仍可读取。

解析器必须在客户端方法返回前递归验证必需字段、数组/对象形状、枚举、nullable 字段、有限浮点、
非负计数和整数安全范围。Python 拒绝 `bool` 冒充整数；TypeScript 拒绝非 safe integer，避免静默精度
损失。缺失、错型、NaN/Infinity、未知 tagged value/status 或不安全整数统一映射为 `ProtocolError`。
未知对象字段不拒绝，由 `raw` 保真；这一区分允许协议前向扩展，同时不让已声明字段降级为动态类型。

`graph_rag`/`graphRag` 的返回类型直接改为 `EvidenceBundle`，不新增并行的“typed 可选方法”，避免
同一稳定端点长期存在两套成功语义。请求合同、transport、响应字节上限和 server error 行为保持不变。

## 模块边界

- Python：模型放在 `models.py`，纯解析逻辑放在独立 `retrieval.py`；sync/async client 只负责调用解析器。
- TypeScript：类型放在 `models.ts`，runtime type guards/解析放在独立 `retrieval.ts`；client 不内联 schema。
- 两种实现使用相同 golden shape，并分别覆盖完整成功、learned-sparse provenance、未知字段保留和
  每类关键畸形输入。

所有文件继续遵守单文件 3,000 行门禁。解析器不执行网络、模型推理或数据库逻辑，也不复制服务端排名。

## 验收

1. sync Python、async Python 与 TypeScript 返回 typed `EvidenceBundle`；
2. sparse candidate/generation/watermark、degradation 和原始未知字段可访问；
3. 缺失字段、非有限数、bool-as-int、TypeScript unsafe integer 和错误 tagged value 失败关闭；
4. Python lint/strict typing/tests/wheel+sdist 离线安装，以及 TypeScript lint/strict compile/tests/npm
   可复现制品门禁全部通过；
5. production daemon SDK E2E 继续通过，且现有用户可直接读取 typed 字段。

本 ADR 只关闭 GraphRAG 响应类型与来源证明，不把其他管理端点、SBOM/签名、真实 learned-sparse 模型
E2E、物理 HDD 或双原生架构门禁标记完成。
