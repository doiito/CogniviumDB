# ADR 0385：Python/TypeScript 完整 Memory 响应合同

- 状态：Partial / implemented on independent branch；功能及制品通过，完整生产组合待验
- 日期：2026-10-07
- 需求：ADR-0280 完整领域响应类型、Agent SDK 易用性；不改变 Rust 服务协议或推理实现

## 计划与范围

先修正需求矩阵的副本实现证据遗漏，再完成本设计；随后实施模型、共通校验、客户端接线、
Rust/双 SDK 共享合同、负路径和真实服务功能测试，最后记录当前源码验证边界。
整体产品需求不缩减。本切片覆盖已存在的十一个 Memory helper：upsert/list/search/reap/delete、
普通/reviewed feedback 写入、feedback get/search、consolidate/get consolidation；
按端点清单逐项验收，不以估计数量代替覆盖。其他领域 typed request/response、包签名和
双原生/物理介质/生产级 E2E 仍独立开放。

## 合同与模块设计

Rust resource-api 的 Serialize 合同及 HTTP handler 返回类型是权威：mutation 返回
ManagedWriteResponse，不是 MemoryRecord；list 返回数组；search/TTL/feedback/proof 均保留
其真实 envelope。共享 JSON golden 由 resource-api 测试逐种反序列化、重新序列化严格对拍，
Python sync/async 与 TypeScript 使用同一文件。fixture 包含全部 feedback target variant、
四种 Memory kind、带/不带 derivation、可选 trace/cursor、空集合及可为负的历史时间。

每种 SDK 分为 memory_models（不可变类型）、memory（纯解析）及既有 client 接线。
从 GraphRAG parser 抽取 wire validation 原语，供两个领域共用，避免交叉依赖业务 parser。
保留原 GraphRAG 接口与验证行为；通用错误只显示固定字段路径，不打印业务值或凭据。
模型采用 Python frozen dataclass/tuple 与 TypeScript readonly/frozen object；动态 content 和
raw 仍是 JSON 载荷，不声明深层不可变。raw 保留完整未知字段，低层 execute 继续可取得原始响应。
不增加第二套可选 typed helper；既有 Memory helper 直接返回类型化模型，更新示例与测试。
首次发布前允许此返回类型收敛；不修改服务端格式或现有协议主版本。

## 严格性与前向兼容

- 必需字段缺失、错型、未知 enum/tag、非有限数、bool-as-int、负计数均报 ProtocolError。
- Python u64/i64/u32 分别执行真实 wire 范围；TypeScript 拒绝不安全整数，不静默舍入。
- Option 序列化为 null 的字段仍要求存在；只有 Rust 明确省略的 derivation/trace/next_after
  允许缺失，缺失映射 None/null。旧 event_time 具有 serde(default)，允许缺失。
- Digest 保留 algorithm/value 两字段，不把未知算法冒充验证成功；SDK 仅校验结构，
  不自行重算证明或授权判定。来源、安全上下文、证明内容由 Rust 数据库负责认证。
- 四类 feedback target 使用 tagged union，调用者可按 target_type/type discriminator 安全缩窄。
- 解析不再次编码整个响应、不深复制 content，不额外请求、重试、自动翻页或下载模型；
  时间复杂度 O(响应字段/条目数)，仍受既有响应字节硬上限。每文件低于3000行。

## 验证设计

1. Rust golden round-trip，证明 fixture 与当前 wire 字段和变体一致。
2. 两 SDK 完整成功、必需字段删除/错型、嵌套变体、null/缺省、未知字段、整数边界和隐私负例；
   所有 helper 的 Python sync/async 与 TS 接线逐项验证，同时保留 transport/幂等负路径。
3. lint/严格类型/全 SDK 单元合同、GraphRAG 回归；wheel/sdist/npm 可复现打包和安装冒烟。
4. 当前源码真实服务 Memory/feedback/consolidation/TTL 功能 E2E；若使用 tmpfs 只证明功能，
   不记作 production profile、HDD、故障耐久、真实模型或性能验收。
5. 固定 Rust/GCC 工具链、全 workspace Clippy、ARM64 交叉及架构/文档门禁。交叉不是原生。

设计时持久卷 available=0，未经授权不清理缓存。允许独立 tmpfs 放编译和功能测试临时数据，
大型构建保持8 GiB保护；持久盘组合与正式模型实验继续等待容量恢复，不改写历史失败。

## 实施进展

设计737e64ac后以75badab1实施；2d358879/44fae97d修正真实服务夹具。Rust wire对拍、
双SDK单元/类型/可复现制品及当前源码dev-profile持久ext4服务功能E2E通过，见
[验证记录](../SDK_TYPED_MEMORY_VERIFICATION.md)。初次权限拒绝及两次TTL夹具失败保留。
实施期间持久盘恢复约13 GiB可用空间，本轮未删除共享缓存；恢复后的服务数据已使用持久盘。
原生ARM64、最低运行时、production组合、真实模型及物理介质/性能/安全门禁不据此关闭。
