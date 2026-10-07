# ADR-0393：Retention 登记配置的静态绑定

- 状态：Accepted / design only
- 日期：2026-10-07
- 基线：b33c907b；ADR-0391 第二步的登记前置合同，ADR-0387 公开生命周期仍待完成

## 1. 目标与边界

固定逻辑源与打开工厂已有实际实现，但登记仍需测试手工拼接四表 generation/head、config
摘要和 descriptor。先交付对象安全的静态绑定入口，为后续统一 build 工厂提供不可变登记
身份；不把本步骤称为 build/publish 或公开控制面完成，不提供空成功的 build 方法。

将现有 RetentionOpenFactory/PagedRetentionOpenFactory 命名扩展为 GenerationFactory/
PagedRetentionFactory，直接更新所有内部调用，不为未发布 API 新增旧名兼容层。登记与
打开仍使用同一个最多 64 项、重复拒绝、冻结排序的注册表，没有第二份 ID/config 真相。

## 2. 算法中立合同

RetentionBindRequest 借用 provider/options，包含服务器分配的非零 generation/base_seq、
delta 限制和一个绝对 deadline。不接受源对象、路径或 ArtifactStore，工厂绑定不得执行 I/O。
未知 provider、零身份、空/超 64 KiB options、无效 delta 和过期在 adapter 调用前拒绝。

调用 adapter 前从同一父池预留 2×64 KiB 加固定元数据上界；adapter 返回 descriptor 与
规范 config。复核 ID/generation/格式/完整能力/config 长度和摘要，并以同一注册表的
prepare_open 验证原生 config/base/内存合同，不能只相信 descriptor 的外观。该额外准备
对象有自己的真实收费，返回前释放；不把瞬时内存 probe 当后续构建的保留承诺。

复核 adapter 父池身份和 deadline 后返回非 Clone、私有字段的 BoundRetentionConfiguration，
以借用 getter 暴露 descriptor/config/base，内存收费随对象最后所有权释放。Debug 不输出
options/config 内容。未来 WAL/Catalog 复制仍须另有历史所有权预算，本对象不代替它。

## 3. 分页选项与身份派生

新增 deny-unknown-fields、version=1 的 PagedRetentionOptions，只有 data/tree/locator
布局及 query/verification 限制，不含 table、generation、base_seq、delta_seq、descriptor、
路径或 digest。嵌套对象也拒绝未知字段，重复字段由 typed serde 拒绝，未知版本失败。
version 必填，其余提供有界默认值，最小输入为 {"version":1}；显式覆盖仍走原结构验证。

四表 config 统一从布局选项和服务器身份构造，verification.generation 复用同一值。
codec 采用已有 PageCodecKey 和 runtime registry，不新增写死的 codec 字符串分派；未知
codec 在静态 open-plan 检查中拒绝。重用原 canonical config wire 和 golden，不改格式。
等价 options 的字段顺序/空白/显式默认得到相同配置摘要；generation/head 改变则身份改变。

默认布局采用 64 KiB 目标页、有界页记录数、树节点/外排 locator；查询合并页数和返回数
独立有界。声明的文件/记录上限不是磁盘预留或性能承诺；build 阶段仍须按源 shape 冻结
精确内存、scratch/final、设备容量和累计 I/O 计划。登记不冒充整条构建准入。

## 4. 验证与推进

中立 probe 覆盖前置拒绝不调用 factory、返回 ID/generation/config/digest/能力/格式/base
漂移、失效 deadline/父池、内存不足及失败/最后 owner 释放。现有打开失败矩阵保持。
真实分页 adapter 经 registry bind→prepare_open 对拍：最小与显式默认/乱序语义等价，
四表/verification 身份一致，未知/重复/身份注入/越界/codec/版本拒绝，原配置 golden 不变。
原 Engine 完整 Retention 与资源专项、严格 Clippy、ARM64 交叉和静态门禁全部重跑。

后续仍完成固定源 profile→统一 build plan→workspace producer→收据归一化→最终 range
重开 FullArtifact→Ready 前恢复，随后接公开 register/build、共享 lease、HTTP/SDK/MCP。
主线完整软件链独立冻结，本分支独立 target，固定工具链、持久盘和 8 GiB 容量线不变。
