# ADR-0362：learned-sparse完整推理配置身份

日期：2026-10-05；验证更新2026-10-06。状态：Implemented in isolated branch；尚未合入主线。
实现`fcbbf6fa`，当前证据与开放门禁见[完整稀疏推理管线身份验证](../SPARSE_PIPELINE_IDENTITY_VERIFICATION.md)。
关联：ADR-0279、0282～0286、0291、0293、0352。

## 已确认缺口与实施顺序

主线`SparseModelIdentity`只绑定Model、Tokenizer、Vocabulary三份文件摘要、revision、词表大小及输出变换。
离线Rust适配器实际还读取ModelConfig、SpecialTokens、TokenizerConfig，并用manifest的`maximum_tokens`
设置截断长度。现有bundle验证逐文件校验摘要，但未把后三个角色和推理合同加入索引使用的模型身份。
因此修改这些配置并更新其文件声明，可以仍然保持旧模型身份；Engine仅比较该身份，不能识别完整推理配置漂移。
这是读取代码确定的身份约束缺口，不等于已取得真实模型损坏案例或质量下降测量。

完整第八槽接入必须先补齐此合同，然后提供daemon/soak共用的离线runtime配置入口，再实现第八槽真实模型
轮转、四通道查询oracle、恢复与资源证据。不能只在soak里额外hash而让普通Engine仍接受漂移。
当前主线production构建保持源码冻结，本项在独立工作树推进；合并后重新执行组合门禁。

## 身份合同

1. `index-api::sparse::SparseModelIdentity`增加必填`pipeline_digest: Digest`，只接受规范小写BLAKE3。
   不提供serde默认、空值替代或旧身份兼容分支。所有embedding/query/config/artifact继续复用该完整类型的
   精确相等比较，因此旧/新pipeline不能混入同一代际、delta或查询。
2. `learned-sparse-model::pipeline`拥有规范摘要算法；bundle manifest schema只接受2。
   `validate`必须先检查有界结构与各role摘要对应，再重算pipeline并精确比较，之后才允许读取模型文件。
3. 摘要使用固定domain/version、显式stable enum tag、小端定宽整数、带长度字符串和规范digest字节。
   不使用Rust内存布局、`usize`、Debug、平台endianness或整个JSON文本作为authority。
4. 摘要覆盖provider id、模型format、revision、三份主摘要、词表大小、输出变换、全部四项inference limits、
   全部ONNX tensor/opset合同，以及所有声明文件的role、字节数和内容摘要。文件以固定role tag顺序处理，
   数量有上限，重复role仍拒绝。Model/Tokenizer/Vocabulary三角色必需；其他角色由具体适配器要求，
   通用bundle仍可服务不需要六角色的producer，不复制适配器特例。
5. 摘要不包括自身、bundle目录、文件名、JSON排版或files数组输入顺序。相同role内容仅重排/搬迁/重命名不会
   创建新模型语义；安全文件名校验、文件身份固定和实际内容重验仍必须执行。
6. 原生库digest、CPU架构、session数量、线程数及I/O/内存准入属于运行环境身份，不加入可移植pipeline摘要。
   它们仍由runtime配置和认证报告绑定，不能阻止同一合法索引在x86-64/ARM64互读，也不能据此宣称跨原生库
   输出天然逐bit一致。模型`format`仍是producer定义的模型语义版本，不与索引artifact format混用。

## 构造、格式与模块边界

- 提供显式`with_pipeline_digest`构造辅助函数：仅用于创建/重新封装manifest，在有界形状检查后填入计算值。
  读取已有manifest绝不自动修复摘要；`validate`只验证、不改写。构造辅助函数不会读写磁盘或信任外部声明为
  已验证的模型内容；随后仍需`open_verified_bundle`逐文件验证。
- `pipeline.rs`只处理有界元数据，O(文件角色数)，不增加对模型大文件的重复扫描。规范编码与其mutation/golden
  测试分文件，保持每文件小于3,000行；若manifest职责增长则独立提取其结构/校验。
- 分页sparse Provider descriptor与meta的当前格式统一为1.1，导出单一只读常量，writer、reader和调用方复用。
  terms/postings/documents二进制布局不变；旧1.0 sparse配置/meta因缺少完整身份或版本不符而明确拒绝。
  开发期只有最新reader/writer，不增加迁移或兼容层。分页dense vector的1.3和数据库根物理格式不变。
- Engine在原有启动前验证位置比较包含pipeline的完整身份，启动、build、apply、query、restart、rollback及
  artifact恢复沿用统一合同；不另存第二个可漂移的pipeline身份。
- 检查新增Digest字符串对resident/query/build内存公式的影响：已有保守上界必须明确覆盖，否则先调整准入，
  不把新增身份的heap成本当作零。配置和meta字节上限继续限制序列化大小。

## 验证设计

1. 修复前用有界fixture复现：更改辅助配置声明或maximum_tokens仍通过manifest验证且身份不变。
   fixture只证明绑定逻辑，不能冒充实际模型推理。
2. 修复后逐项变异六角色内容/大小、四项limits、tensor名/可选输入/opset、基础身份字段；不重签时拒绝，
   显式重签后新身份必须不同。重复role、缺失必需角色、非法digest/名字、旧schema/缺失pipeline字段拒绝。
3. 独立规范字节oracle和固定golden对拍；files排列、JSON排版、合法重命名/搬迁不改变pipeline；原生架构无关。
   不匹配pipeline在模型文件读取前拒绝，I/O预算不被大文件消耗。
4. resident与paged index验证只更改pipeline字段的query/upsert被拒绝，旧watermark、结果和内存不变；
   artifact中旧format或篡改身份即使重算外围摘要也不能绕过config/model相等校验。External build/reopen/scrub覆盖新格式。
5. Rust适配器和Engine配置测试、相关sparse组件、完整workspace strict Clippy及固定GCC ARM64交叉检查；
   合并后完整workspace、production构建、SDK/ABI及真实进程E2E。每项证据区分isolated与merged。

Engine启动专项使用内容可验证但不执行推理的六角色fixture：分别只改变辅助文件或token限制并重新封装，
旧provider配置必须以完整身份不匹配拒绝，先于缺失原生库错误，父内存账户归零。相同身份的控制用例应进入
原生库文件检查而不被身份检查误拒绝。公开Database入口同时覆盖新目录与已有数据库重开，核对无新authority文件、
已有目录与文件内容不变。动态bundle验证当前位于设备governor与根目录bootstrap之后、FORMAT/WAL恢复之前；
不得把此结果描述为“从不创建根目录”。只有静态配置错误有既有的目录创建前拒绝合同。

真实离线模型、领域质量、物理HDD并发、原生ARM64执行与长稳，以及第八槽runtime入口和完整轮转仍分别开放；
不能用此身份修复代替它们。新增合同和当前完成状态同步到需求追踪表。

## 内存及规范编码细化（实现检查后，修改准入前）

通用ProviderId允许4,096字节；SparseModelIdentity此前未在serde入口复核该上限。分页buffered输入按每文档
固定2,048字节估计身份，因此不能据此断言所有合法identity已被覆盖；原生adapter的output估计又只计SparseEntry数组，
没有逐embedding identity所有权。新增pipeline字段必须同时修正这些既有低估，不提高任何配置硬上限。

- identity验证复核provider ID非空/最大4,096字节，保留revision最大256字节；共用`cloned_memory_bytes`
  返回identity内联结构与全部克隆字符串的payload/通用allocation开销。它计逻辑准入，不冒充RSS或原生allocator实测。
- 原生推理output估计逐batch计入embedding容器、identity克隆和entry分配；分页buffered文档与base/adapter
  retained估计显式计identity，而非依赖2 KiB常量碰巧覆盖。External所用共享open公式随之更新。
- 测试使用最大provider/revision长度、长度少一预算与多batch验证单调性和拒绝；保留现有hard cap及父池释放检查。
- delta预检复用已有staged-memory遍历，在申请staged内存或读取base witness前检查每个upsert的完整身份/形状，
  不增加独立全量遍历；stage阶段不重复校验。base与adapter的实际resident账本也分别计入其identity。
  External emitter完成长度复核后先释放三个配置副本，再构造meta/readback，使四份身份的规划上界对应实际同时存活期。
- 规范摘要中的字符串长度统一为u32小端；digest输入固定为64字节小写BLAKE3十六进制文本，role tag为1～6，
  文件数为u16小端。上述精确字节规则由独立oracle和golden冻结。
