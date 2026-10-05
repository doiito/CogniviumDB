# ADR-0363：共用离线稀疏运行时配置与计划准入

日期：2026-10-06。状态：Accepted；按先设计后实现交付`a50536cf`，隔离软件门禁通过，合并验收待完成。
证据与开放边界见[配置验证记录](../SPARSE_RUNTIME_CONFIGURATION_VERIFICATION.md)。
关联：ADR-0286、0293、0352、0360、0362。前置完整管线身份已合入主线；主线组合验证期间不修改其受测源码。

## 需求与缺口

Engine已有可选离线Rust推理配置及代际/增量/查询路径，但daemon和长稳命令没有共用的用户配置入口。
第八槽不能只在测试中注入配置；一般Agent服务、运维重开和supervisor/worker必须使用同一强类型合同。
模型pipeline身份是可移植语义身份；原生库、路径、session数量与资源限制属于本次运行身份，二者不得混淆。

## 模块与配置合同

1. 库新增`config`模块，拆分有界普通文件读取、版本化稀疏配置文档与测试；不扩大Engine启动协调器。
   `LearnedSparseConfigDocument`包含唯一schema 1和现有`LearnedSparseRuntimeConfig`，不复制第二套资源限制字段。
   底层bundle/adapter限制复用其原类型的严格serde合同；顶层及嵌套配置拒绝未知字段和重复字段，不增加旧版本读取。
   Digest与FormatVersion提供可复用的显式严格反序列化辅助入口，仅供稀疏身份/原生库配置字段选择；
   不全局改变其他协议的既有宽松Deserialize行为。静态文档在构造时缓存规范bytes与摘要，Arc克隆不重复解析/序列化。
2. 人工编辑的`provider`为完整`PagedSparseConfig`对象，不要求用户编写JSON字节数组。
   专用serde桥接模块负责把它转换为Engine既有的规范`provider_config`字节；序列化也从该强类型对象输出。
   不使用`serde_json::Value`先吞并重复key，不在配置加载时自动修改或重签模型pipeline。
3. 文档最多256 KiB；读取前检查绝对UTF-8路径及4 KiB路径上限，以root目录fd逐级`openat`、NOFOLLOW固定真实路径，
   非阻塞打开末级再检查普通文件，拒绝symlink、目录、FIFO/设备和过大文件。读取最多上限加一字节，复核文件shape与
   同inode元数据变更，拒绝边读边改；不写文件、不读取模型、不加载原生库、不访问网络或隐式cache。
4. 文档parse使用固定schema、原有静态资源一致性验证及既有JSON深度上限；错误只报告稳定代码与安全行列，不回显路径、
   JSON内容、未知字段文本或原始provider bytes。Debug同样脱敏。只读结构保持解析后的固定配置快照。
5. 运行身份采用domain-separated BLAKE3，对严格typed序列化产生的规范JSON计算；包括实际bundle/native库路径及
   digest、所有资源限制与完整Provider配置，排除配置文件自身的文件名、JSON空白及成员输入顺序。
   同语义文档搬迁不改变身份；模型/库/限制改变必须改变身份。x64/ARM64的语义pipeline相同，原生运行配置可不同。
6. `src/bin/shared/learned_sparse_options.rs`只拥有CLI参数和调用库的桥接：统一`--learned-sparse-config`及
   `COGNIVIUM_LEARNED_SPARSE_CONFIG`，默认为None且零配置文件/模型I/O。daemon的serve及所有打开Database的
   maintenance命令使用同一入口，应用完父资源设置后验证；不得让维护重开静默省略已配置runtime。

## 长稳绑定与拒绝顺序

- init/run/worker/report共用参数；inspect仍只读既有控制证据，不需要模型配置。supervisor把显式配置路径作为固定argv
  传递给worker，不依赖清除后的环境，也不把整个JSON放进argv或日志。每次进程入口读取一次有界配置快照。
- `RuntimeConfig`持有可选文档，生成Database/恢复库配置时复用同一typed快照；规范运行摘要改为v2，加入明确的None/Some
  标志及Some文档摘要。新旧计划不兼容执行，不能原地改写旧PLAN或把缺少配置回退成disabled；旧只读inspect仍可用。
- supervisor在打开控制目录前加载配置文件；锁内`open_checked`仅做无I/O的格式、配置摘要比较，在pending恢复、
  accelerator清理和worker请求发布之前拒绝漂移。worker在打开Database/原生runtime之前做同一计划绑定检查。
  实际E2E发现原`open_checked`在准入前两次检查report封存状态，导致pending报告遮蔽配置漂移。
  顺序细化为namespace检查→取得既有writer锁→复核namespace/PLAN/WORKLOAD→纯身份准入→封存检查→恢复；
  删除锁外的重复封存读取，但不删除封存保护，matching/default open仍在任何恢复写入前拒绝sealed/pending。
- report新增共通`publish_final_report_checked`入口：锁内读取实际PLAN/WORKLOAD后、任何report恢复/发布之前调用
  只读准入。原API复用该内部流程；产品report使用固定配置快照验证，避免无锁inspect结果与实际发布对象之间的检查分离。
- 默认core Smoke不因此升级，Production Complete的`execution_ready=false`保持，直到第八槽及全部其余操作真正实现。
  本项提供真实runtime入口，不把“能解析配置”计作已完成真实模型推理或完整profile认证。
  本项进一步澄清ADR-0360的历史report表述：读取已有报告/inspect是只读，report命令可能恢复、封存和清理文件，
  因而必须通过当前运行身份准入；旧v1计划只能只读检查，不复用新入口发布新的验收证明。

## 验证与使用文档

1. schema/未知及重复字段、缺字段、错误数字类型、非规范provider、超限JSON/路径、symlink父目录/末级、非普通文件、
   边读边改、错误父资源上限、敏感内容脱敏、disabled无I/O；有界reader的变更拒绝以确定性内核测试覆盖，不靠竞态运气。
2. 同typed配置的空白/成员顺序/配置文件搬迁保持摘要；逐项runtime变更、模型pipeline、native digest及Some/None改变摘要。
   配置与原Engine逐字段相等，配置构造不能重签pipeline；原有sparse相关测试继续通过。
3. daemon CLI/env、maintenance和soak参数转发；真实命令的非法配置必须在数据库/控制发布前拒绝。
   计划配置漂移在损坏accelerator或待恢复report存在时仍先拒绝，目录成员/文件内容保持、writer锁释放；匹配后恢复正常。
4. 新报告checked入口错误/panic与匹配路径、当前init/run/report/inspect Smoke及故障回归；全部受测数据位于持久目录。
5. 提供独立操作文档与可自动解析的完整schema示例，明确需要与经过验证的模型bundle和本架构原生库匹配；
   不把占位摘要或测试字节当作可执行模型。不增加在线下载、远程推理或Python运行时。
6. 隔离组件、Engine/CLI及真实进程测试、全workspace strict Clippy、架构/正式文档和固定GCC ARM64交叉检查；
   合并后完整workspace、production、SDK/ABI/E2E。每文件保持3,000行以内。

真实模型全生命周期E2E、领域金标质量、推理RSS、物理HDD和双原生长期性能，以及第八槽索引轮转仍是后续必需工作，
不因本项配置入口通过而关闭，也不缩小所有方案特性完整实现的目标。
