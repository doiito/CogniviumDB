# 离线稀疏推理运行时配置

ADR-0363实现共用Rust配置入口并通过隔离软件门禁，尚未合入主线；配置入口可用不等于真实模型、质量、RSS或完整生产级验收完成。
具体证据与边界见[配置验证记录](SPARSE_RUNTIME_CONFIGURATION_VERIFICATION.md)。

## 部署准备

使用受控、离线发布的模型bundle与本机架构对应的原生推理库。模型文件角色、tokenizer、词表、
推理限制和ONNX合同必须与bundle中的完整pipeline身份匹配；运行时配置中的Provider模型身份必须与bundle相同。
原生库使用独立的BLAKE3身份和文件大小上限，不进入跨架构可移植的模型pipeline身份。
不自动下载模型、不联网推理、不使用Python运行时，也不会自动重签或修复不一致的模型摘要。

启用稀疏推理前必须在启动进程的环境中设置`ORT_DISABLE_TELEMETRY=1`。适配器在打开/加载原生库前拒绝
缺失或非规范值，错误代码`SPARSE_NATIVE_PRIVACY`；环境API还会显式关闭遥测。仅API关闭不等于原生后端
初始化前的完整关闭，因此两个条件都必需。官方systemd单元和真实模型验收脚本已提供该设置。
嵌入库调用方也须在启动宿主前设置，不能从多线程Rust进程中临时修改环境；运行期间保持不变。

完整字段示例为[learned-sparse.json](../examples/config/learned-sparse.json)。这是可解析的schema示例，
其中模型/原生库摘要全部是占位值，revision和路径也必须替换；原文件不是可直接执行的模型配置。
示例资源值仅用于展示合同，不是经过真实模型RSS和目标介质测量后的容量推荐。

配置文件必须是绝对UTF-8路径，路径不超过4,096字节，JSON不超过256 KiB；文件及全部父目录不得是符号链接。
拒绝空文件、目录、FIFO、设备、读到一半发生变化的文件、未知/重复字段、缺失必填字段、错误类型和旧schema。
由专用服务用户管理配置，发布后保持不可变；内容不含服务凭证，API认证仍由独立secret配置提供。

## 服务与维护命令

所有打开Database的daemon命令共用`--learned-sparse-config`，也可设置环境变量：

```sh
export ORT_DISABLE_TELEMETRY=1
export COGNIVIUM_LEARNED_SPARSE_CONFIG=/etc/cognivium/learned-sparse.json
cogniviumd serve --data-dir /var/lib/cognivium/database
cogniviumd verify --data-dir /var/lib/cognivium/database
cogniviumd checkpoint --data-dir /var/lib/cognivium/database
cogniviumd backup --data-dir /var/lib/cognivium/database --output /var/lib/cognivium/backups/one
```

启动前须另外配置API认证。CLI显式路径优先于环境变量；`checkpoint-range`同样接入该入口。
不打开数据库的`verify-backup`和`replica-seed`不加载推理配置。
维护、重启和恢复库重开应传递同一配置，不要让维护进程因缺少环境变量而静默变为disabled。
未配置时默认为disabled，配置文件和模型均不发生I/O。

`provider`是强类型分页稀疏Provider配置对象，不是JSON字节数组；内部统一转换为规范Provider配置字节。
静态资源验证在应用daemon的父预算后进行：推理/查询/构建/增量/追平子预算必须符合既有父资源合同。
还会使用Provider共通计划验证最小非空查询可装入查询子池。单extent的posting解码上限与索引总posting上限不同；
示例把单extent限制为32 MiB/100,000 posting，保持512 MiB查询子池和1,000万总posting上限。
最小准入不保证并发、任意候选数或全量scrub均可用，实际操作仍须逐次获得父子预算。
静态配置错误在开库前拒绝；实际模型和原生库验证属于Database启动过程，不能将其描述为创建目录前的零副作用检查。
错误只报告稳定代码与安全行列，不回显配置正文、字段值或模型路径；Debug也脱敏。

库调用方可使用`cogniviumdb::config::LearnedSparseConfigDocument::load(path, &config.resources)`，
然后把`document.runtime().clone()`设置为`DatabaseConfig.learned_sparse`。
文档快照不可变，克隆共享已验证配置、规范JSON与摘要；显式`canonical_json()`导出包含部署路径，按配置文件管理。

## 长稳计划与配置漂移

### 可选文档投影复用

`runtime.document_reuse`省略时关闭，也可显式配置
`{"maximum_entries":0,"memory_hard_bytes":0}`。启用示例为
`{"maximum_entries":4096,"memory_hard_bytes":67108864}`，此值只是验收实验臂，
不是经过目标主机RSS/P99测量的默认建议；部署样例仍不启用。
两个限制必须同时为零或正数，容量还必须符合共享父池的子域限制。

仅允许显式声明可复用的离线Document生产者；Query仍执行模型。复用实例绑定完整
model/pipeline/limits，摘要命中后仍比对完整输入文本。返回完整原始usage，不能将命中
视为新模型调用；工作额度、绝对期限、tenant权威过滤和提交水位均照常校验。
LRU容量与驻留内存均有硬上限，和模型/索引共用同一父池；没有可驱逐容量时仍返回已计算值，
不额外调用模型。无持久缓存，重启为空，首次冷输入与驱逐后仍须实际推理。

`learned_sparse_inference.document_reuse`报告有效文档命中/未命中、摘要碰撞、内部错误及
共通cache容量/LRU计数；后者包含插入内部查找，不能当作业务命中率。指标无文本、向量或摘要key。
启用或调整此配置改变完整运行摘要；新的显式关闭默认字段也进入本源码规范配置，不沿用旧计划摘要。
对照试验必须建立独立计划，不能改写旧PLAN或声称两臂完整配置摘要相同。

### 不可变计划

`cognivium-soak init/run/worker/report`接收相同选项和环境变量。init只冻结静态配置身份，不加载模型；
run将配置路径作为单独argv传给worker，不依赖被清除的worker环境，也不在argv中传递整个JSON。
启用稀疏配置时，supervisor先验证上述隐私环境，再自动把该变量名加入worker的显式继承allowlist；
不继承其他未授权变量。直接执行worker仍须在启动前设置该变量。
恢复库重开复用同一运行时配置。inspect只读控制证据，不需要模型配置，即使该环境变量失效仍可检查历史计划。

运行摘要绑定完整规范配置，包括模型身份、部署路径、原生库摘要、线程/session和全部资源限制。
仅更改JSON空白、成员顺序或配置文件自身位置不会改变摘要；修改模型、模型路径、原生库或资源限制会改变摘要。
禁用与启用有不同身份。supervisor在写锁内、任何恢复/请求发布之前检查实际不可变计划；
report也在同一写锁内、pending恢复/FINAL发布之前检查，拒绝不能清理损坏accelerator或待恢复报告。
worker在读取请求和打开Database前检查，避免从旧计划沿用新模型的证据。

配置加载发生在控制写锁外，锁内只验证已冻结的强类型快照，不读取模型或配置文件。
运行期间若替换配置，下一次入口/worker必须重新准入；不要原地修改PLAN来绕过不匹配错误，应使用新control目录初始化新实验。

| 身份/格式 | 当前版本 | 含义 |
| --- | --- | --- |
| 用户运行配置JSON | schema 1 | 本文的部署配置合同 |
| 离线模型bundle | schema 2 | 完整推理pipeline与模型文件合同 |
| 分页稀疏artifact/meta | 1.1 | 稀疏索引持久制品 |
| 分页dense向量 | 1.3 | 独立的向量六文件格式，不由本项改变 |
| 长稳运行配置摘要 | v2 | 包含None/Some及共用配置摘要的计划绑定 |

开发期只执行当前运行摘要合同；旧v1计划不得自动恢复执行或原地改写，只读inspect仍保留。
本项不启用未完成的Production Complete profile，也不把配置合同测试算作真实SPLADE推理、
第八槽轮转、领域质量、物理HDD、原生ARM64或24h/7d/30d认证。
