# ADR-0267：修复语义认证请求级资源封套

- 状态：Implemented；本地功能与资源负例通过，原生ARM64外部门禁待取得
- 日期：2026-09-23
- 关联：ADR-0238、0243、0245、0246、0260、0266

## 1. 问题与范围

ADR-0266使当前代能够独立执行真实repair语义证明，并以进程系统调用和目录树对拍证明成功及失败路径零写。
语义收据已经绑定Engine候选打开、provider、query oracle和authority proof的内存、读字节、metadata与耗时；但认证入口在
进入语义验证前还会取得共享root租约、验证受管root布局、解析CURRENT、打开Manifest及验证generation完整性，返回前还会
重读CURRENT。这一段使用相同设备治理域，却尚未形成请求级、可封印的I/O收据；operation父内存的合计峰值也没有进入
公开回执。

本决策只收口`certify_managed_replica_repair_semantics`这一只读运维请求。它不把包含网络来源、workspace和publication
写入的完整repair冒充已取得全链路资源收据，也不把设备identity resolver、内核page cache、普通堆、TLS/socket buffer
或leaf-device物理I/O计入软件收据。

## 2. 模块和合同

实现继续放在独立`engine::replication::repair_certification`组合层，不向Engine核心或generation store复制算法：

1. 请求新增显式`generation_io_limits`，在任何受管root读取前验证为非零；
2. operation父内存除既有generation完整性和semantic阶段上限外，必须再覆盖一个固定大小的I/O observer；
3. 从root设备域派生只读operation observer，并把观察后的governor传给verification reader；
4. CURRENT、Manifest、generation内容认证和返回前CURRENT重读全部经过该observer；任何写或未分类data I/O失败关闭；
5. 真实Engine semantic verifier继续使用独立、profile绑定的只读observer。两份收据不得混合后丢失阶段身份；
6. verification reader及所有I/O permit释放后才能封印generation收据；semantic预付费内存和observer释放后，operation父池
   当前使用量必须归零；
7. 成功回执保存generation I/O硬上限、完整`DeviceIoOperationReceipt`、operation父内存limit/peak，以及checked求和的
   两阶段backend read与metadata总量。任一加法溢出、未结算permit、失败/取消I/O或内存未释放均不返回成功回执。

公开回执的资源子结构使用独立格式版本，后续可增加resolver、网络和leaf-device层而不改变语义证明身份。

## 3. 内存与I/O所有权

```text
operation retained-memory root
├── generation integrity child
├── generation read-only observer reservation
└── semantic prepaid child
    ├── Engine/database children
    └── semantic read-only observer reservation
```

父池peak包含同时存活的generation验证状态、外层observer和全额预付semantic能力。它是请求级保守准入峰值；
`semantic_receipt.resident_bytes`仍是语义调用内部峰值，不能与父池peak相加。generation收据与semantic收据分别封印，
aggregate字段只对同量纲backend read和metadata做checked求和。

## 4. 失败与测试门禁

- generation read上限或metadata上限少一必须在对应设备准入前失败，候选树逐字节不变；
- observer发现write/unclassified、失败、取消或未结算操作时不得签发成功回执；
- operation父内存少一个observer固定额度必须在root I/O前拒绝；
- 连续两次认证的身份摘要保持一致，资源计数允许受缓存和平台影响而变化；
- x86-64/ARM64 native CI运行相同全量测试和ADR-0266零写脚本；外部runner未实际启动不得记录为通过；
- 正式源码继续执行单文件不超过3,000行、strict Clippy、默认/全特性编译及production构建门禁。

## 5. 开放边界

- `DatabaseRuntime::acquire_existing_directory`执行的设备identity解析先于可取得的设备governor，仍属于明确的bootstrap
  resolver缺口；
- ADR-0268已组合完整repair的本地planning、workspace、publication、audit及extent逻辑传输回执；来源Manifest
  wire、socket/TLS、resolver与普通堆仍须后续传输/运行时收据覆盖；
- 普通堆/RSS、内核缓存、TLS/socket、物理leaf I/O、真实HDD长稳和当前提交ARM64真机结果继续保持开放。

## 6. 实现与验证证据

- 认证请求新增显式generation I/O限制；CLI提供两个非零覆盖参数并保留数据库派生默认值；
- CURRENT选择、Manifest、generation完整性与返回前CURRENT重读均使用同一只读observer，封印后拒绝任何
  write、unclassified、失败、取消、未结算或计数不守恒；
- 公开资源子回执包含generation完整`DeviceIoOperationReceipt`、两阶段checked汇总及operation父内存
  limit/peak；成功前父池当前使用量必须归零；
- 真实backup→seed测试覆盖连续两次成功、data上限少1、metadata上限少1和父内存少一个observer固定额度，
  所有失败路径保持副本目录树不变；
- ADR-0266进程门禁继续对正式CLI输出资源子回执并执行全线程零写审计；本地ptrace受限时仅采用已记录的
  原生x86-64 ext4结果。当前GitHub Actions因账户付款/额度限制未分配任何runner，不能把未启动job记录为
  x86-64或ARM64通过。
