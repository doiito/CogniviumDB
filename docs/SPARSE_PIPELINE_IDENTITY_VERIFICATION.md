# 完整稀疏推理管线身份验证

日期：2026-10-06。范围：ADR-0362完整配置身份、分页sparse格式及逻辑内存准入。
状态：已以`eed603a3`合入主线，组合验收待完成；下列是隔离分支证据，不代表真实模型推理或完整第八槽验收。
分支：`feat/sparse-pipeline-identity`。设计提交`a877e741`，细化`b22c9bbf`、`e59f515c`、`da4f150a`。
实现提交：`fcbbf6fa`。当前组合验证计划与最终结果见[身份组合验收](IDENTITY_INTEGRATION_VERIFICATION.md)。

## 实现边界

- `SparseModelIdentity`的必填`pipeline_digest`贯穿embedding、Provider配置、query、delta及artifact；
  不提供旧字段默认值或自动重签读取路径。serde入口同时复核provider ID长度。
- 共通bundle模块以显式tag、小端定宽字段和长度前缀字符串绑定六类文件角色、四项推理限制、
  ONNX tensor/opset合同与原有模型身份；文件名、目录和JSON排版不进入可移植模型语义身份。
  bundle schema只接受2；一般producer仍可声明三份必要文件，六角色要求属于具体推理适配器。
- 分页sparse descriptor/meta的单一格式常量为1.1；Provider的`preferred_format`、writer、reader、
  reopen与scrub一致使用它。模型自身的producer语义format不等于索引format；dense vector 1.3及根格式不变。
- 共用identity克隆成本用于adapter输出、buffered构建、base/adapter retained及external峰值准入；
  delta在staging分配和base witness读取之前验证完整身份。external三个emitter在meta/readback前释放，
  四份identity峰值公式对应实际同时存活期。这是逻辑所有权预算，不是RSS或原生allocator测量。

## 可复核证据

所有日志位于隔离工作树`target/verification/adr-0362/`。本机Rust 1.98.1，原生GCC固定在
`/usr/local/gcc-14.2.0`；功能测试的`TMPDIR`位于工作树持久目录，不使用tmpfs作为性能证据。

| 检查 | 结果与边界 |
| --- | --- |
| 修复前反例 | `pipeline-before-red.log`：辅助配置或token限制改变后，旧验证仍接受，两项预期拒绝测试失败 |
| 五个sparse组件 | `sparse-components-memory-recheck.log`：113项通过、1项持久盘性能测试显式忽略 |
| Engine启动准入 | `engine-admission.log`：10项通过，含新增3项；执行1.17秒，编译2分46秒 |
| 最终六个组件（含index-runtime） | `components-final.log`：127项通过、1项性能测试显式忽略 |
| Engine完整sparse定向回归 | `engine-sparse-final.log`：15项通过，4.42秒；含projection、batch、准入及关闭模式 |
| delta精确错误与三数据源无读取 | `delta-strict-codes.log`：5项通过；这是前述paged组件5项的强化重检，不重复计数 |
| 全workspace strict Clippy | `workspace-clippy-recheck.log`全检1分00秒；最终生产微调后`clippy-final.log`13.65秒，精确错误测试后`clippy-strict-codes.log`0.26秒，均通过 |
| 架构、工具链与正式文档 | 检查通过；文件长度、依赖方向、安全核心及Rust版本检查未放宽 |
| ARM64交叉 | `arm64-cross.log`通过（1分54秒）；最终生产微调后`arm64-final.log`9.66秒，测试强化后`arm64-strict-codes.log`0.27秒，均通过；不等于原生ARM64运行 |

组件证据包含28种合法形状的语义变异、旧schema/缺失字段/重复角色/非法摘要拒绝、
文件排列/合法重命名/JSON排版不变性，以及独立规范字节oracle。
固定golden为`4e3fed76f9ec9cf6f2feffb997fb916235cd4e3cd2b0c948271519817b8ac76b`。
错误pipeline在模型文件读取前拒绝：只给manifest字节预算并移除model文件，错误仍为身份验证而非I/O或预算错误。

resident与paged组件分别证明仅pipeline不同的query/upsert被拒绝、旧结果/watermark/内存保持；
分页测试要求精确`SPARSE_CONTRACT`而不是任意错误，terms/postings/documents三数据源read_calls全部不变；
零query I/O预算不会把预算错误误算为身份拒绝。buffered输入的身份内存成本每批计算一次，不逐文档重复验证同一身份。
meta身份篡改即使重算外层artifact摘要仍被Provider拒绝。最大4,096字节provider及256字节revision覆盖
内存估计单调性、预算差一字节拒绝、精确预算接受、父池释放；adapter按batch计全部输出身份和容器所有权。

Engine夹具的文件内容可验证，但不是可执行模型，绝不计作推理或质量测试。两种完整重新封装的pipeline漂移
均保持三份主文件身份不变，旧Provider配置仍以精确的身份不匹配错误拒绝，先于故意缺失的原生库错误；
相同pipeline控制用例进入原生库文件检查。父内存用量回到零，模型文件内容不变。
公开Database入口另覆盖新目录与已有一条耐久Resource的数据库重开，拒绝后目录成员与文件字节不变，
已有数据库能正常重开并verify到head 1。动态检查允许bootstrap创建空根目录，且没有系统调用级零写声明；
静态错误的“目录创建前拒绝”属于另一测试合同。

早期夹具编译、descriptor/model format替换和open-memory测试API错误日志保留，均经修正后重检；
它们不计作生产缺陷复现或最终通过证据。忽略的性能项也不计作通过。

## 未完成范围

合并后的完整workspace、
production构建、SDK/ABI和真实进程E2E仍待完成。真实离线模型与原生库加载/推理、领域Recall与中文质量、
物理HDD并发/RSS、x86-64与ARM64双原生、长期稳定性保持开放；不能由上述有界fixture替代。
daemon/soak共用runtime配置入口、第八槽真实模型索引轮转和完整production profile另行设计、实现和验收。
