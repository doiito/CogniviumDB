# 真实稀疏模型服务进程与HTTP验证

日期：2026-10-06。状态：隔离原生x86-64 test/debug功能专项及相关软件门禁通过；未合入主线，不是完整生产验收。
设计为ADR-0367（`197df4d6`、`17a450c8`、`ee84481b`），实现提交`a6fcb8bd`。
主线`b436d9e2`组合验收与本项独立；本分支结果不能移记为主线完整通过。

## 实现与复用

`tests/sparse_real_model/fixture_config.rs`共用真实模型配置、Observation和Retrieval构造，
Engine原有生命周期断言保留；父配额为单一8 GiB功能fixture常量，CLI由它派生，查询子池512 MiB不变。
`http.rs`只编排公开业务流程，`http_process.rs`隔离子进程、loopback和有界响应读取；全部文件低于3,000行。
HTTP辅助复用现有版本的dev-only客户端依赖；生产库及服务代码没有变化，不增加在线模型下载或生产推理依赖。

子进程清除继承配置，以私有结构化ready日志和精确监听地址证明当前daemon已绑定，再接受HTTP ready。
日志身份错误/端口错误/截断事件的普通单元覆盖不依赖模型；进程在成功时TERM并检查退出，panic时kill/wait。
失败fixture保留完整私有目录及stdout/stderr；响应受4 MiB上限、禁proxy/redirect及绝对请求超时保护。
所有模型资产仍使用ADR-0364固定清单，实际私有副本和本机原生库重新核验；共享target缓存不替换编译源码。

## 已执行证据

日志目录为本分支`target/verification/adr-0367/`，数据根为其`tmp/`，不使用tmpfs或云服务器。
使用Rust 1.98.1、原生GCC `/usr/local/gcc-14.2.0`；ARM64诊断固定使用`/base-devp/rust-builder-linux-musl-14.2.0`。

- `http-first.log`：首次退出101，真实daemon已启动、认证/写入/build/replay已执行，
  但测试错误假设首个generation为1，实际为2；原始现场`.tmpgisnfl`保留。
  代码确认分配规则以空目录基准1再加1。按先行设计改为管理GET前后完整目录逐值相等，
  健康build/replay仅新增一个generation且等于响应身份；未修改生产分配规则或放宽零发布要求。
- `clippy-final.log`：`a6fcb8bd`全workspace/all-target/all-feature strict Clippy通过（59.25秒）。
- `http-recheck.log`：修正后真实HTTP专项1项通过（17.95秒）。
- `real-model-combined.log`：显式脚本顺序执行原Engine专项1项通过（18.80秒）和HTTP专项1项通过（13.17秒）。
  同一源代码，两项均真实执行；不能用普通workspace中的ignored计数代替。
- `readiness-unit.log`：普通ready身份断言1项通过，两项模型专项明确ignored。
- `process-config.log`：all-feature真实soak/daemon配置进程回归7项通过（61.62秒）。
- `arm64-cross.log`：固定GCC全workspace/all-target/all-feature交叉检查通过（2分10秒）；不等于原生ARM64运行。
- `format-final.log`、`architecture-final.log`与`formal-docs-final.log`重检通过，顺序验证链最终退出0。

## 已覆盖的服务流程

真实daemon从带空格路径的CLI配置启动，覆盖无效环境路径；后续原库和恢复库从环境配置启动。
公开Rust SDK验证401、两租户写入/同key重放、strict GraphRAG的精确witness、learned-sparse来源、
generation、snapshot一致水位及零降级；system HTTP验证普通tenant构建403且完整目录不变，
真实build/activate和请求重放、在线增量、状态upsert/delete、替代generation/activate/rollback。
正常停机后执行正式verify（含sparse FullArtifact）、backup、verify-backup；原库重启后验证旧幂等key，
备份经verified seed恢复后重新启动daemon，验证索引/增量/租户隔离和再次FullArtifact。

## 仍开放

这里的真实服务程序由普通`cargo test`构建，是test/debug-profile功能证据，不是production-profile性能结果。
production-profile真实模型HTTP专项、合入后组合验证、原生ARM64执行、双原生互换、中文/领域质量、
native RSS/吞吐/P99、原生调用取消、物理HDD、长稳/故障、第八槽和完整production profile均仍开放。
主线完整workspace已有维护分页过期与副本安装超时失败；本分支通过不能覆盖该失败或ADR-0361重复时延失败。
