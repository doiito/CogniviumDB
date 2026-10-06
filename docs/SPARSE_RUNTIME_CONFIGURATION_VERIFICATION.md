# 共用离线稀疏运行时配置验证

日期：2026-10-06。状态：隔离软件门禁通过，现随`29004c0a`合入主线；新组合门禁尚待验证，不计作完整生产验收。
分支为`feat/sparse-runtime-config`，实现提交`a50536cf`；设计提交`ff6060f6`及准入顺序细化`e5dc4501`先于对应实现。
本项遵循[ADR-0363](adr/0363-shared-offline-sparse-runtime-configuration.md)，不改变所有技术方案特性完整实现的目标。

## 实现范围

- 共用`config`库模块分离256 KiB有界fd-relative文件读取、schema 1强类型合同和测试；
  绝对UTF-8路径、4 KiB路径上限、各级NOFOLLOW、FIFO非阻塞拒绝、读前后同inode状态复核与错误脱敏。
- 复用Engine、bundle、adapter和Provider原有类型及资源验证；Digest/FormatVersion仅在所选合同严格解码，
  不全局改变其他wire。规范JSON+BLAKE3身份完整绑定配置，Arc快照缓存身份而不重复解析。
- daemon服务及四个Database维护入口共用CLI/env；完成父资源赋值后验证，静态失败不打开数据库。
  soak init/run/worker/report共用配置，worker显式argv转发，恢复库复用；inspect不加载配置。
- runtime摘要v2区分None/Some及配置内容；supervisor在writer锁内恢复前校验，worker在请求/Database前校验。
  report改用同锁内的`publish_final_report_checked`，验证实际PLAN/WORKLOAD后才允许恢复或发布报告。
- 根README、[操作指南](LEARNED_SPARSE_RUNTIME_CONFIGURATION.md)与完整JSON示例说明占位摘要、部署前提、
  配置漂移和版本边界；不引入在线下载、远程模型调用或Python运行时。

## 已执行证据与重检

日志位于本分支`target/verification/adr-0363/`，临时数据位于同目录`tmp`及仓库`target/soak-product-e2e/`。
使用Rust 1.98.1和原生`/usr/local/gcc-14.2.0`；ARM64交叉使用固定musl builder，不替换工具链。

| 门禁 | 当前证据 |
| --- | --- |
| 配置库 | 初轮`config-test.log` 11通过；最终`config-test-final.log` 12通过，含新增10项及既有2项，覆盖非UTF-8/超长路径负例 |
| daemon CLI | `daemon-cli-test.log`：19通过，包括五种开库命令共享配置与父预算拒绝 |
| soak配置/选项/转发 | `soak-config-test.log` 3通过、`soak-options-test.log` 2通过、`soak-forward-test.log` 1通过 |
| 报告准入与控制组件 | 初轮`report-admission-test.log` 2通过；补充sealed/open顺序断言后的完整`certification-test.log` 68通过/2项性能忽略（97.76秒） |
| 初轮进程E2E | `process-test.log`：6通过/1失败，日志保留，见下文；不算最终通过 |
| 修复后进程E2E | `process-test-recheck.log`：全部7项通过（49.10秒），包含完整/截断pending拒绝与正常恢复、真实三窗口及丢失收据重放 |
| Engine稀疏定向 | `engine-sparse-test.log` 21通过（13.12秒），含15项Engine回归及6项配置测试，不重复计作独立项目总数 |
| 六个受影响组件及集成目标 | `components-test.log` 185通过/4项性能忽略；包含common、index API/runtime、模型/推理及分页稀疏的External故障矩阵 |
| 两个完整binary测试 | `binaries-test.log`最终退出0：soak 40通过/1项性能忽略（190.94秒），daemon 19通过；包含七槽轮转与21个提交前缀恢复 |
| 格式/架构/正式文档 | `format-final.log`、`architecture-final.log`、`formal-docs-final.log`通过；源码按模块拆分，所有文件低于3,000行 |
| 全workspace strict Clippy | 初轮`clippy.log`通过；修复后`clippy-final.log`同样通过（含构建锁等待共2分29秒），不沿用旧通过 |
| 固定GCC ARM64交叉 | 修复后`arm64-cross-final.log`通过（含构建锁等待共1分13秒），不等于原生ARM64运行 |

## 首次失败与修复依据

首次进程E2E要求配置漂移在pending报告存在时返回精确配置不匹配错误，实际得到
`SOAK_CONFLICT: soak report publication is pending and fences writers`。
代码确认`open_checked`在锁前及锁内准入前各执行一次report封存检查，遮蔽了不可变配置准入。
这不是已证实的数据改写，但不满足设计中的统一准入顺序；没有把断言改为接受任意错误。

先细化设计，再将流程固定为namespace检查→writer锁→namespace/PLAN/WORKLOAD复核→配置准入→封存检查→恢复。
封存保护仍在任何恢复前执行；匹配/default open仍拒绝sealed或pending报告。
新增断言覆盖完整pending、截断pending、FINAL与pending并存、仅FINAL四种状态，
分别证明拒绝时全部文件/成员/权限不变、锁可重获、匹配配置不能越过封存，以及报告入口正常恢复。
单元中的panic仅验证锁释放与无发布，不是硬件断电证据。

## 保持开放

旧主线产品与门禁脚本基线`aea9abde`的[身份组合验收](IDENTITY_INTEGRATION_VERIFICATION.md)已经通过，
其受测源码未混入本实现。新组合仍须按`SPARSE_REAL_MODEL_INTEGRATION_VERIFICATION.md`执行完整workspace、production、SDK/ABI和daemon/MCP E2E。
schema示例及拒绝测试不执行真实模型；后续ADR-0364～0366已通过原生x86-64真实模型Engine生命周期分支专项，
真实模型HTTP/daemon E2E、领域金标质量、native RSS/吞吐/尾延迟、
learned-sparse第八槽、完整production profile、物理HDD、原生x64/ARM64互换及长期稳定性门禁仍开放。
ADR-0361重复时延失败也不因本项通过而关闭。
