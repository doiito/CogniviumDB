# Retention真实生命周期候选打开验证

- 日期：2026-10-08（日志UTC）
- 先行设计：db3cc384，ADR-0401；观测/顺序/布局细化26cd0ee5、52db5720、8a42a62b
- 实现：1b87e2dc；230项专项及严格/交叉门禁通过，已按c97645d6先行计划以0149b599合入a4a34005；新完整组合待验

## 实现与证据边界

Catalog独立open_record验证真实Ready/Active/Retired角色、authority/config/publication
绑定及原activation/retirement水位。Engine共通候选入口完整打开、FullArtifact验证和
连续catch-up使用同一调用方预算及绝对期限，不伪造Active、不安装、不提交Catalog/WAL。
原Active包装及runtime安装继续严格Active；没有新增公开HTTP/SDK/MCP控制入口。

真实四表制品经registry规范options绑定、受治理固定源构建、发布及最终重开；实际
Catalog publish/activate/replace产生各角色。三角色打开后实际查询命中，head/目录/
runtime不变；费用保持到最后provider所有者释放，最终父池归零。坏角色、超额及
过期请求和真实父池压力通过原DeviceIoScopedOperation证明该请求metadata/data为零。
零候选/I/O拒绝保留，不重置已花费账本、提高cap或延长原30秒阶段期限。

## 原失败与本轮源码

原四轮证据均保留于独立分支target/verification/adr-0401/：C4bK7SPf编译错误，
CV0gKrxC缺version及全设备计数夹具错误，7k68CZL4分页91通过/14期限等失败，
MYxH3Hbt新候选1通过/1静态布局拒绝。后两轮失败不能归因单一负载而冒充修复结论。
实际分页程序SHA与原两轮105通过一致；本轮仍用默认并发与原期限，其105项全部通过。
只修正规范options及请求级观测、复用既有有界table_config；生产门槛未改。

本轮checked.bUxTQ3mP受测8a42a62b及归档tracked.patch/untracked.tar，随后原样提交
1b87e2dc；源码SHA、HEAD、命令、Cargo JSON和实际程序SHA在阶段间及提交前复核。
独占target/build-retention-0389.6njPHW、持久ext4 TMPDIR、8 GiB容量保护、jobs2、
Rust1.98.1、GCC14.2.0及原ARM64 musl链不变；不是tmpfs或物理HDD验收。

| 范围 | 结果 |
|---|---|
| Catalog / paged / 跨crate / runtime完整组件 | 37 / 105 / 2 / 12通过 |
| 新真实候选专项 | 2通过，52.06秒 |
| 原Engine/API retention | 31通过，不重复计算新候选 |
| Engine资源 / 制品内存 / provider内存 | 22 / 7 / 4通过 |
| 持久索引 / 幂等 | 7 / 1通过 |
| 全workspace全目标全特性严格Clippy | 05:33:58 UTC退出0 |
| 原工具链ARM64交叉 | 05:36:13 UTC退出0，非原生ARM64 |
| fmt / 3000行架构 / 正式文档 / gate-tools | 全部退出0 |

156项组件与74项不重复Engine/API共230项，无忽略；05:36:45 UTC整链终态0。
上述耗时仅功能测试运行时间，不是数据库P99/SLA或算法加速认证。
实际Engine SHA256为1bc00851252cf99240ad3ac56836ab8e4b1394e58af6ebb69abf5bfaa0824ae5；
paged为66aae87aba3216daaa0a3e510b8ec08a6ae8c86b765d5908e2dd6fcd4922f933。

## 尚未关闭

主线已按先行计划合并，下一步冻结完整软件链重验，不继承230项或旧8a7559d4通过。
完整公开Retention生命周期、强制控制面预算、共享lease/Ready恢复/历史父预算、
verified-prefix复用、有界隔离树，以及真实模型/质量/RSS/P99、重复性能、原生双架构/
互换、物理HDD/断电、独立安全及24h/7d/30d长稳仍开放；execution_ready=false。
