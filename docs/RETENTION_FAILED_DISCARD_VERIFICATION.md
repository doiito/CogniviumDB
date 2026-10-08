# 失败Retention代际耐久废弃验证

- 日期：2026-10-08（日志UTC）
- 先行设计：2bf68cc9 / a00d4b61，ADR-0403；实现4bd4ba0e
- 状态：新增合同/组件及补充门禁通过；旧失败保留，后续6d2fc4ae默认3轮通过；按4147e144计划随本批次合入，新组合L3待验

## 实现及实际覆盖

独立Catalog模块提供1..256个严格有序唯一generation的Failed→Reclaimed全批转换、
复用校验的只读preflight及Retired/Failed两种终态来源校验；只变state/reclaimed_at，
保留failure_code、config、target/watermark和可选制品证明。checked summary一次
revision提交，total/config历史计费保留，只有真实绑定引用字节被扣除；没有物理删除。

独立DiscardFailedRetentionGenerations WAL variant经统一Integration应用，复核原
Failed前置及精确commit，不使用Retired reclaim事件。真实Engine夹具先在commit
guard内幂等检查和prepare，再追加WAL；重复/逆序/缺项/错状态请求零WAL且目录不变。
混合有/无绑定、checkpoint前后tail/reopen、幂等原响应及backup恢复保持原字段和
精确head7。废弃前绑定仍复制，废弃后只排除确切generation，其他binding继续复制；
原源目录仍存在，backup全程commit guard保持，未声称lease或物理回收已经完成。

Catalog6项新增测试包含1/256边界、257/零/重复/逆序/时序拒绝、全批原子和统计
溢出、来源校验及规范wire/未知字段；真实Engine新增3项包含耐久、备份及原响应。
新模块169行，Catalog测试231行，Engine测试286行，未扩大engine.rs。

## 三组独立证据与原失败

证据保留于本独立分支target/verification/adr-0403/，每轮冻结HEAD、完整源码SHA、
tracked patch/新文件归档（若存在）、Cargo JSON/实际程序SHA、命令/日志及真实终态。

| 证据 | 原始结果 |
|---|---|
| checked.8e3E2LiL / a00d4b61加实现patch | 新耐久3通过；Catalog43/paged105/跨crate2/runtime12全部通过；默认Retention32通过/1失败，06:21:33 UTC阶段及runner退出101，后续门禁未执行 |
| supplement.4UcdlCe6 / 实现4bd4ba0e | 原失败用例定向1通过（全用例79.55秒）；新耐久3/Catalog43通过；随后默认Retention仍32通过/1失败，06:28:04 UTC退出101，后续未执行 |
| gates.JXeTQ4HS / 5ddd1194 | 独立补充41项资源/内存/持久索引/幂等通过；严格Clippy、固定ARM64交叉及静态/工具门禁通过，06:38:08 UTC COMPLETE supplemental-gates-only / TERMINAL退出0 |

两轮均失败于原Active fixture tests.rs:710最终publish_and_open：首轮
DEADLINE_EXCEEDED，第二轮IO_OPERATION_DEADLINE。其原10秒构建阶段期限包含固定源
捕获、profile、耗尽预算反例、正常构建发布及最终重开，未修改、重置或删除任何断言。
两轮实际Engine SHA均为38a1f2c90acac2576452ffb570c5f0d7ce68ad02e46faff574c80b17cf5fd9d1；
定向通过不覆盖默认并发失败，也不证明失败归因于某一负载。全用例耗时不是该10秒
阶段的性能成绩。组件重跑和定向诊断不相加增加完成项，补充链不称完整专项成功。

补充41项为资源22、制品内存7、provider内存4、持久索引7、幂等1，无忽略；
严格Clippy06:37:22、原ARM64交叉06:37:56、gate-tools06:38:07 UTC退出0。
提交前补充源码/实际程序SHA复核通过。Rust1.98.1、GCC14.2.0、原musl链、jobs2、
独占target/build-retention-0389.6njPHW、持久ext4 TMPDIR和8 GiB容量保护未改变。
ARM64交叉不代表原生ARM64，ext4 Virtual Disk不代表物理HDD。

## 未关闭与下一步

后续ADR-0404先设计再实施真实账本阶段记录器，ecb01b5b全部专项于07:46:19 UTC
退出0，见[阶段验证](RETENTION_BUILD_PHASE_VERIFICATION.md)：默认Retention37项
包含新增4个观察测试，新废弃3及完整组件/41项资源回归、严格/交叉/工具通过。
没有放宽原10秒期限或cap；通过属于新源码，不改写上述旧两轮失败，也不能由
本轮通过证明旧失败根因已修复。后续cpu.7vtP1fjB同一debug程序默认3轮均37通过/
1忽略，production CPU30对显式通过，07:58:16 UTC终态0；不是根因修复或性能认证。

阶段记录已完成原期限、默认重复及CPU开销验证；下一步先计划合入及完整新组合验收；
主线ff9cc1b8当前整链不含本实现，其主库524通过/5忽略不移记分支。未把本实现开放
为HTTP/SDK/MCP或production-complete；完整公开生命周期、控制面强制预算、shared
lease/Ready恢复/历史父预算/verified-prefix、有界隔离树仍开放。真实模型/质量/
RSS/P99、重复性能、原生双架构/互换、物理HDD/断电、独立安全与24h/7d/30d长稳
保持硬门禁；原始方案全部特性目标不变，execution_ready=false。
