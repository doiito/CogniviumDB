# 实际构建产物绑定与发布配置验收

日期：2026-10-06。状态：Partial；独立分支，尚未合入主线。
本记录覆盖实现cb05b9a5及15:29 UTC前的验收终态，不把历史通过移记到后续源码。

## 先行设计与实现

ADR-0382先行设计c87b8980，实现cb05b9a5。核对发现验收使用共享CARGO_TARGET_DIR，
但部分SDK/ABI/E2E/benchmark入口写死target/production，存在误用旧二进制或找不到新制品的风险。
新增独立共通Shell入口与有界流式Cargo JSON解析器；先成功构建，再按目标name/kind/profile.test
选择唯一compiler-artifact，不猜目录、不复制或软链接产物、不回退旧路径。
必须收到成功build-finished，且Cargo进程整体退出0；缺少/冲突/坏JSON/超长消息均失败关闭。
在执行前验证实际文件，并将所选二进制或两份FFI库的SHA256写入验收日志。

正常服务使用普通产品features，故障注入测试harness由调用者显式选择all-features，不能混同。
SDK/daemon/MCP E2E、portable backup、两个benchmark、MCP配置门禁及主E2E的两个sourced脚本
已统一；C ABI的动态/静态库、-L和rpath也绑定同一真实目录。门禁增加禁止这些入口重新硬编码目录的检查。
临时数据库/日志仍由原独立测试根管理，绝不将外部target目录用作递归清理目标。
只修改验收工具胶水，数据库/模型Rust源码仍为3dcd1a97；不改60秒/4 GiB、模型、默认缓存或format。

## 工具验证

- 9项解析/管道测试通过：默认/外部/含空格路径、无关目标、重复/冲突、bin/test区分、
  非法路径/坏JSON/行上限、FFI双库，以及Cargo先输出完整产物后退出19时禁止回退。
- 真实离线小Cargo项目通过：默认目录、含空格共享目录、native可执行程序、bin-test、
  integration-test执行及同目录so/a真实产物；无registry依赖，使用原固定工具链。
- 完整gate-tools自测、架构/工具链、正式文档和所改Shell语法检查通过。
  初轮日志target/verification/adr-0382/gate-tools-initial.log；不冒充完整服务E2E已通过。

## production优化固定备份pilot

实现cb05b9a5，初始dirty仅原有:memory:.ses，Rust 1.98.1和原GCC14.2.0。
实际产物由Cargo选择，位于共享target的production/deps/cognivium_soak-ad209ae2e5023dfd，
SHA256为95a972913adde23c2eceabd331da8b99ca2d41e307d75db3ada8ad6baafc7d32。
初次构建3分16秒成功，但可选/usr/bin/time不存在，两臂启动均退出127，未执行测试。
原pilot-stages.log和启动失败日志保留；不安装或伪造RSS采集工具。
独立pilot-recheck目录记录移除可选计时外壳后的复核，使用程序内操作/阶段计时，明确没有RSS证据。

| 同规模操作 | 关闭复用 | 恢复填充后启用复用 |
|---|---|---|
| 固定备份generation构建 | 53.491秒，通过 | 26.441秒，通过 |
| 交付记录 / generation / commit | 256 / 3 / 1496 | 256 / 3 / 1496 |
| source时间 | 53.276515秒 | 26.199088秒 |
| forward时间 / 批次 | 52.605122秒 / 32 | 25.873367秒 / 32 |
| postprocess时间 | 0.619330秒 | 0.293491秒 |
| 构建新增模型输入 / 复用命中 | 256 / 0 | 128 / 128 |
| 父池逻辑峰值 | 3,508,396,069 B | 3,508,848,794 B |

两臂保持head1495/gen2源备份、模型内容/Provider/256条、60秒期限和4 GiB父预算。
启用臂cache child最终903,325 B；128条缓存来自本臂恢复阶段，不是启用全冷场景。
整个测试（含初始化/恢复）分别83.02/55.61秒，不能混同上表generation构建时间。
两项测试各1项通过，顺序链15:18:19 UTC退出0。
原始证据在分支target/verification/adr-0382/pilot-recheck/，包含源码/dirty、产物路径/SHA256、
文件系统、两臂原始日志、阶段终态和timing-boundary.txt。

本轮是单次可行性pilot，不计算P95/P99或稳定加速倍率。
Fixture每臂创建不同bundle_root部署路径，完整运行配置摘要包含该路径，因此不是仅缓存开关
变化的严格配对实验；后续先实现同一验证bundle和逐字段配置差异准入，再进行至少30对AB/BA。
优化测试程序不等于实际panic-abort服务制品，逻辑预留不等于RSS，Virtual Disk不等于物理HDD。
本轮通过不改写ADR-0381的debug关闭臂61.429秒超时，也不授权默认启用缓存。

## 完整组合链终态

target/verification/adr-0382/combined/绑定源码cb05b9a5。
workspace/all-target/all-feature于15:19:53 UTC开始；编译期间可用空间降至约4.5 GiB，
低于设计的8 GiB安全线，主动中止所属执行会话80920，权威返回退出130。
随后检查可用空间约2.1 GiB。没有完整workspace测试通过结果。
原stages.log只保留实际START，不补写虚构成功END；interrupted.txt独立记录中止原因与终态。
已有门禁仅在阶段之间检查容量，没有约束阶段内部编译增长；下一次运行前须补充阶段内监控。
该监控现已由ADR-0383实现并通过专项，见[容量保护验证](CAPACITY_GUARD_VERIFICATION.md)；
完整组合仍未重跑，保护器通过不能覆盖本轮中止。

后续production全目标/特性、五语言SDK/C ABI、MCP合同、真实模型HTTP及SDK/daemon/MCP E2E
均未运行。该链已经停止，既不是运行中，也不是通过；主线75d95455旧完整链不覆盖此组合。
所有日志/部分产物保留，未自动删除共享构建缓存或用户文件。

## 后续验收与生产边界

释放或扩充经授权的构建容量、增加阶段内保护后，重新执行完整组合链并保存独立日志；
不能从中止链推断编译、测试或后续阶段成功。
还须严格配对至少30对AB/BA、明确启用全冷cache场景、原生ARM64/双向互换、
物理HDD/领域质量/RSS/P99、故障与长稳、安全门禁。
未合入主线，不改变默认策略；全产品execution_ready=false。
