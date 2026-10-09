# 后台隔离清理专项验证（ADR-0424）

- 日期：2026-10-09；下表日志时间为 2026-10-08 UTC。
- 分支：`feat/retention-runtime-spi`；最终生产改动 `252e5069`。
- 设计：`3d1a58ff`；实现：`d5bf6596`，后续纠正见下表。
- 范围：新后台 SPI、Local 单遍分批、Engine coordinator、daemon CLI/实际维护 worker。
- 结论：21 项新增及 59 项受影响用例分别取得有效结果，共 80 项唯一覆盖。
  这是分阶段专项，不是同一 HEAD 的全产品 L3，不覆盖生产 profile 或 N。

## 实际终态及纠正

所有证据根在该 worktree 的 `target/verification/`。runner 保留 source/HEAD、
实际命令、Cargo JSON 程序绑定、inventory、日志和 SHA；失败日志不删除。

| 证据根（`adr-0424.` 前缀） | 候选 | 实际终态 | 结果与后续影响 |
|---|---|---|---|
| `background-cycle.MpTbdW5G` | `145fdacf` | 19:34:50 / 101 | generation protection 实际为 Arc，编译未通过；`e3604da2` 修正；测试未执行 |
| `type-completion.tFsKnNrS` | `e3604da2` | 19:36:23 / 101 | coordinator 模块可见性编译失败；`f070b805` 限于 engine 修正；测试未执行 |
| `visibility-completion.9oGbHiIR` | `f070b805` | 19:39:00 / 101 | CLI 引用了未声明 error 依赖；`0c74f6b3` 改用已有 StableError，不新增依赖 |
| `cli-completion.K77m6qdZ` | `0c74f6b3` | 19:44:46 / 101 | 构建和 inventory 成功；Local 8 项中 7 通过、1 个 pending 夹具失败；之后阶段未执行 |
| `fixture-completion.0zUDUNg2` | `55a344ad` | 19:47:53 / 101 | 仅明确预取测试 pending 批次；原失败 1、API 1、Engine 7 通过；CLI 2 因 flattened enabled 身份冲突失败 |
| `cli-identity-completion.XwHCb3sm` | `252e5069` | 19:52:59 / 101 | 明确命名全部 purge arg id；CLI 新 2/原 19、Local/Engine 消费者 40 通过；strict/static/cross 通过；实际 E2E 1 通过、2 因 loopback bind EPERM 失败 |
| `loopback-completion.P4djy5nd` | `252e5069` | 23:34:10 / 0 | 批准本机 loopback 后只补原受限 2 项实际 daemon E2E，2 通过；未重复已通过非法配置项 |

早期 handle 61625 在工具会话恢复后已不存在；实际日志确认 terminal 101，
没有因观察超时重启。最后 handle 41971 实际 terminal 0。授权等待与测试执行
分开；最后两项执行 3.68 秒，不能将等待授权的时长记为测试运行耗时。

## 覆盖清单

| 新增合同 | 有效覆盖 |
|---|---|
| Local background | 8：多批单遍、work 1/7/64、busy 延后及下周期、late root 错误耐久前缀、部分删除计划保留、原父内存与作用域拒绝等 |
| API optional capability | 1：默认明确 unsupported、不静默回退 |
| Engine coordinator | 7：配置边界、FS 前拒绝、disabled 零操作、空 rebuild 接线、grace/cooldown/指标、权限/只读/busy、故障及 poison 收据 |
| daemon CLI | 2：显式布尔/默认策略、全部边界及 flatten 合同 |
| 实际 daemon E2E | 3：非法 env 前置拒绝；HTTP 权限/默认一年 grace/重启策略；实际 worker busy 延后及释放后的下一周期清理 |

受影响 59 项：borrowed 12、owned 8、只读 1、age 7、tree 4、进程父测试 1、
Engine durable debt 5、公开回收/维护消费者 2、daemon 既有 CLI 19。
进程父用例内含 9 场实际 Exit/TERM/KILL，不再作为额外 9 项加总；child ignored
不记作通过。新用例与相关用例计数无重复。

原 Local 8 项执行 145.16 秒（7 通过/1 失败），包含 32/2048 目录的真实持久
创建、删除及 sync，不缩小样本。`55a344ad` 只修夹具，补测原失败 1 项，未重跑
已通过 7 项；之后 CLI-only 改动未重复 Engine 7 项。各旧程序的复用仅针对未变
生产模块，最终 daemon 另行构建并绑定，不称为最终整产品组合通过。

实际 worker 使用 30 个隔离目标，其中 1 个持有真实共享 file lease；其余 29
清理后，释放 lease，再由后续周期完成 1。测试等待耐久 purged=30、bytes=150，
head 保持 0；HTTP 专项同时验证 401/403/system、默认两日目标保留及显式 grace
重启后清理。所有 child 受控停机/wait，ready 日志、地址和实际程序一致。

## 工具链、身份与环境

Rust `1.98.1`，原生 GCC `/usr/local/gcc-14.2.0`，jobs=2、incremental=0，
原 `/base-devp/rust-builder-linux-musl-14.2.0` 交叉链及原脚本。受影响四组件
all-feature 和 no-default-feature all-targets strict、fmt、架构、正式文档和
ARM64 cross 均通过；cross 终态 19:52:58，不作为原生 ARM64 执行证据。
TMPDIR 在 `/dev-data` ext4 `/dev/sdd1`，不是 tmpfs；未使用云服务器。
最后 capacity guard 最小可用 9,302,114,304 字节，保持 8 GiB 下限；虚拟盘
功能结果不替代真实 HDD cold/warm 或性能认证。遥测显式禁用，凭据不入报告。

首完成构建 wall 约 57.56 秒，夹具补编译约 4 秒，最终 CLI/daemon 分别约
7.90/11 秒；与 actual test wall、授权等待分列，不能相加冒充产品 SLA。

| 实际程序 | SHA-256 |
|---|---|
| `K77m6qdZ/api-tested.bin` | `e9079046ef6a1f490389ad9bc13a3c432b8c1083e8ca3aa7930cb9f7a2169792` |
| `K77m6qdZ/artifact-tested.bin`（保留首夹具失败） | `841d1c28f896d957267ec2d54da3a888a32f8d92f2c4fe7c60b164e1654e27d1` |
| `0zUDUNg2/artifact-tested.bin`（夹具修正） | `d64a294aaa6e408945080da7c3a0a512ce327739d70cb10a8b0842de36c7f78a` |
| `K77m6qdZ/engine-tested.bin` | `a2a3b848db38346383af9063aa5c1c441a1d634c93e597b537b14ef83e2059ff` |
| `K77m6qdZ/e2e-tested.bin` | `f38c45ce5daeeca12f4ac5a5c3bd69c2690357e8cb5acc33bc60478105a91355` |
| `XwHCb3sm/cli-tested.bin` | `10595311033b6ec944946354e291412f9077473350c7c811bcf2ce0c128e3b66` |
| `XwHCb3sm/daemon-tested.bin` | `3c0a1b094f15eeaa0037a492d81259854a264efe3716b6d36d51160a16330f47` |

E2E 程序复用自未变的测试源码；最终 daemon 与 Cargo JSON 声明路径一致且
实际 SHA 匹配，不能用旧 daemon 冒充新 CLI。终态后再次核对最终 source、
runner、程序 SHA 通过，才更新说明文档，文档 HEAD 不冒充实际受测 HEAD。

## 尚未完成

默认仍 disabled；新 opt-in 后台单元有专项证据，不等于所有对抗性公平性。
本轮当时的部分删除后长期busy缺口后续见ADR-0426；完整账户生命周期/cancel/reset、
持久逐代 grace、公开 Retention HTTP/SDK/MCP、
历史常驻父预算与 Ready 恢复仍开放。原主线 namespace 1ms、Retired 并发超时
根因不因本专项通过而关闭。

尚无本批次完整 workspace/production、全客户端/配置矩阵 L3，也没有新默认
30 对性能、RSS/P99、原生双架构/互换、真实 HDD、断电、安全及 24h/7d/30d
长稳认证。未合入主线，`execution_ready=false`，完整原始生产目标保持不变。

本专项之后，旧普通moved_bytes树遍历已按ADR-0425移除并通过相关验证，见
[统一隔离清单](QUARANTINE_INVENTORY_VERIFICATION.md)；不回写本轮旧成绩。
自有部分历史程序后来无损压缩，原SHA及恢复方式见[归档](VERIFICATION_ARCHIVE_STORAGE.md)。

ADR-0426保留已修改后台树的原独占保护，关闭协作后到reader阻塞，见
[后续保护专项](BACKGROUND_MUTATION_PROTECTION_VERIFICATION.md)；不回写本轮原成绩。
