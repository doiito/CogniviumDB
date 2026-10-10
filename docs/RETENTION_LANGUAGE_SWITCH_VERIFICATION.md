# Retention Python/TypeScript切换专项验证

- 日期2026-10-10；先行设计/公共surface反例b9285348
- 生产实现454d0e99；组件受测44ef5f79，真实组合最终1064d647
- 本单元L1/L2通过；未合主线/未发布；完整产品execution_ready=false

## 范围与实现

[ADR-0450](adr/0450-retention-python-typescript-switch.md)先冻结模块、CAS与验证
边界。Python独立39行retention_switch.py供同步/异步共享，TS独立37行
retention-switch.ts；Client仅薄接线（562/573/325行），新Rust进程harness92行。
新公开冻结/readonly请求与limits，WriteResponse添加active；复用原固定POST、
key/timeout、单次有限传输、成功原收据和错误解析，无依赖/格式/Engine改动。

共同v1-retention-switch.json验证精确u64MAX及有限默认值。required CAS不能
自动省略/刷新：显式null仅首次激活，rollback非null，self-CAS/零/溢出拒绝。
limits闭合；TS nested plain快照拒绝accessor/symbol/原型，在await前固定wire。
4096B响应/2048B成功帽和较小配置不变；网络timeout只能收紧。未知结果、
取消和close不重发，原ServerError/raw/details保留，无switch伪造build progress。
原Active收据不等于当前状态，Retired及TERM后仍重放原state/commit/trace。

## 冻结身份与全部终态

证据根在分支target/verification，均保留源HEAD/tracked源码、runner/解释器/
fixture/实际编译产物SHA、命令、stdout/stderr、分阶段wall与终态。
审批等待不记编译/用例耗时；观察超时不重启，冻结中未编辑源码或runner。

| 证据根后缀 / 源码 | handle / UTC终态 | 结果与后续影响 |
|---|---|---|
| baseline.MtFhrfEs / b9285348 | 同步478045 / 08:02:56 pytest exit1 | 原sync/async公共surface两项失败；runner预期反例退出0 |
| l1.qgF0FXPl / 7feed66e | 64039 / 08:07:17 exit1 | Python29通过/4夹具地址错误；未执行TS |
| l1-resume.WfLYObUu / 93bad35f | 39908 / 08:10:30 exit1 | 修正4项通过、tsc通过；沙箱Node仅文件级失败，不计覆盖 |
| 授权Node独立命令 / 93bad35f | tool0377a4 / exit1 | TS实际12通过/4失败：测试编码器提前拒绝溢出、details对象原型比较错误 |
| l2.ERK5RGN7 / 998d3c12 | 13629 / 08:17:50 exit1 | lint/format通过，mypy故意非法限额夹具类型标注失败 |
| l2-resume.S6OREXjQ / 44ef5f79 | 75220 / 08:21:43 exit1 | 两SDK全部组件/包/strict/default/cross/static通过；原读写E2E通过，新增切换的状态观察403 |
| e2e-fix.FvnUxzyI / 1064d647 | 35444 / 08:39:18 exit1 | 夹具lint/format通过；单文件mypy缺src查找路径，未执行E2E |
| e2e-resume.2ybhZp7K / 同1064d647 | 86910 / 08:48:04 exit0 | 修正runner后types/lint/tsc、真实切换及包比较通过 |

403是正确权限拒绝：原管理凭据只有retention.manage，不能读状态。测试改用
独立read-key观察，不扩大管理allow，也未改变产品。顺便按实际错误映射将
尚未执行的limits漂移断言校正为CONFLICT；该处原实现返回普通Error::Conflict。
所有失败保留，不算通过；之后只补受影响阶段，没有重跑全Engine/workspace/
production/全语言矩阵。L1的29/4及TS12、后续子集不重复累计。

## 不同用例与真实流程

| 范围 | 有效不同用例 | 新增/相关 |
|---|---:|---:|
| Python全部组件 | 229 | 35 / 194 |
| TypeScript全部组件 | 52 | 16 / 36 |
| 实际switch/write/read进程链 | 3 | 1 / 2 |
| 合计 | 284 | 52 / 232 |

Python另1项、TS另1项未配置live跳过，不计。三项ignored进程用例均显式
exact/ignored执行；编译/strict/cross不算行为覆盖。实际执行的summarize.sh
以Python230项inventory去掉1live、Node具名52及三个精确进程成功去重，
绑定统计脚本/列表SHA；gzip原件及最终TS归档逐成员解压SHA已核实。

新增switch E2E2.50秒：sync代1/2提交2..8，async代3/4提交9..15，Node代5/6
提交16..22。每个客户端read-only/tenant-manager两操作403；错误CAS409后
同key纠正成功；先激活下一代，在旧代Retired时重放原Active，再回滚旧代。
limits29999ms漂移409 CONFLICT；TERM后九份原收据保持state/commit/trace且
replay=true，审计21提交subject=python-ts-switch-manager及七操作循环一致。
最终runtime/active代5、head22、五Retired，离线重开verify通过。
原管理写E2E1.69秒、原读E2E0.99秒；
这些功能wall不是吞吐/P99或正式配对性能结论。

## 程序、包与调度

| 程序/包 | SHA-256 |
|---|---|
| Engine test（44ef5f79构建） | 50903f097d5808498ae095aa8d45813110a773b9c3bb369c5afd530ac7a10b29 |
| daemon（复用0449 joint all-features程序） | d5248a1478b9d9e2bd984d9a1214799b109578db0a0da0ac91ba9a5aad3b15b5 |
| Python wheel | 7e5914d6c1ff8b79aeb2e2438d5c3cafb86b4c702f789b3fe96e0dd578135b58 |
| Python sdist | 54679ee773e137c2fb38a2f5378981ae0dcd98e41ed1c42039110a26d6fe5e2d |
| TypeScript npm tgz | 102871f9431c32390bf3192f0d192b38646a0e4f8100a08ae114a9fb1fc48f1e |

双构建字节一致、原distribution成员门禁、离线安装和新导出smoke通过。
最终只改两个独立live脚本，生产src/README/组件用例/Rust均未变；复用两SDK
组件、旧读写E2E、Rust strict/cross和已安装包证据有空差异/原程序SHA证明。
补建Python包结果也与先前完全相同：sdist包含test_*.py，不包含独立live
脚本；npm仅包dist。以后据实际成员输入判断打包失效，避免这种无影响重建。

Engine编译38.02秒/guard39.041秒；root strict10.17/11.038、default11.29/
12.037、原cross9.05/10.037。最终Python229执行0.38秒，Node52的suite
wall0.121秒。未为语言改动重编daemon，未重复原native/HTTP/MCP算法矩阵。
Rust1.98.1、GCC /usr/local/gcc-14.2.0与原/base-devp/rust-builder-linux-musl-14.2.0、
jobs2/incremental0、8GiB保护及持久ext4 TMPDIR不变。共享Virtual Disk不是
物理HDD，cross不是原生ARM64；Python3.11.13/Node22.14.0不是最低运行时矩阵。
未清盘/上云/改main用户.gitignore，其SHA仍为
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

## 仍开放

Go/Java切换helper下一单元；独立公开catch-up/scrub/reclaim、长稳预检/历史
间歇根因、稳定组合L3/production、原生双架构/互换、物理HDD、30对/模型质量/
RSS/P99、故障/安全/fuzz/长稳仍需完成，不将本专项记作完整原始需求或发布认证。
