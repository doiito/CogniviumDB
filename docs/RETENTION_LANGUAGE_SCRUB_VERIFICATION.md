# Python与TypeScript显式scrub验证

- 日期2026-10-10；本单元L1/L2通过，非全产品生产认证
- 先行设计27165a44，[ADR-0457](adr/0457-retention-scrub-python-typescript.md)
- 旧接口反例c299bc56；实现7b3d6d46；最终夹具49accb28
- 功能分支feat/retention-runtime-spi，未合主线/未发布，execution_ready=false
- 调用：[代际完整校验](RETENTION_GENERATION_SCRUB.md#python与typescript)

## 实现与边界

Python Client/AsyncClient新增scrub_retention_generation，冻结请求/限额/响应
DTO，u64保持精确整数。TypeScript新增scrubRetentionGeneration，target支持
bigint/规范十进制string/安全number，四资源限额与全部响应u64只用bigint。
五限额/default沿原golden，request/limits/options先于首次await完成closed
data-descriptor快照，拒绝未知/注入/key/approval/访问器/symbol/非普通原型。

固定required-body POST /{generation}/scrub、无query/key，每调用单次fresh
检查；沿原版本/媒体/错误/取消/timeout/transport，不缓存证明、自动重试或
修改body deadline。原4096B传输/错误帽与2048B成功帽受较小client配置约束。
完整closed十五字段报告校验目标/状态/scope/full、非零artifact、零设备写及
原请求四累计预算，不从部分计数构造完整证明。不证明overlay/全库健康，
不写WAL/audit、安装/修复/回收或清fence；网络超时/取消不表示后台已停。

Python codec136/models39/共通limits16行；TS codec56/models28/共通contract
40行，真实进程测试独立107行。Client仅薄编排，switch共用精确限额，TS
管理写共用snapshot/deadline。engine.rs仍1505行，3000行门禁通过。没有
Engine/HTTP/原生/WAL/格式/依赖/算法/原预算/默认并发改动；Rust/MCP及
底层0455/0456既有证据按差异复用，不重新累加或重复运行。

## 实际终态与失败保留

目录均位于功能工作树target/verification；包含源码/runner/程序摘要、完整
Cargo JSON、命令/输出/阶段wall、实际程序gzip及SDK归档。

| 目录 / 候选 | 实际结果 |
|---|---|
| adr-0457.baseline.ZbgU0VrE / c299bc56 | exit1；Python sync/async两个公共surface正例均因旧版缺方法实际失败 |
| adr-0457.l1.rp86C3Le / 7b3d6d46 | handle60889，13:38:42 UTC exit0；Python新18/TS新8/工具16通过 |
| adr-0457.l2.Tg42k0mr/run.sh / 7b3d6d46 | handle23754，13:41:14 UTC exit101；Python/TS打包/strict/Engine编译/普通服务身份/inventory通过，首进程绑定loopback被沙箱PermissionDenied，尚未执行产品行为 |
| 同l2/resume.sh / 同7b3d6d46 | handle32572，13:47:48 UTC exit1；沙箱外取得TS真实明细56通过/4失败/1跳过；续跑脚本cwd错误使四项既有夹具读取ENOENT |
| 同l2/resume2.sh / 同7b3d6d46 | handle34337，13:57:50 UTC exit101；只重测两个相关test文件6项通过，其中4项关闭cwd错误/2项重复不累加；新真实链在TS恢复报告比较失败，仅对象原型不同，字段值全部一致 |
| adr-0457.final.meXUn4rq / 49accb28 | handle16679，14:01:04 UTC exit0；只修复保存证明夹具，四实际进程/default/cross/static通过 |
| 同final/postflight.py | handle64096 exit0；仅核对原终态、去重case及归档/程序/差异身份，不执行产品；summary.json确认327不同合同 |

原失败输出均保留。TypeScript在沙箱内原npm gate仅报告9个文件退出成功，
不能按文件数当内部合同或当未配置live通过；沙箱外实际明细与定向复核才是
本次TS行为证据。没有改产品来适配沙箱/夹具，没有放宽deadline/cap/并发。
本轮未修改常规npm入口；文件级输出不足时仍须核实真实case，不能据此声明
完整产品通过。早期局部草稿的编码夹具/lint/type错误也不作为通过证据。

49accb28相对7b3d6d46只改retention-scrub-live.ts的保存结果比较：对完整
报告做精确JSON字节相等，不混用null-prototype解析对象与普通冻结DTO的
prototype。生产SDK/全部unit用例及Engine/daemon未变，原hash逐项核验；
新脚本单独lint并编译归档，不重新跑不受影响的SDK全模块/packaging/strict。
最终SDK归档其余JS与Python逐文件相同，Engine/普通服务复用原实际程序。

## 去重覆盖与实际消费者

327不同合同通过，28新增/299相关：新增Python18/TS8/工具1/实际进程1。
同源码L1子集、cwd复核中两项重复、各语言内重复检查与phase不重复相加。

| 范围 | 有效通过 | 明确边界 |
|---|---:|---|
| Python全部SDK | 247 | 原pytest248项中live1 skipped；严格ruff/mypy、可复现wheel/sdist及离线安装通过 |
| TypeScript全部SDK | 60 | 沙箱外61项中live1 skipped；原四cwd失败定向复核关闭，lint/type/可复现tgz/离线安装通过 |
| closed门禁工具 | 16 | L1实际结果复用，inventory16→17，新增语言scrub绑定合同 |
| 普通daemon实际进程 | 4 | 新Python sync/async/TS scrub、原三语言read/write/switch |

Python实际pytest0.40秒；TS明细首轮122.285ms加定向复核51.219ms（包含
2项重复执行，非去重延迟统计）。最终四进程2.15/1.49/4.63/8.77秒，合计
17.04秒。Python/TS lint/type/test/packaging含guard各8.039/11.036秒；
root strict12.78秒、Engine测试编译38.65秒、普通服务缓存build0.12秒。
编译、guard、归档及审批等待单列，不将这些数值称作性能优化/SLA认证。

L1覆盖full-u64、默认与fresh、冻结/快照、非法target/typed shape/全部
limits/options零网络、禁止key/approval/tenant、closed/缺失/原始及转义重复/
错目标/类型/越预算/不完整证明、2048/4096/较小cap、原错误及timeout只一次、
TS signal身份/预取消零fetch。原ServerError显式raw/details保留；字符串
表示不暴露任意message，不声称所有调试/直接访问都会隐藏诊断。

真实新链四phase：before权限/tenant403、metadata503及两次fresh；实际
schedule尾字节损坏时health仍正常，三种调用均500且无成功证明；还原后
完整报告相等；TERM重启后再检查仍相等，audit/head不变并离线verify。
各phase重新启动外部SDK进程，不冒称同一SDK连接跨TERM存活；同实例每次
确实传输由unit合同验证。原read/write/switch进程确认共通抽取不破坏原
CAS/key/管理写进展/审计/收据持久重放。

closed inventory实际17项核验；本L2按影响执行4，另13本轮未执行。完整
扩展17项待稳定批次L3；未配置在线case不代替本轮四项独立真实服务测试。

## 身份、环境与开放项

受测Engine/普通服务来自7b3d6d46成功Cargo流，最后49accb28只变TS测试：

```text
Engine 9ab3c5fa5e3f2d480664535f4e032d7d222eb4a54833769292ea53abac06b69a
daemon c8ffd1831e4e6b9b95f3ab2d55534a124a5513d6d631bd5d858f16a5a0a8bf4c
MCP    ded0176aad533c97d2b00b892279e6e8dbfc5a4c0626fefccce48e2c637fac18
```

Engine dev/all-features harness；普通daemon/MCP dev/default，无fault/hdd/
fuzz特性，opt0/assertions/overflow核验通过。Rust1.98.1/原GCC14.2.0与
ARM64 musl链、jobs2/incremental0/8GiB保护、持久ext4 TMPDIR，Node22.14.0/
Python3.11.13；cross不等于原生ARM64，Virtual Disk不等于物理HDD。
未专门清盘/上云；main用户.gitignore摘要保持
0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e。

Go/Java新scrub、独立公开catch-up/reclaim、原两个paged期限组合失败及历史
慢尾、新完整production/L3/17项组合、双原生/互换、物理HDD、真实模型/
质量/30对/RSS/P99/安全/fuzz/24h7d30d长稳均开放。保持execution_ready=false，
不合主线/发布，不把本单元验证当作全产品完成。
