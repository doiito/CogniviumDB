# Retention HTTP 有界工作调度专项验证

- 日期：2026-10-10
- 设计：9865eabf / [ADR-0447](adr/0447-owned-retention-http-dispatch.md)
- 最终受测源码：81c4f5d4；生产实现084bfe0c，抽取修正0a6db822
- 状态：本单元L1/L2通过；未合主线、未发布，`execution_ready=false`

## 实现与证据边界

register/fail 的同步 Engine 提交及 receipt 编码移入 blocking worker；build
复用独立 dispatch 模块，保留原错误码、catch_unwind、物理进度以及错误 body
owner。原请求费用和8192字节工作项费用随真实排队/执行项存活，HTTP abort
不提前退款。原绝对期限在 body 接收后冻结，排队不能重置；有限父预算拒绝
新的工作项。异常 JoinError 返回503 `RETENTION_WRITE_WORKER_FAILED`，要求原键
恢复，不声称已经回滚持久提交。Engine/WAL及实际耐久同步没有修改。

共通 testkit 诊断内核只保留语法验证后的 code/retryable/canonical UUID；
忽略 message/details，不输出原 body、请求键、认证或完整传输 URL。进程 reader
成功仍遵循原2048/131072字节上限；失败只保留最多4096字节诊断拷贝，不重置
原客户端总5秒期限。静态操作名区分 register/build/fail/read。传输库内部的
帧缓冲不在该拷贝上限内，不宣称治理了整个网络栈内存。

实际 daemon 持有最初日志文件的可读 handle，panic 时先 kill/reap 自己的
child，再 best-effort 保存最多64KiB尾部到显式证据目录；不按可能被替换的
路径重开日志。随机create-new/0600文件不覆盖已有证据。原始日志不保证脱敏，
不得打印或公开上传；终端只输出证据位置/大小/保存失败类别。非 daemon SDK/
MCP 子进程仅补None初始化字段，未改其运行输入或传输行为。

本轮三项真实 daemon E2E均通过，因此没有新失败daemon日志可供分析；日志
截断、权限、不同输出不覆盖、错误返回及原路径被symlink替换由实际文件单元
测试覆盖，不冒充新E2E失败现场。所有新增源文件均少于3000行。

## 计划、失败与最终执行

证据目录均位于功能工作树 `target/verification/`，每轮冻结HEAD/源码/runner，
保存命令、stdout/stderr、实际程序SHA及归档；逐个handle终态后才编辑或续跑。

| 目录 / 受测源码 | 终态与真实结果 |
|---|---|
| `adr-0447.counterexample.Wazu4POa` / 9124e0f6 | 88332，04:02:09 UTC exit101；旧同步handler真实Storage暂停阻塞current-thread executor，0通过/1预期反例失败；独立线程backstop有界释放，不挂死运行器 |
| `adr-0447.l1.51rNE2sd` / 084bfe0c | 30379，04:08:30 UTC exit101；testkit诊断5通过；root编译6错误：build子模块常量引用及3处复用Child初始化遗漏；root行为未执行 |
| `adr-0447.resume.gWUa9Fdc` / 9bd2309e | 98867，04:13:00 UTC exit101；root编译通过；真实register/fail暂停及abort2通过，排队1失败；后续阶段未执行 |
| `adr-0447.queued-fix.NZ3CzoMs` / 81c4f5d4 | 78002，04:16:09 UTC exit0；原失败精确1、dispatch2、HTTP诊断3、真实短写WAL1通过；默认并发API组合33通过/0失败/10忽略；strict/格式/架构/正式文档通过 |
| `adr-0447.http.BbriXk08` / 同81c4f5d4 | 92534，04:19:16 UTC exit0；默认配置、原ARM64 cross、实际daemon构建及write/build/read三项原期限E2E通过 |

排队夹具的旧失败不是放宽零I/O：`metrics()` 内部会调用 Storage 的受治理目录
inventory；夹具错误地在该准备调用前截取baseline，差异恰为Maintenance元数据
操作。81c4f5d4只把baseline移到该准备步骤之后，保留**完整 DeviceIoSnapshot
相等**及提交head不变的断言，不忽略任一I/O class，也未修改产品实现。

392a0ece先细化实际异常验证，9bd2309e新增公共router的register/fail ×真实WAL
AppendBegin Error/Panic四个嵌套场景；故障触发、Panic恢复错误、费用归零、关闭
并重开、原键/请求成功及verify均实际执行。不是4个独立case，不替换Engine
原20场景WAL门禁。合成worker unwind只证明JoinError/owner释放，二者不混同。

## 覆盖、程序与复用

`adr-0447.http.BbriXk08/summarize.sh`已实际执行校验：**41不同用例通过，14新/
27相关**。testkit5 + API组合33 + daemon E2E3；L1与L2重复执行的子集只计一次。
10 ignored不计覆盖；仅实际以 `--ignored --exact` 运行的三项计入E2E。

新增覆盖包括真实单线程executor的Storage暂停、health在暂停期间响应、caller
abort仍持费及原键唯一提交；实际blocking队列饱和、register/fail各自abort前后
原1ms绝对期限、503有限准入、零I/O/零提交与原键未消耗；异常退款、准入失败
不入队；实际WAL错误/unwind恢复；畸形/超长/重复关键字段及秘密message/details
不回显；真实日志文件尾/权限/原路径替换，及成功响应长度/错误分类边界。

实际程序SHA-256（Engine/daemon归档已独立解压比对，不只校验gzip本身）：

```text
Engine  be4c186f3f478f28654b260398aca388de83e4eed9a1d10de70cc96f34259de7
daemon  c28a4cd3575fc3cedbe0779a87dfc080a2a68801d59c7413910086415a958e15
testkit 43b216246431fdb265afe883827afaae7580cf37f8d82b1aacf4c3bc725aed0b
```

testkit5来自084bfe0c的实际程序；`testkit-reuse.diff`证明至81c4f5d4该crate未变，
最终又通过strict，不重复这5项。`native-reuse.diff`证明相对a3143b66的Engine/
retention-paged/external-sort及Cargo/lockfile均未修改；0446的原生132及99真实
进程/60 WAL场景保持其原源码证据，不加进本轮41，不声称重新执行。

## 成本与环境

Rust1.98.1，GCC `/usr/local/gcc-14.2.0`，cross沿用
`/base-devp/rust-builder-linux-musl-14.2.0` 及原脚本；jobs2/incremental0、8GiB
容量保护不变。TMPDIR/fixture在ext4 `/dev/sdd1`，共享Virtual Disk，不是物理HDD。
未专门清盘、未使用云端；main用户.gitignore摘要保持
`0d7f73ddf983cc08b44324b082c168f61a3e55ebff9ae958ca698517edeef55e`。

本单元1次旧反例、3次实现反馈（分别编译遗漏/夹具失败/修正后的精确验证），
形成稳定候选后1次33项默认并发L2及3项相关E2E；没有完整workspace/production/
全SDK验收重跑。最后Engine编译35.72秒、严格检查18.93秒、daemon编译31.67秒、
默认check8.11秒、cross30.36秒，分别不含用例执行；guard wall各为36.041、
20.040、32.042、9.053、31.044秒。API33实际4.78秒，write/build/read E2E分别
0.44/1.12/0.35秒。这些不是性能基准，也不将CPU/编译成本冒充测试执行时间。

## 当前结论与下一步

新调度在真实反例下修复了异步executor阻塞，并证明真实工作持有准入费用。
本候选三项HTTP E2E通过，取代“当前仍失败”的运行状态；**不能据单次成功
证明0446的历史5秒超时/408或共享盘慢同步根因全部关闭**。没有重跑碰运气，
此前失败及缺失body/log的证据边界仍保留；没有增加1秒缺省请求期限、5秒客户端
期限、其他产品10/30秒门禁或删除final/WAL同步。

下一可验收功能为原生activate/rollback的HTTP及对应客户端接线，复用本次工作
owner，不新建另一套调度。独立公开catch-up/scrub/reclaim、历史慢尾/长稳窗口、
新稳定组合L3/production、30对性能/RSS/P99、物理HDD、原生ARM64/互换、安全/
fuzz/长稳等仍开放。当前只更新专项层级，不能合主线或宣布全产品生产级完成。
