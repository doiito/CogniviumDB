# 绑定身份的物理回收claim验证

- 日期：2026-10-08
- 先行设计：ADR-0412 e0206007、0414 5916906d及逃逸账本补充8ddea44e
- 实现：f30af05c；等价边界表达式及新增夹具40b9877b
- 范围：Stage1物理SPI/共通Manifest及原消费者；generic WAL前接线未实现

## 首次真实链（保留严格检查失败）

f30af05c，adr-0414.claim.MskEdsLS，实际handle86908于12:29:50 UTC
终态101。fmt/architecture/formal、六个实际lib Cargo JSON构建和程序绑定
通过。默认并发实际测试范围如下，不重复计算已先执行的13项：

| 实际范围 | 通过 | 忽略 |
|---|---:|---:|
| 新真实claim合同 | 13 | 0 |
| Index API完整lib（含旧适配器拒绝） | 44 | 0 |
| LocalArtifactStore其余lib | 93 | 4 |
| resource-governor完整lib | 79 | 4 |
| Backup完整lib | 24 | 0 |
| Retention runtime完整lib | 12 | 0 |
| Engine真实持久/Retention/备份/恢复及治理消费者 | 109 | 1 |

本阶段374通过/9忽略，不是完整workspace。strict拒绝inventory的
`entries + count >= MAX_ARTIFACT_FILES + 1`等价写法；首次构建还记录测试
IoClass unused警告。cross未执行。失败后源文件、runner及全部程序摘要
复核通过，原stdout/stderr/inventory/hash全部保留。

## 针对性补验，不重复整组

40b9877b改成等价`entries + count > MAX_ARTIFACT_FILES`，新增4097/4098
真实regular-file边界和精确65批metadata/零payload读对拍，并加强readonly
Store拒绝。IoClass用于新计量断言，不改变cap/期限/并发。
adr-0414.remaining.iJTkqXET实际handle74735于12:35:15 UTC终态0：
受影响三项（新边界/readonly/预付实际receipt）通过，六模块all-targets/
all-features strict通过，原固定GCC/musl脚本全workspace ARM64 cross通过。
没有重复374项或启动workspace/production/SDK/E2E。

每轮源码/新文件集冻结、一次实际程序初始绑定及终态复核，固定Rust1.98.1、
GCC14.2.0/jobs2/8GiB容量保护，TMPDIR为持久ext4。原phase与补充phase各自
绑定真实受测身份，不能相加声称40b9877b已全模块重跑。cross不替代原生ARM64。

## 已证明与仍开放

真实独立Store和逃逸source使claim忙；claim阻止新read/export/其他回收；
绑定canonical body/key/digest、不读payload。NOFOLLOW、inode重绑定、
candidate/EOF/原父池/Manifest工作费用/deadline、readonly和错误/unwind
释放得到验证；原父池只剩1字节可消费已有guard隔离，不发生自锁或新guard
准入。迟到/治理错误无成功receipt。跨线程消费仍持有原scoped observer的
metadata cap及更紧deadline，最后释放实际observer父内存，没有新scope/域。
平面inventory有限、实际长度计数、不递归；未知拓扑只报告零字节，不估算。

隔离不是purge/free disk，绑定不是FullArtifact健康，也不是WAL前整批准入。
generic Retired/Failed/Index接线、有界集合/债务、公开控制/SDK/MCP、Ready
恢复及全部原始N门禁仍开放。下一步先增加真实generic Failed混合集合面对
独立逃逸source仍提交的反例，保留旧失败，再实现WAL前all-or-error接线。
主线ab409263完整L3的RecoveryPack准入失败未被本专项关闭。
