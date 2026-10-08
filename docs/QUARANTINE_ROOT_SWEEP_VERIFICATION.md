# 隔离根有限候选与原预算续跑验证

- 日期：2026-10-09；独立feat/retention-runtime-spi，未合入主线
- 先行设计：b6adba57 / ADR-0422；生产实现dc3a4981
- 5c6801fb仅修夹具基线/补只读断言；93f009f0仅补age/name独立对拍
- 状态：SPI、Local root owner和真实旧sweep入口已实现、专项/直接消费者通过

## 实现与覆盖边界

index-api新增不可Clone/序列化的ArtifactQuarantineSweep和累计进度合同，
ArtifactStore默认明确unsupported，不退回未治理旧入口。Local owner开始
只做校验与原load父费用准入，保留原设备/显式账户，不进行FS。
root/scanning/selection/deletion拆分为217/84/57/125行，新测试428行。

原根全量候选Vec/sort已从实际sweep分支移除。最大堆仅保留limit个最小
(transition age,name)，复杂度O(N log limit)、候选费用O(limit)，所有名字
和heap/control在分配前收费；原位排序的Vec仅最多limit项，不是全部N项。
一个ReadDir及pending batch/索引保存跨窗口位置；next含EOF与成员metadata
逐项原预算前扣，candidate=1也实际前进，没有未收费lookahead或重读前缀。
每次advance的namespace控制为有限常量metadata，仍由原governor/deadline
治理；它不是payload I/O，也没有新建或补充资源账户。

完整根类型校验到EOF后才授权清理，未知/未来年龄不删除。窗口结束释放
namespace/generation锁；下次以原父inode及候选inode重验，不能在替换根上
继续旧reader，或以同名新目录替换原候选。ReadDir跨合作修改不是原子快照，
scan_complete只证明本轮观察到EOF；新周期须覆盖未观察到的并发新增。

最多保留一个原TreeCleanup，合法嵌套/marker最后/根与父sync沿用ADR-0421。
lease busy返回原错误但保留owner；root实际rmdir后Error/panic仍保存ParentSync，
下次名称缺失时继续原屏障，完成之后只计一次真实purged/bytes。完整结果为
本轮有限候选完成，不意味着整个namespace无债务；进度从begin累计，消费者
必须按增量记账。原控制费用与reader/batch/tree附加费用都留在原父池，owner
reserved_memory_bytes只返回其预付控制/候选费用，不是allocator RSS。

实际旧sweep委托新owner，仍用原limit、scanned u32和稳定转换年龄，不改
公开wire。其本地有限工作上界由原u32扫描计数与limit棵树规划，整轮期限
取原设备default_wait与更严格scope，而非扫描后逐树新deadline；未完成
报BUDGET_EXCEEDED，不把partial当成功。旧签名不跨请求保留owner，公共SPI
可在合法原账户下保留原游标继续；不能在sealed captured账户后换新账户。

## 实际阶段、首失败与补缺（2026-10-08 UTC）

证据在target/verification/adr-0422.*，各阶段源码/文档/新文件集合冻结到
真实handle终态；修改前复核source/runner/实际程序SHA。通过清单如下：

| 源码 / 证据后缀 | handle / 终态UTC / exit | 实际覆盖与未执行 |
|---|---|---|
| dc3a4981 / root-owner.3c8VDIfB | 15579 / 18:39:55 / 101 | fmt/三组件测试构建/inventory通过；新11项10通过1失败。preflight夹具错误要求初始化后的历史父peak为0（实际315136）；后续消费者/strict/cross未执行 |
| 5c6801fb / fixture-completion.RivvCJOn | 22000 / 18:44:00 / 0 | 仅改测试，原失败1、API拒绝1、原年龄7、嵌套4、实际进程父1、limit/root symlink/reader guard/readonly各1、公开Engine消费者2，共20通过；三组件两种strict/static/原cross通过，不重复原通过10项 |
| 93f009f0 / selection-oracle.QK2duYjy | 68658 / 18:46:26 / 0 | 新增独立选择对拍1项（内部3种窗口），Local两种strict通过；不重复20项/原cross，也不构建整个Engine测试库 |

10+20+1为分段的31个不同用例覆盖，不冒充某个HEAD全workspace通过；后
两次只修改测试，生产行为与dc相同。原失败保留，非挑选新一轮绿灯覆盖。
ignored子进程harness由真实父显式运行，不计为普通通过。公开消费者为
artifact_reclamation_respects_reader_lease_and_is_durable及
delta_limit_degrades_to_exact_and_maintenance_rebuilds，不是全Engine验收。

## 实际断言与性能解释

- 130目录、work=1完整扫描，最老3个按name tie删除，计130/3/15 bytes；
  完成owner再次advance零FS，最终原父费用归零。
- 32和2048个目录、相同limit=2，heap一直<=limit，实际父峰值完全相同且
  <1 MiB；此为显式预算所有权证据，不是进程RSS/allocator峰值证明。
- 256个不同age/name，cutoff=7/limit=9，work=1/7/64三个形状分别与完整
  独立排序oracle对拍，均scanned256、purged9、45 bytes。
- 零/过期/非法limit/future cutoff/无父headroom的开始拒绝无新增metadata，
  historical peak不重置。零/过期advance不推进/fence，原budget保持。
- unsafe根成员完整校验失败前零删除，错误fence后零FS；替换根或候选inode
  拒绝。窗口间真实publish/quarantine成功，新增转换年龄不绕过grace。
- 实际目录reader lease冲突保留active，原budget从100减至99，不补充；
  reader释放之后work=1继续并完成。captured账户seal后元数据/原收据不变。
- RootRemoved Error/Panic两场，同owner保留父屏障、只计一次1/5 bytes；
  原9场Exit/TERM/KILL仍由真实旧入口执行，重开只认证剩余内容。

功能测试使用本机持久ext4 Virtual Disk，普通默认并发，Rust1.98.1、
GCC/usr/local/gcc-14.2.0与原ARM64 musl链、jobs2、incremental0、遥测关闭、
8GiB保护不变，未使用云端。首次三组件构建52.02秒，夹具补缺38.07秒；
新11用例0.84秒，独立oracle Local-only构建4.39秒/测试0.82秒。不同
阶段wall只作开发反馈，不宣称性能收益、HDD速度或产品P99达标。

## 实际身份与未关闭项

API程序在初始/补缺相同，Engine程序也相同；不同feature统一图下的Local
程序从成功Cargo JSON唯一lib executable绑定，未猜文件名。实际程序已
按绑定SHA保存副本，防止后续Cargo覆盖路径。补缺的API/Local/Engine与
oracle专项Local的SHA依次为：

```text
0a98bd1dcfb77cde93ebaad9a199ea26d35ae0eb560cd22f331b9f3644365e3c
23b0d4ef22d6e63615019a8ac2bac59dc98f805d4a9ce7f990d3b6668978f6b6
2f1affa01141bec90c2209adc9a146a55ba121de2d95ff35f4f3126fd106f6ab
3b49cb1c037300a399e81d3689117de78998f518ec59c84a61c9c151bbfc10c3
```

stages.log SHA（按上表顺序）：

```text
d07b49a1abfce47b1552c24b952a04f8980fc13ae1cff9566a58dd221be35c57
ed25aaa0579f225a879d90afb892f142acc5bfbe2e8c52d36990a7eea5fa3b39
f3ab262d26de6db185bac10143e525beeccc79d260015232b4f78c49c6a05987
```

后台长期owner与增量指标/公平周期、busy轮转/backoff、grace控制和公开
Retention HTTP/SDK/MCP仍未实现；借用式SPI不能直接制造自引用Database
字段，后续长期协调器必须先设计安全共享store所有权和窗口账户生命周期。
quarantine moved_bytes旧递归fallback、历史常驻父费、原主线1ms及Retired
默认并发30秒失败根因仍开放。本轮未跑L3、production构建、全SDK/ABI/MCP/
多配置E2E或N；cross不是ARM64原生，Virtual Disk不是HDD，真实断电、双
原生、配对性能/质量/RSS/P99、安全与长稳仍为硬门禁。未合入主线，不能
宣称全局公平bounded purge/全部生产需求完成，execution_ready=false。
