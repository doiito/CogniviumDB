# ADR-0422：有限候选、原预算推进的隔离根清理所有者

- 日期：2026-10-09
- 状态：Accepted / SPI、Local及真实旧入口已实现并专项验证；后台公平/控制仍待接线
- 输入：ADR-0420目录窗口、ADR-0421后序清理、原年龄/lease/limit合同

## 目标、边界及顺序

原方案9.6、25.6与HDD方案13.1/13.5/17要求元数据、恢复和维护有界，目录
递归删除不是逻辑原子事务。当前sweep的根read_dir/metadata未治理、Vec/sort
随全部generation增长；旧请求仍调用它。本步消除这一生产分支的全量候选
驻留与无窗口扫描；保留年龄/name顺序及合法嵌套树，不另建磁盘格式/sidecar。

1. 先提交本设计；新增index-api独立Sweep SPI，不在大lib内堆状态机。
2. Local新增root扫描/候选选择/树推进模块，实际旧sweep入口委托新owner。
3. 验证正负合同、真实多窗口、大目录有限父费用与直接Engine消费者，收敛后
   两种strict/静态/原cross。不启动每个微小补丁的workspace/production链。
4. 后续另接Engine持久owner/后台公平轮转与grace控制；此处不宣称其完成。

## SPI和所有权

ArtifactStore::begin_quarantine_sweep(before, limit, budget)默认unsupported，不
回退未治理旧sweep。返回借用store的Box<dyn ArtifactQuarantineSweep>；owner
Debug+Send，不Clone、不序列化。advance(&mut ResourceBudget)返回累计
ArtifactSweepProgress { scan_complete, complete, report: ArtifactSweepReport }。
scan_complete是本次实际ReadDir到EOF，不是并发目录的原子快照；complete表示
本轮有限候选均处理且其清理收据完整，不表示所有过期generation均已释放。

开始时校验可写、原limit 1..=4096、cutoff不在未来、原预算未过期/非零。
先原load父池费用再分配Box/heap/path，不进行FS。捕获当前原write governor，
保留实际原域/显式账户；新窗口不替换它。若begin处于显式scope，旧账户sealed
后不得借新scope续跑；无显式capture按合法TLS窗口计量。每次推进必须给原
当次累计预算，其deadline受更严格原scope约束；不在条目/树内刷新期限或配额。

heap容量limit，候选只存age、OsString及目录dev/inode，预付limit个槽、一次
替换临时槽、原namespace/path/control。最大堆顶为(age,name)最大项，遍历时
保留最小limit项，O(N log limit)、O(limit)候选内存；新槽/替换的名字最大255。
完整根验证到EOF之后，原heap存储原位转成排序Vec，反向pop按旧年龄/name
顺序处理；固定最多4096项CPU整理在先扣工作后执行，不分配全N数组。

一个reader、一项pending batch、batch内部索引；原64项批次费用独立保留到
消费完。ReadDir next每次尝试含EOF由原预算前扣；每个实际成员metadata再
扣一项，未验证项保存pending，不跳过已读前缀。未知/未来年龄仍核验安全目录
但不授权删除。规划阶段不删除任何候选，特殊类型/symlink/路径限额/计数溢出
错误封闭扫描；调用前预算拒绝不推进、不fence。已知EOF不再扫描。

## 锁、身份、变动和清理阶段

每次advance先检查预算，再用原预付namespace费用取得exclusive、原deadline
治理所有metadata；所有退出路径释放namespace。初次记录其quarantine父identity，
以后与新打开/重验的真实identity比较；换根失败，不能把旧ReadDir用于新目录。
一次窗口内部受合作锁保护，窗口之间允许publish/quarantine；ReadDir不是原子
快照，scanned计实际观察项，不能宣称所有并发新增都在本轮。新一轮覆盖遗漏项。

namespace的固定O(1)控制I/O受原metadata governor/deadline治理，不伪造payload
字节；条目/树work才逐项扣candidate。这允许candidate=1仍有实质前进，而
不会每窗口只支付控制开销、永久不动。控制调用数每次推进为有限常量；每次
树保护也是有限控制步骤，其后至少一项受扣费树工作或返回明确错误。

选中目录在删除前fresh nofollow metadata核对原dev/inode，已缺失仅跳过，不
虚报新purged/bytes；同name换inode失败关闭。只保留一棵TreeCleanup，仍完整
校验后后序删除。generation exclusive按窗口原父费获取、离开窗口释放；
reader lease冲突返回原busy错误、owner保存原状态，不能绕过lease删除。

同树跨窗口继续原TreeCleanup，callback Error/panic不重复计数。root已成功
rmdir而父sync未完成时，即使名称已缺失仍推进该owner的ParentSync，不能
重新创建清理器丢失完成屏障。父sync完成之后才增加累计purged/bytes并清除
active。计数checked，partial不能成为旧sweep的成功收据。已完成advance
不再申请FS但仍核验预算/账户合法；有限heap仍带原费用直到owner drop。

## 旧入口与未关闭范围

旧sweep签名、scanned u32、limit、年龄及嵌套语义不改。它创建一轮原设备
default_wait与原scope最小deadline的局部预算，根工作按旧u32计数上限与
每项读/metadata/控制的checked上界规划，再加原limit棵树上界；这是明确
有限兼容额度，不是新公开控制预算，也不重设原I/O账户。旧入口驱动新owner
一次，未完成返回BUDGET_EXCEEDED，不将partial包装成成功。公共SPI允许
调用方保留owner跨窗口继续，旧签名自身不承诺保留owner到下个请求。

本步不解决全部后台公平性：busy原错误仍返回，最老busy可能阻挡一个旧同步
请求。后续协调器须保存扫描周期、对busy轮转/backoff并覆盖后续候选，不能
重复创建同一top-limit扫描并宣称公平。旧moved_bytes递归fallback、历史常驻
预算、公开Retention控制、硬件断电/双原生/物理HDD/L3/N仍为未关闭目标。

## 本功能的验证清单

L1：零/过期/只读/非法limit/cutoff在FS前拒绝；candidate=1保存读取位置且
达到EOF；130与大目录无漏读前缀、heap<=limit/父峰值有界、最老/name tie；
未知/未来/非UTF8不删除、深层/根symlink零删除；扫描错误fence。
捕获账户sealed后拒绝/原收据不变；替换根/候选inode失败；窗口间namespace
及generation锁释放/真实lease busy保留状态；单树RootRemoved失败后原owner
继续父sync、完整收据只一次、drop费用归零。

L2：API默认unsupported、Local新模块与旧quarantine年龄/limit/lease、ADR-0421
真实嵌套与9场进程门禁、公开Engine回收和维护消费者；严格检查两种feature
配置、架构/正式文档、固定原ARM64 cross。使用actual inventory和Cargo JSON
程序身份、冻结源码/文档/新文件集合、真实handle终态与首失败完整保留。
Rust1.98.1、GCC14.2.0/原musl链、jobs2、8GiB保护及持久TMPDIR保持。
cross非原生ARM64，Virtual Disk非HDD，算法复杂度不冒充实测性能收益。

## 实际实现与验收

b6adba57先设计、dc3a4981实现。首次新11项10通过1失败，初始化历史peak
夹具错误保留；5c6801fb只修夹具及补只读断言，原失败/消费者20项、两种
strict/static/原cross通过。93f009f0仅新增age/name独立oracle，三个窗口
形状在1项专项内通过，Local两种strict通过，不重复原已通过范围。
完整身份/真实进程/父费用与未执行项见
[根游标验证](../QUARANTINE_ROOT_SWEEP_VERIFICATION.md)。
下一步长期后台owner需先设计安全共享store所有权和原账户生命周期，
不能把借用SPI强行存入自引用Database，也不能重绑定sealed scope换绿。
busy公平、grace、moved_bytes fallback、L3/N仍开放，不宣称生产完成。
