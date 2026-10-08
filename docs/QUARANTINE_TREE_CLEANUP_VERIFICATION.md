# 隔离树逐成员治理清理验证

- 日期：2026-10-09；独立feat/retention-runtime-spi，未合入主线
- 先行设计：1f301019/9aad89ea、ADR-0421；初始生产实现693558fc
- 实际调度域反例ee87e38b，修复前设计8e288203，生产修复f8b5d264
- 最终行为受测db2cbc3b；cdb1906b仅补充目录窗口期限测试及格式
- 状态：单棵树及真实Local sweep删除分支已实现并专项验证；全局bounded purge仍未完成

## 实现与不变量

resource-governor::tree_cleanup按identity/planning/deletion拆分，主模块226行，
最大新增测试文件538行。纯new先从原SharedMemoryBudget预留节点上限、控制和
路径费用；节点路径增长在join之前收费，最多保留一个ReadDir及一个pending batch。
合法嵌套树不退化为扁平目录；Local原4097成员上限、limit和年龄合同保持。

先完整验证类型、dev/inode、length、路径与成员上限，之后逆广度后序删除。
每次ReadDir::next尝试（含EOF）、目录打开、metadata及删除阶段都消耗原工作
账户，不补充原candidate或deadline；零额度/过期拒绝零推进，每次unlink/rmdir
独立治理。全部规划成功之前不删除，规划错误封闭游标，不跳过部分目录批次。

MANIFEST.json最后删除：所有其他成员完成、根sync、marker unlink、根再次sync、
根rmdir、父sync。实际删除后先推进状态再调用故障callback/迟到裁决，同owner
Error/panic续跑不重复计数。RootRemoved不等于完成；只有父sync返回成功才完整。
新owner只认证剩余内容，不补记过去已删除字节或已消失根的新purged数量。

首次advance保留原设备governor；之后不同设备域或不同显式账户在candidate/FS前
拒绝，原captured账户sealed后不能切到base/新账户逃逸。原base在合法TLS窗口
计量，不创建新observer/root/scope。open_for_window只用当次期限约束打开，后续
读取仍使用各窗口原预算；open_with_deadline的句柄终身期限不可延长。

实际Local sweep删除分支移除checked_tree_bytes及remove_dir_all，使用同一原
load父池、预付exclusive保护和一轮累计工作预算，期限取原设备default_wait与
更严格原scope。它不是新的公开控制预算合同；namespace sync保守保留，未声称
性能收益。本受测候选根仍原全量read_dir/metadata/Vec/sort；quarantine moved_bytes中的
checked_tree_bytes fallback也仍未替换。不能将单树有界记为整个回收有界。

后续ADR-0422已实现根owner及真实旧入口替换，见
[根游标证据](QUARANTINE_ROOT_SWEEP_VERIFICATION.md)；此处旧记录保持原受测身份，
后台公平/grace、旧fallback及全产品认证仍未完成。

## 实际阶段与失败保留（2026-10-08 UTC）

证据目录均在target/verification/adr-0421.*，下表后缀与真实handle对应。

| 源码 / 目录后缀 | handle / 终态UTC / exit | 实际覆盖及未执行 |
|---|---|---|
| 21f59f44 / tree-cleanup.VCDpVRu1 | 97438 / 17:52:11 / 101 | fmt/build/inventory通过；新共通10项9通过1失败。夹具在RootRemoved之后错误要求根仍存在，后续阶段未执行 |
| 677cf4f0 / parent-receipt-fixture.7WFeLl8D | 92643 / 17:54:48 / 0 | 仅修正partial收据夹具；原失败1、Local新4、目录15、原flat6、年龄7、limit/root symlink/reader guard各1、排序namespace5，共41通过；三组件strict/static及原cross通过，不重跑原已通过9项 |
| ee87e38b / foreign-domain-negative.zRDIRdBl | 35166 / 17:58:15 / 101 | 真实反例失败：reader释放后换独立governor，仍实际删1个成员/5字节，不是编译失败 |
| db2cbc3b / bound-domain-process.AGDulDtJ | 93093 / 18:09:42 / 0 | 修复后共通12、Local4、进程父1、公开Engine消费者2，共19通过；三组件all-feature strict/static及固定原cross通过 |
| 1891e458 / window-default-completion.qMM2u5UF | 95455 / 18:20:30 / 1 | 新断言格式失败；未执行构建、测试及default strict |
| cdb1906b / window-completion-formatted.CUVP6JzT | 19754 / 18:21:39 / 0 | 仅格式修正后新增期限2项通过；复用db2实际Local程序补原只读1项通过；三组件no-default-features all-target strict通过，不重复19项/cross |

不相加冒充某HEAD的完整workspace通过；41项属于原生产修复前候选，19项是
修复后受影响范围。最后两次只改测试文件，生产行为不变；只读补缺明确来自
db2实际程序，不冒充cdb重新构建Local。单独ignored子进程harness不算普通通过。

原单项130文件/两子目录/marker验证655实际bytes，work=1逐步续跑及父费用
守恒；深层symlink/超限/父池无headroom在删除前拒绝。每unlink精确metadata
收费、length替换拒绝、11边界×Error/panic=22实际共通场景及marker顺序已验证。

进程父测试执行3边界×Exit/SIGTERM/SIGKILL=9实际场景：第65个MemberRemoved、
MarkerRemoved、RootRemoved。分别验证真实exit86/信号15/9、wait回收、新store
重开和实际sweep；余65文件加marker认证330 bytes，marker已删认证0 bytes，
根已删则0 purged/0 bytes，外部generation哨兵及原费用守恒。这不是硬件断电，
不能证明进程丢失后已经rmdir的根具有完整父耐久收据。

## 源码、程序与证据身份

各链启动至终态冻结HEAD、tracked源码/文档和untracked集合；修改前复核原
source/runner/实际程序SHA。Cargo JSON选择唯一实际lib测试程序，feature统一
会改变产物文件名。发现三处归档副本误取旧配置文件名后，按原artifacts.sha256
复核仍在的实际程序并纠正副本；不修改命令/日志/原结果，未用错误副本计作
通过。最终db2程序与补缺Gov程序已归档，防止后续Cargo覆盖同名路径。

db2 governor/artifact/Engine、cdb governor的实际SHA依次为：

```text
4108f700f565e17c356cb6b266bca2cccc927ca810fda203d417dca75a166fc9
9d235d810e86a5f07abefaab2753254dd9f948ac7fab4e4370b86bf93dcd7433
67f17ba19d7dcafdc6fec750b8a347156cbb9d4641b27b272a32c96f503447bf
e9cb0316bec0f3269d78c6cebd9b561ae94df71cf2fc0519d625bfe9d86bf134
```

逐阶段stages.log SHA（按上表顺序）：

```text
c8f66c3b40609fa9fb0e7395cd770847a87798bc2bd0365dd5030f1baa0537c0
2a466f24041be36a565d6bf0aeb52f1a6f44bbf3c655596a7a8763225ead4aad
84baa651708804b57ff994bf312d36f0b8351acb55c27f44189281ff88532ccb
0438376684dfd6e833b806686e7164c994cb564a894828a6e641e75728f2002d
f9a3c724e96868bfb496ca3f1b7c1e25bb358ed37a51cf3b7c33f8ad27a05dac
0f5cb08d8ead671a18d81da39e50a5d4c47bd8fa954247f15759ae34c966e906
```

沿用Rust1.98.1、GCC/usr/local/gcc-14.2.0、原ARM64 musl链、jobs2、
incremental0、遥测关闭、持久ext4 TMPDIR及8GiB容量保护，未使用云端。db2
三组件测试构建49.53秒，补缺Gov构建约3秒、期限用例1.01秒、default strict
编译15.06秒；这些是开发反馈，不是性能A/B或HDD速度证明。

## 未关闭门禁与下一步

根目录窗口/有限候选/稳定年龄次序/公平续跑、跨窗口保护释放、背景purge/grace
和公开Retention控制面仍待接线。旧fallback扫描、历史常驻原父费用、主线原
1ms以及Retired默认并发30秒失败根因仍开放；本轮未跑L3、production构建、
全SDK/ABI/MCP/多配置E2E或N。固定cross不替代原生ARM64，Virtual Disk不替代
真实HDD；真实断电、双原生、配对性能、质量/RSS/P99、安全和长稳仍为硬门禁。
未合入主线，不移记旧主线软件成功；全部生产目标不缩减，execution_ready=false。
