# 原累计预算目录窗口验证

- 日期：2026-10-09；独立feat/retention-runtime-spi，未合入主线
- 先行设计：cf435c61 / ADR-0420；受测实现：03d12110
- 状态：本受测候选共通枚举前置及直接消费者通过；后续单树接线见ADR-0421，全局bounded purge仍未完成

## 实现与合同

resource-governor::directory_io新增open_with_deadline和
next_batch_with_budget(maximum_entries, &mut ResourceBudget)。保留原open/next_batch
和64项父费用批次；新窗口最多尝试min(max, remaining_candidates)次，max为1..=64。
每次ReadDir::next尝试前扣一个candidate，首次EOF也收费，不做未收费lookahead。
已知EOF不再读取/扣额度；调用前零预算、非法max或过期不推进游标、不申请metadata。

显式句柄deadline保留至释放，后续取与原窗口较早者；每项检查，metadata等待/迟到
完成沿用共通until合同。无显式句柄deadline的生命周期owner可在新窗口继续reader，
不重新扫描已经读取的前缀。执行错误fence可能已有部分进度的cursor，不能跳过部分批。
父内存和批次生命周期不变，零payload读取；生产模块265行，新增测试327行。

这是受测03d12110的purge前置，不是新purge：当时Local旧sweep仍全目录Vec/sort、
checked_tree_bytes递归和remove_dir_all，Engine请求仍调用它。未关闭合法嵌套树的
后序删除、清理cursor/公平性、grace政策、实际物理收据及背景purge接线。

后续ADR-0421已替换实际删除分支的递归计数/删除，见
[单树清理验证](QUARANTINE_TREE_CLEANUP_VERIFICATION.md)；原根候选全量
收集/排序随后由[ADR-0422](QUARANTINE_ROOT_SWEEP_VERIFICATION.md)替换；旧
moved_bytes递归fallback和后台公平/grace仍开放。后续成绩不移记本候选。

## 实际执行与首失败（2026-10-08 UTC）

| 证据目录（target/verification下） | 真实handle / 终态 / 退出码 | 实际覆盖 |
|---|---|---|
| adr-0420.directory-window.ROrgDtX6 | 9254 / 17:29:59 / 1 | fmt及共通test build通过；runner jq在数组上下文取executable出错，没有测试执行 |
| adr-0420.selector-completion.Uh2qAoiy | 96865 / 17:31:26 / 0 | 原成功Cargo JSON/source SHA复核后选择实际程序；不重复fmt/共通构建。新8、原目录7、清理6、staging18、排序namespace5全部通过，三包all-target/all-feature strict及架构/正式文档通过 |

44项均实际执行，0失败/0忽略；inventory先核实新8/原7/清理6与namespace5，
staging实际清单18条，包含类型/多批/额度拒绝、预付Drop、Error/unwind以及真实进程
终止后重开。不是全artifact/全排序、workspace、Engine或全产品L3通过。
新部分执行失败用例使用共通内部真实路径的第二次attempt拒绝，不冒充OS断电测试。

源码/HEAD/文档/新文件集从启动到具体handle终态冻结，修改前源码/runner/三个实际
程序SHA已复核。程序从成功Cargo JSON唯一lib test executable选择，没有猜文件名。
首失败不覆盖为绿；完成链复用的是相同03d12110原成功构建，不是重编再移记旧成绩。

原程序已在完成目录保存governor-tested.bin、artifact-tested.bin、sort-tested.bin，
以后Cargo覆盖target同名文件不改变这些已保存身份，SHA依次为：

```text
7e4396ec2cb155df81bfc686636cea28a2b6839a147d2639317a7eeeb97fb755
5d35865db5bdb89f6899b94ca2495fc435cf2af52b30e1e1f2ec0d24de9fc4b1
1923c474c97eec060ab843a278bdbe1c3322fad265cf884fb0afd41bf324994e
```

两个实际stages.log SHA依次为：

```text
d7cb461ab7e844898cb92830e519b0d1e8406b8671b1f2166b6366ddabd1bc3e
aa3a980189267f5f5860536c22445ee0fed1feb518e911b00c977b38dd50ba3b
```

沿用Rust1.98.1、/usr/local/gcc-14.2.0、jobs2、incremental0、8GiB容量保护，
TMPDIR为证据目录内持久ext4，未使用云端；没有改产品期限/并发/cap。
共通构建wall2.81秒、消费者构建5.71秒，五组用例wall1.01/1.01/0.61/13.01/0.40秒。
它们是本机热构建功能反馈，不是性能A/B收益或物理HDD速度证明。

本轮没有执行ARM64交叉/原生、Engine/L3、production构建、全SDK/ABI/MCP/
多配置E2E或N。双原生、物理HDD/性能/长稳及原主线1ms、Retired并发失败根因
继续开放；全部生产目标保持，execution_ready=false。文档更新只L0，不重跑44项。
