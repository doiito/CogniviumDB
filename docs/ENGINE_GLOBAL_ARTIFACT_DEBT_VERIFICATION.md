# Engine全局制品债务窗口验证

- 日期：2026-10-09；独立feat/retention-runtime-spi，未合入主线
- 先行设计：89ae7840 / ADR-0419，承接已验证的ADR-0418
- 实现：9b8aac3f；夹具ab28e8d1/8d6cbf5f；真实反例c27e4264；修复c6e1d21b
- 最终be74c872仅收紧故障测试helper的cfg，不改生产行为或通过用例
- 状态：本功能专项/直接消费者及原交叉通过；bounded purge与全产品认证仍开放

## 生产变化与运维边界

两个Catalog以共享Arc owner取固定head，不复制历史Record/provider_config，
选择后不持State/Catalog锁执行FS。可写启动一个256-examined窗口保存续页，
Index/Retention各128配额，物理域顺序交替。0匹配仍前进，固定upper结束再
覆盖新早键及尾部；实际body/digest identity在clone前支付原Store父池。
同一个ResourceBudget支付examined与physical attempt，保留原deadline；
不在成员/域内补充budget。没有匹配不分配Vec、不启动双sync。

现有maintenance即使无rebuild任务也续跑；daemon默认1000ms沿用原worker，
显式关闭maintenance时须依赖启动/手动维护。历史Index请求使用单个有费用
scoped槽，切换上下文不生成无界map；fresh排除与原收据统计保持。
只读启动按O(1)Catalog计数规划单个累计账户，全部有限页检查完才Ready；
budgeted presence默认unsupported，Local治理原父费/metadata/绝对期限，
不走写会话、不sync、不读payload。未选债务不虚报精确pending数量。

begin失败不提升页进度，所有选中项pending且零新receipt；逐项busy推进，
下一扫描周期重试。worker真实Renamed panic保留旧cursor，私有扫描锁取回
独占owner后恢复；不清除commit/WAL/Storage的poison或健康fence。
重试仍需真实双父sync，Absent不计新bytes。原expired选择改为明确期限错误，
无物理I/O，不能再先无界克隆来计算pending。旧全量恢复文件已模块化替换，
Git历史可恢复；新生产模块181/254/114行起步，最终仍远低于3000行。

既有physical_pending_total为尝试失败累计，不是唯一当前债务gauge；
scan_complete只是本次固定upper覆盖，不是全部物理purge/释放空间证明。
本受测候选sweep仍全目录Vec/sort、递归tree计数及remove_dir_all，必须继续替换。
后续ADR-0421已替换其单树删除分支，见[清理证据](QUARANTINE_TREE_CLEANUP_VERIFICATION.md)；
根全量候选收集随后由[ADR-0422](QUARANTINE_ROOT_SWEEP_VERIFICATION.md)替换；
旧quarantine moved_bytes fallback及背景公平purge仍开放，不移记为本候选成绩。
常驻历史父费用、公开Retention生命周期/HTTP/SDK/MCP等未关闭范围不缩减。

## 全部实际阶段（2026-10-08 UTC，失败保留）

| 源码/证据目录后缀 | 真实handle/终态UTC/退出码 | 实际覆盖与未运行 |
|---|---|---|
| 9b8aac3f / engine-debt.J8Cs4Mum | 29259 / 16:39:07 / 101 | fmt通过；新夹具IndexWatermark未导入，测试编译失败，无测试执行 |
| ab28e8d1 / engine-debt-fixed.W4hYE0bq | 61188 / 16:42:53 / 101 | 新真实runtime4通过/1 child忽略；五页夹具在启动费用准入前失败；后续未执行 |
| 8d6cbf5f / window-admission-fixed.hzaRJZoq | 29688 / 16:50:30 / 0 | 修正五页5、原屏障5、启动/请求/维护22、Retention12、制品内存7通过；strict/架构/正式文档通过 |
| c27e4264 / worker-poison-negative.i5tlUJtc | 52762 / 16:53:23 / 101 | 真实rename后unwind、原位消失/费用归零/逻辑健康已验证；下一轮错误返回永久busy，后续成功断言未运行 |
| c6e1d21b / worker-fixed-completion.l041oFCo | 39066 / 16:59:56 / 101 | 修复后runtime5通过/1 child忽略，受影响公开消费者2、all-feature strict、default23通过；default strict因未启用故障feature的helper dead_code失败，后续未执行 |
| be74c872 / default-strict-cross-completion.LKElWrv6 | 45402 / 17:03:18 / 0 | 仅cfg修正后补default strict、架构/正式文档、原ARM64 cross；未重复已通过用例 |

证据均在target/verification/adr-0419.*；运行期间冻结HEAD/源码/文档/新文件集。
每段真实终态后、修改前复核源码/runner/当时程序SHA；Cargo JSON绑定实际
all-feature/default程序。后续Cargo可能覆盖同路径，不把旧SHA当当前程序。
结果按阶段绑定，不相加冒充workspace或把不同源码拼成一条完整产品通过。

五页修正没有提高产品cap：实际16MiB启动后在同池持有压力，窗口仍仅有
64/256KiB可用；实际父费守恒、570 examined/569 matched及峰值增量<160KiB
断言通过，费用最终归零。870条只读全页与第599条原位拒绝通过。
这是小窗口费用/工作量证明，不证明未收费的历史常驻内存或allocator RSS。

真实Failed公共内部提交由WAL/Storage head=8构造，读者busy后空队列重试、
只读拒绝、可写重启、双sync失败不移动、同实例panic重试均实测；不是伪
Manifest/收据。实际暂停namespace I/O的子进程中，State写锁可取得，另笔
ingest真实提交head=9；父收到marker后SIGKILL并重开，验证新claim及债务恢复。
ignored child只由父显式运行，不单独当作普通通过或模拟断电证明。

原12项Retention默认并发本轮75.24秒通过，包括健康Retired完整checkpoint/
backup/restore；这不证明此前30秒构建超时根因关闭。原期限/默认并发不改，
原失败继续开放。未重跑88场、全workspace、production、全SDK/MCP/多配置E2E。

## 身份与认证边界

最终实际受测程序（c6e1d21b）：

```text
all-feature 277abf0b9c61e40f07218eaa74005e4e1110c1aaf537389e0f39174f9043c313
default     378dc17f073ae9784e68fe91c5827bb8b9b908b371ededecb9b2cc09dc391cef
```

逐阶段stages.log SHA（按上表顺序）：

```text
c92d23e8b7b1ebdb3aff32c9afba67fa0fb5bad4d49711bd458c1926eb86d38c
b09696c6c2916ef70a3d3ee607c530889b93a5119aa44df8b521b28a468cca6c
8854564d151fc8c2fd1088b8d61ab3ca8f582e8378f43645a383ca39cd005ca3
59c15591dfcf68d48fe8824a425cab62dbb678757f08f132190c9e97ef248181
4a5a884dfbe80dbf177a5f54e9631a2408c2a859644b3c2063820bffb3c8db59
e9505166b213cab0f528133cbca9b837729f1d14b2ef921586be1ac2d69afbc4
```

Rust1.98.1、GCC14.2.0/原musl链、jobs2、8GiB容量保护与持久ext4 TMPDIR保持；
未用云端。交叉非原生ARM64，Virtual Disk非物理HDD。原主线1ms失败、上述
并发超时根因、bounded purge、Ready/控制面、新稳定主线L3及全部N仍开放。
完整产品execution_ready=false；不得据此宣称原始方案全部生产级完成。
