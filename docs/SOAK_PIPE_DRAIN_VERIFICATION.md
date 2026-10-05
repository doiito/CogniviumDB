# 长稳进程管道有界工作验证

日期：2026-10-06。范围：ADR-0343测试前提与ADR-0361监督器读取工作量，不代表完整生产profile认证。

状态：实现完成，验证进行中。设计提交`f6a35fb1`，本机验证后前提细化`3096cbd3`；实现`c35f7e9d`。
组件默认并发重检28项通过（2.53秒），全workspace strict Clippy通过（1分34秒），架构/正式文档/格式检查通过。
固定GCC ARM64交叉检查通过（1分57秒），不代表原生ARM64运行。
20轮重复门禁在第11轮退出101，未通过；完整合并门禁尚未完成。

## 实现与确定性证据

- stdout/stderr共用私有安全Rust读取内核，每pipe每轮最多8次8 KiB读取；EINTR也计费。
  两条流之后总能回到既有child/deadline调度；首次越界提前让出，后续清理仍有额度。
- 额度耗尽不伪造EOF；EOF/error sticky，固定收据与stderr限额前缀BLAKE3、观察字节及饱和语义保持。
- 修复前3项AlwaysReady/EINTR替身在第9次读取确定性panic，`capture-before-red.log`退出101；
  不以wall时间推断无界循环。初始夹具编译错误单独保留于`capture-before.log`，不计作缺陷复现。
- 修复后capture 7项通过（0.02秒）：持续可读/连续中断、额度恢复、首次越界、后续清理、WouldBlock、
  EOF/error sticky、3种长度×3种分片×4种stderr上限及计数饱和。
- 故障policy测试固定15组exit/pipe事实，严格区分正常exit的ReceiptRead与signal/nonzero的WorkerExit，
  不将两种错误并列接受。真实高频二进制、双pipe flood及stderr越界测试单独验证进程监督。
- spawn失败、启动前过期、过期且worker缺失分为三个严格测试；活跃500 ms deadline直接验证真实
  `run_worker`的启动marker和SIGKILL，公共executor另验证包含真实耐久发布的timeout。

## 已观察失败（保留，不作通过处理）

日志目录`target/verification/adr-0361/`，使用Rust 1.98.1及原生GCC `/usr/local/gcc-14.2.0`。
临时功能数据在持久ext4工作区；没有tmpfs性能或物理HDD认证声明。

- 先前完整workspace失败及16项组件重检见`target/verification/adr-0358/`原始日志。
- 本轮第一次native默认并发为19通过/8失败（14.37秒）；串行诊断26通过/1失败（18.26秒）。
  串行唯一失败是500 ms请求在耐久发布中耗尽，未spawn所以无marker；因此先修订设计再分离测试层次。
  其他失败包括既有夹具初始化占用预算及wall门槛；不能仅归因sandbox，也没有降低任何生产门槛。
- 首次修复后测试编译暴露模块可见性及值/引用问题，已修正，原日志`capture-after.log`保留；
  通过日志为`capture-after-recheck.log`。
- `process-repeat-1.log`～`process-repeat-10.log`各28项通过，第11轮24项通过/4项失败（6.04秒），
  失败均为公共executor入口的1秒总wall门槛（继承pipe、无限stdout、高频stdout、双pipe）。门槛未修改，
  不用单次或前10轮通过替代20轮稳定性要求。
- 后续仅追踪本项目子进程的fsync/wait/signal/nanosleep，首轮28项通过（2.63秒）；trace有真实TERM/KILL/wait，
  但该轮未复现耗时失败，不能据此证明失败根因。追踪只作诊断，不作性能通过证据。
- 追踪重复的前13轮各28项通过，第14轮18通过/10失败（13.54秒），保留`diagnostic-repeat-14.log/.trace`。
  该轮失败线程的`fsync`直接记录到3.99秒、1.83秒、5.00秒阻塞；例如继承pipe用例线程1652972的最后一次
  `fsync`耗时5.004510秒，已单独超过1秒总wall门槛，且该线程没有进入child wait/signal路径。
  同轮活跃deadline的marker/SIGKILL用例通过。最长单次sync为5.004513秒。
  这是该追踪轮的持久I/O调用wall证据（包含可能的宿主调度停顿），不是物理HDD服务时间，也不能倒推所有未追踪失败的唯一原因。
  不关闭sync、不迁到tmpfs、不修改deadline；共享持久卷上的重复时延门禁仍未通过。

## 当前合并验证

实现源码冻结于`c35f7e9d`，后续只更新验证文档。全workspace/all-target/all-feature production构建已退出0，
耗时44分33秒，日志为`production-build.log`。随后五语言SDK合同/打包检查及SDK/daemon/MCP三组E2E全部通过，
日志分别为`client-sdk.log`、`client-sdk-e2e.log`、`daemon-e2e.log`、`mcp-e2e.log`。
完整workspace/all-target/all-feature重检已最终退出0，日志为`workspace-test-recheck.log`。
主库468项通过/5项忽略，七槽soak 35项通过/1项忽略；既有660场业务持久边界进程矩阵的13项测试全部通过
（1,434.36秒），末尾WAL进程矩阵5项通过。所有显式忽略项仍不计作对应性能/外部条件门禁通过。
即使其他门禁通过，也不能抹去上述20轮重复时延门禁的失败。

## 待验收

默认并发组件重复时延门禁仍失败，须独立处理，不因完整workspace单轮通过而关闭。
固定GCC ARM64交叉检查、production构建、SDK/E2E和完整workspace已通过，不再列作待执行。
原生ARM64、物理HDD、真实near-full/断电和24h/7d/30d长稳仍独立开放。
