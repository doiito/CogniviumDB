# 原生推理隐私准入验证

日期：2026-10-06。状态：Partial；实现与本记录同批提交，专项通过，完整组合发布阻断未关闭。
先行设计 `0e690ce3`、supervisor细化 `dd110d04`，均早于实现。

## 实现边界

独立privacy模块要求启动进程前设置规范值 `ORT_DISABLE_TELEMETRY=1`。
Linux原生加载入口在文件打开、hash、动态加载和已初始化快路径之前检查；不满足返回
`SPARSE_NATIVE_PRIVACY`，不回显环境内容、不修改多线程宿主进程环境。环境builder另外显式关闭遥测。
服务和真实模型脚本默认设置该值；启用稀疏模型的supervisor在打开控制store前检查，
仅把所需变量加入worker允许继承集合，不扩大共通Process executor的隐式环境。

## 已取得证据

日志位于主线 `target/verification/adr-0374/`，测试TMPDIR也位于此持久目录。
固定Rust 1.98.1、native GCC `/usr/local/gcc-14.2.0`，不使用临时内存盘或远程模型。

- `before-privacy.log`：旧实现进程负例失败，实际返回 `SPARSE_RUNTIME_IO`，期望隐私准入错误。
  负例只传不存在的库路径，未为重现问题加载可发遥测的原生库。
- `adapter.log`：完整adapter/all-features 16项单元通过，另1项集成测试通过。
  两项新单元覆盖缺失/空/非规范/非UTF-8及错误脱敏；集成测试启动四个新进程，分别缺失、0、true、1，
  前三种在原生I/O之前拒绝，规范1继续到预期不存在文件错误；资源预算不变。
  四种子场景是1个集成测试，不重复计数。库文档测试0项。
- `supervisor.log`：最小环境继承1项通过；未启用不增加变量，启用只增加所需变量一次，显式继承项原样保留。
- `before-engine-admission.log`：既有matching-pipeline测试在缺失隐私变量时未到达原生文件准入，按原断言失败。
  设计细化后拆成两个独立子进程：缺失变量必须返回隐私错误，规范1必须继续到缺失库错误；均要求父内存归零。
  没有把原断言改成接受两类错误，也没有设置宿主全局环境。
- `engine-admission.log`：Engine/config稀疏准入18项通过（0.65秒），含双子进程、错误身份优先及父资源归零。
- `before-supervisor-process.log`：隐私前置后原配置进程测试1通过/2失败，失败是夹具未声明规范环境的前提问题。
  按先行细化 `0c4a6501`仅在子进程夹具设置规范环境，旧身份/封存错误和快照不变断言保留；
  `supervisor-process.log`的4项全部通过（1.44秒），含新隐私拒绝早于accelerator恢复/worker发布的四种负例。
- `clippy-final.log`完整workspace/all-target/all-feature严格Clippy通过；`arm64-cross-final.log`固定GCC
  ARM64交叉通过，非原生执行。`architecture-final.log`、`formal-docs-final.log`及格式检查通过。
- `engine-privacy.log`首次轨迹因沙箱禁止ptrace失败，空trace不是通过证据。
  取得沙箱外执行权限后，`engine-privacy-native.log`真实Engine专项1项通过（18.35秒）。
  `engine-privacy-native.trace`包含9,129行文件/网络系统调用，IPv4/IPv6及已知遥测路径匹配均为零。
  tar夹具准备有本机NSS的AF_UNIX IPC，因此不声称“没有任何socket调用”。
  原生库BLAKE3为`1237b3b4730080f918c40b05f5553875e928df450eebae760cf6a4a883a72409`，
  pipeline为`2fe2916fe8e9b8e8dcb43bbfed3d378ff8dfce7d6b21751c600b23d7f2863ef7`；固定资产仍按fixture独立校验。
  真实单条/batch、raw-logit oracle、Engine build/activate、tenant隔离、delta/upsert/delete、替代/rollback、
  FullArtifact、重开追平和backup/restore全部通过；这不是HTTP或33窗口重验。

轨迹直接运行`cargo test --test sparse_real_model --no-run --message-format=json`返回的测试可执行文件，
不把cargo编译混入原生加载观察。设置`ORT_DISABLE_TELEMETRY=1`后以
`strace -f -qq -s 256 -e trace=%network,%file`运行
`--ignored --exact real_offline_sparse_model_acceptance --nocapture`。
通过`env -u`取消CI、TF_BUILD、GITHUB_ACTIONS、GITLAB_CI、CIRCLECI、TRAVIS、JENKINS_URL、
CODEBUILD_BUILD_ID、BUILDKITE、TEAMCITY_VERSION、APPVEYOR、BITBUCKET_BUILD_NUMBER、
SYSTEM_TEAMFOUNDATIONCOLLECTIONURI和ORT_RUNNING_UNIT_TESTS，避免测试专用豁免掩盖生产退出条件。
该观察不等于任意库、宿主预加载或系统服务的独立安全审计。

## 尚未取得的证据

提交`60b343eb`已推送；首次组合链的真实Engine通过（12.32秒），HTTP在readiness前退出：
测试command的env_clear删除了父脚本设置的规范隐私变量，服务返回`SPARSE_NATIVE_PRIVACY`。
`combined-stages.log`记录08:14:18 UTC退出101，`combined-real-model.log`和失败目录
`real-model/.tmpHSLOOe`保留；33窗口、workspace及后续阶段未执行。先细化HTTP子进程启动合同再修复并重验，
不删除env_clear、不取消隐私准入或放宽readiness。
HTTP夹具已按设计`473fe314`修复：统一command显式设置规范值，serve和维护命令共用；
新get_envs合同及原readiness负例共2项通过，严格Clippy、固定GCC ARM64交叉、格式/架构/正式文档重检通过。
首次新断言的引用类型编译错误及后续修复保存在`http-command.log`和`http-command-recheck.log`，不记为功能失败或通过。
后续完整链写入独立`recheck/`目录，原失败日志与现场不覆盖。
夹具修复`578ca85e`已提交并推送。新`recheck/combined-real-model.log`的真实Engine、HTTP和33窗口
分别通过（18.76、13.47、195.47秒），08:22:41 UTC顺序链退出0。八槽head仍为728/748，三个提交前缀均收敛到728，
base/delta、原库重开及backup/restore均通过；未增加4 GiB父预算或3 GiB模型预留。
`recheck/combined-source.txt`绑定`578ca85e`，dirty记录只有用户原有`.gitignore`修改，不计为干净树性能报告。
同源码完整workspace在08:22:41 UTC启动，08:38:50 UTC退出101：resource-governor 40通过/2失败/3忽略，
失败是公平轮转与紧急请求先行的顺序断言；production/SDK/ABI/E2E未执行。ADR-0375另行先设计再修复，
不回退隐私准入、不以隔离组件42项重检通过覆盖完整组合失败。
ADR-0375实现`75d95455`后的独立顺序链记录在`target/verification/adr-0375/`：
真实Engine/HTTP/33窗口重验通过（20.25/26.91/259.11秒），完整workspace在10:19:00 UTC退出0。
production全目标/全特性构建于11:17:31 UTC退出0；SDK、C ABI及SDK/daemon/MCP三组E2E随后全部退出0，完整软件顺序链于11:23:00 UTC通过；未把旧组合的失败删除或改写为通过。
即使上述通过，也只约束受测固定原生二进制；原生ARM64、独立安全审计、真实物理介质和长稳另行验收。
旧工作树中的`:memory:.ses`保留，没有证明历史实际外传，不以删除或忽略文件代替修复。
