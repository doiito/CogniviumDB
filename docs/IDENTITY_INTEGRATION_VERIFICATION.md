# 控制格式与稀疏管线身份组合验收

日期：2026-10-06。状态：已合入，组合软件重检通过；遵循ADR-0360、0362已有设计，不改变完整生产级目标。
控制格式合并为`e5d0cce8`，稀疏管线合并为`eed603a3`；产品与门禁脚本实现基线冻结于`aea9abde`。
合并仅有控制格式验证文档的一处历史状态冲突，已逐项保留主线最新回归事实；没有生产代码冲突。

## 合并前基线

主线生产源码`c35f7e9d`的production构建（44分33秒）、五语言SDK合同/打包、SDK/daemon/MCP三组E2E、
全workspace/all-target/all-feature回归已通过，完整回归最终退出0。主库468通过/5忽略、七槽soak 35通过/1忽略，
660场业务持久边界矩阵13项通过（1,434.36秒）。证据位于`target/verification/adr-0361/`。
这满足ADR-0360要求的第七槽组合回归前置条件，不抹去ADR-0361重复时延门禁的失败；后者仍是独立开放问题。

## 合并与验证顺序

1. 合入`feat/soak-format-identity`的实现`93cb79e2`及已验证文档：九类控制格式的单一来源、
   实际根FORMAT摘要、writer锁内恢复前格式准入。数据库格式与控制wire字节不变。
2. 合入`feat/sparse-pipeline-identity`实现`fcbbf6fa`及验证：完整可移植推理身份、schema 2、
   sparse artifact/meta 1.1及身份所有权预算；不改变dense vector 1.3或根格式。
3. 如产生冲突，逐项核对最新主线回归事实与分支实现，不能整批覆盖文件；用户未提交的`.gitignore`保持不动。
4. 冻结组合生产源码，先运行全workspace strict Clippy、格式/架构/正式文档及固定GCC ARM64交叉检查，
   再执行完整workspace（包含10点authority发布、660场业务恢复、实际supervisor/worker格式拒绝E2E）。
5. 同一源码执行production全目标/全特性构建、五语言SDK及C ABI、SDK/daemon/MCP E2E；
   日志分开保存，只有最终退出码与当前源码对应时才能标记通过。以前的分支通过不替代组合验收。
6. 更新需求追踪表，分别记录合入状态和验收结果；验证期间可更新文档，不修改正在验收的生产源码。

### C ABI工具链准入补充（执行前设计）

现有ABI脚本虽继承Rust构建的`CC/CXX`，C11/C++17检查与链接仍写死`cc/c++`；本机固定GCC目录没有`cc`别名，
仅调整PATH无法保证C编译器一致。脚本先解析`${CC:-cc}`和`${CXX:-c++}`，通过共通工具准入检查所选命令，
后续头文件、动态/静态链接及ASan/UBSan全部使用同一显式选择，并在日志记录编译器路径。
未设置环境变量的CI仍使用原有默认命令；无效显式路径必须在Cargo执行前失败，不回退到其他工具链。
该改动只修正测试工具选择，不改变产品源码或放宽ABI/sanitizer断言。
实现`aea9abde`已通过shell语法检查，错误CC和错误CXX分别在Cargo执行前退出127；日志为
`abi-invalid-cc.log`和`abi-invalid-cxx.log`。真实C11/C++17链接和sanitizer仍随组合完整ABI门禁执行。

## 已执行结果与开放项

组合日志目录为`target/verification/identity-integration/`。门禁从`9a36fcd3`启动，后续仅更新文档；
用户未提交的`.gitignore`两项规则保留，没有混入实现提交。格式、架构/工具链和正式文档已通过；
全workspace strict Clippy已通过（1分11秒，`clippy.log`），固定GCC ARM64交叉检查通过（2分02秒，`arm64-cross.log`）。
完整workspace已成功结束并进入后续production构建：主库471通过/5忽略（77.39秒）、soak 36通过/1忽略（203.65秒），
660场业务故障恢复矩阵13项通过（1,641.11秒），最后WAL独立进程5项通过（21.94秒）。
`workspace-test.log`保留全量输出；原`set -e`链进入后续构建，证明本次完整回归成功结束。
之后执行会话失效，宿主机只读进程检查确认无相关构建或编译子进程；未把缺失句柄当作通过。
保留未完成的`production-build.log`，从该步骤续跑并写入`production-build-resume.log`，不重跑已通过的workspace。
production续跑已通过（47分22秒）；五语言SDK合同/打包通过；C ABI以固定GCC通过C11/C++17、
符号allowlist、shared/static链接及ASan/UBSan，LSan显式为0，不宣称覆盖LSan。
SDK E2E首次退出7，日志仅有server log标题，无服务就绪成功证据；保留`client-sdk-e2e.log`，
不把空日志解释成通过，也不在缺少时序证据时断言根因。宿主环境相同就绪门槛重检通过，
记录于`client-sdk-e2e-recheck.log`；随后`daemon-e2e.log`和`mcp-e2e.log`均通过，顺序链最终退出0。
该证据关闭本基线组合软件重检，不抹去首次连接失败，也不替代重复startup时延或长期稳定性认证。
不把分支测试移记为组合通过。

ADR-0361重复时延失败、物理HDD、原生x64/ARM64互产互读、质量/RSS、长期性能/稳定性仍开放。
后续ADR-0363共用离线runtime与ADR-0364～0366真实模型修复现随`29004c0a`合入；
真实模型隔离Engine生命周期、组件/config、strict Clippy和ARM64交叉已通过，记录于`REAL_SPARSE_MODEL_VERIFICATION.md`。
该新增组合须按`SPARSE_REAL_MODEL_INTEGRATION_VERIFICATION.md`独立重检，不复用本旧基线的完整通过结论。
learned-sparse第八槽、完整retention及production profile仍需继续实现。
不因本次两个身份修复合并而宣称整体已达到生产级。
