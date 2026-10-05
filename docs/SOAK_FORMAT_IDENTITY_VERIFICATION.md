# 长稳控制格式身份与恢复前准入验证

日期：2026-10-06。范围：ADR-0360，不代表完整生产profile或物理介质认证。

状态：隔离分支的组件、strict Clippy、产品命令E2E及ARM64交叉检查通过；现以`e5d0cce8`合入主线，组合门禁待完成。
设计：`acb23f55`，实现前复核与隔离顺序修订：`0bbe2699`；实现：`93cb79e2`。
工作分支为`feat/soak-format-identity`。主线第七槽首次完整回归退出101；其后按ADR-0361修复，
冻结于`c35f7e9d`的production、SDK/E2E及完整workspace重检已通过（含660场既有Core故障矩阵）。
现按[组合验收计划](IDENTITY_INTEGRATION_VERIFICATION.md)合入本分支，不能沿用基线或隔离组件结果作为组合通过。

## 实现边界

- 独立`formats`模块统一九类控制文件的stable kind/tag、版本与长度合同；只读固定表无运行时替换入口。
  版本显式区分major-only和major/minor；布局区分固定二进制与有上限的canonical JSON。
- Plan 1.1、Workload 1.0、Event 1.2、Request 1.0、Receipt 1.1、Diagnostic 1.0、Authority State 1.0、
  Final Report 1.1及Owner 1均由实际编解码器使用同一描述来源。Owner的offset 10仍为长度，未改成minor。
- `owner_wire`拥有ownership marker的编码和验证，store不再内嵌该算法。现有magic、CRC、BLAKE3、seal及payload布局保持不变。
- 固定tag/版本编码/小端长度及domain组成常量规模、无堆分配的控制格式摘要；数据库根摘要直接来自实际读写的`FORMAT_CONTENT`。
  产品格式集合v2绑定这两个摘要与分页向量真实导出的版本。根摘要不宣称涵盖所有内部Storage/WAL格式；分页向量仍是1.3。
- `SoakStore::open_checked`在同一writer锁内、已验证PLAN/WORKLOAD之后且任何accelerator打开/清理、pending协调前执行一次准入。
  普通open和故障测试open复用同一内部流程。产品supervisor采用checked入口，worker复用同一无I/O格式检查。
- 格式不匹配返回`SOAK_UNSUPPORTED_FORMAT`；不原地改写旧不可变计划，不新增旧摘要执行兼容分支，不删除已有控制目录。
  历史inspect/report仍使用原有wire校验。新运行需重新初始化独立run。

## 已完成证据

使用Rust 1.98.1及原生GCC `/usr/local/gcc-14.2.0`，测试临时数据位于隔离工作树的持久`target/e2e-tmp`。
日志位于`target/verification/adr-0360/`。

1. `cargo test --locked --offline -j 2 -p cognivium-soak-certification --all-features`：66项通过、2项性能测试显式忽略，
   最终退出0（测试运行12.80秒）。现有wire golden、损坏/长度/未知版本、报告及状态发布故障测试仍通过。
2. 描述表显式tag顺序及唯一性、九项版本/长度合同、独立literal canonical bytes摘要对拍通过；九成员各五字段变异、
   顺序变更及major-only冒充major/minor均改变摘要。真实九类编码的header/JSON envelope与描述表逐项核对，Owner逐字节损坏拒绝。
3. 两种pending尾部（event/diagnostic）×四种状态槽形态（正常、最新缺失、最新损坏、双槽损坏）全部证明：
   错误身份在writer锁内只检查一次，返回原错误、目录成员/权限/全部文件字节不变，锁释放后匹配准入仍能完成真实恢复。
   另有callback panic后的零改写与锁释放测试。该证据不包含atime或“零只读系统调用”的声明。
4. 控制组件和全workspace/all-target/all-feature strict Clippy（`-D warnings`）通过；后者耗时1分49秒。
5. 架构与正式文档门禁通过，全部新增源文件小于3,000行。
6. 产品RuntimeConfig单元测试2项通过，覆盖当前格式集合、旧标签集合拒绝及全部256个摘要bit变异；最终退出0。
7. 产品命令集成测试4项全部通过，最终退出0（测试运行165.63秒）：旧标签计划分别被真实supervisor和worker以
   `SOAK_UNSUPPORTED_FORMAT`拒绝；即使控制状态槽损坏，也不触发恢复写入、不启动worker、不打开Database，整个测试根
   的成员/权限/字节保持不变，旧计划inspect仍可用。既有完整三窗口init/run/report/inspect及收据丢失重放也通过，
   新增核对公开数据库根摘要与实际生成的FORMAT文件完全相符。
8. `./scripts/check-arm64-cross.sh -j 2`通过，最终退出0（2分19秒），使用固定AArch64 musl GCC 14.2.0；
   该结果是交叉检查，不是原生ARM64执行或跨架构互产互读证明。

## 待完成门禁

- 第七槽`c35f7e9d`完整基线回归已通过；本修复仍需当前身份组合实现的完整workspace、10点状态发布及660场业务进程故障矩阵、
  production构建、SDK/MCP/daemon E2E及固定GCC ARM64交叉检查；
- 原生x64/ARM64、物理HDD、长期性能、24h/7d/30d、learned-sparse第八槽及完整production profile仍开放。

没有使用此次固定元数据摘要替代payload全量Hash、Merkle证明或artifact scrub，也不宣称提高了HDD吞吐。
