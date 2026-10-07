# Retention 受治理增量内核与可变 SPI 验证

后续集成：本报告保留原分支受测源码和当时边界；相关实现已随`39ab5add`合入主线，
新组合按[集成记录](INTEGRATION_0390_VERIFICATION.md)独立验收，下面旧成绩不移记。

- 日期：2026-10-07
- 设计：ADR-0389 第二步，`3b701c79`；并发修订 `644979f6`，预算/错误分类 `0feb4612`
- 基线 golden：`9e3d3d32`，先在旧算法验证，再迁移
- 实现：`ca62a535`，独立分支 `feat/retention-runtime-spi`；尚未合入主线
- 状态：本步软件专项通过；不是完整 Retention 生命周期或全产品生产认证

## 1. 实际交付

规范准备、lineage、对象安全 DeltaTarget/MutableProvider 下沉到 retention-api 的独立模块。
Prepared batch 字段私有、不可 Clone，拥有父池 reservation；规范排序、重复 key 拒绝、
future authority 检查、规范字节和序号校验只有一套。原地排序/相邻查重替代重复 key 集合。
消费式 visitor 在目标节点取得长驻 charge 前不释放准备预算，不复制整批 mutation。

Paged store 真实实现目标接口，overlay 暴露可变 SPI。Engine catch-up 不再依赖分页 store、
物理 config 或 AVL 公式；一次准备同时供 expected lineage 和实际 apply 消费。
提交同步也使用 SPI，旧/新权威投影采用同一 checked 工作计划并在投影前取得父预算。
架构门禁已把 catch-up 纳入逻辑投影的物理依赖禁用范围。

state 的 watermark/digest 合为单一 lineage；shadow 成功后一次发布，失败不改变旧快照。
有期限操作 try_write/可重试 Busy；无期限已提交同步保留读锁竞争下的等待语义。
Put/tombstone 的 encoded key 分配开销纳入长驻估计，节点头部由持久映射另行收费。
Debug 仅输出序号、条数、长度和预算，不输出 tenant/key/value。

不变项：规范 key/value、五组 lineage golden、page golden、四表业务语义、持久格式、
WAL/authority 源链完整前缀复核、父池上限及快照生命周期。没有把 lineage 当成可跳过
磁盘/历史校验的 verified-prefix token；后者及工厂装配仍待实现。

## 2. 保留的反例与修复

原始证据位于 `target/verification/adr-0389/kernel-baseline.a5EXCG/`：

1. probe/frozen 在旧 store 冻结初始、四表 Put、混合 Delete/Put（含中文/NUL）、空提交、
   u64 最大提交五组摘要。固定断言随后在旧实现通过，不是从新实现反推期望值。
2. 首轮 `kernel.vk67aE` 专项通过后，审查发现所有调用统一 try_write 会导致已提交同步
   在普通读锁竞争时返回 Busy。新增实际线程反例 `contention.log` 确认失败（退出101）；
   先设计修订，再恢复无期限等待。修正链 `kernel-corrected.G6zgJa` 于07:31:39 UTC通过。
3. `boundary.log` 的两个独立目标均失败（退出101）：Busy 的 retryable=false；Put 长驻
   heap 估计204 B低于夹具最小205 B。先明确 key 分配收费及错误分类，再修复；不能将
   前两轮通过视为覆盖这些新发现的缺陷。

原容量/期限门槛、断言和失败日志均保留；没有通过忽略测试、增大总预算或改变 profile 过线。

## 3. 最终专项链与产物身份

最终证据 `target/verification/adr-0389/kernel-final.dXkLZ6/`：
07:36:35～07:38:56 UTC，退出0。受测为 `0feb4612` 加待提交代码，完整 tracked/untracked
文件 SHA256、patch、命令、编译器和成功 Cargo JSON 保存；链末及提交前复核源码与实际
产物摘要不变后，提交为 `ca62a535`。

| 检查 | 结果 | 证据范围 |
|---|---|---|
| retention-api | 20通过 | charge生命周期/失败释放/脱敏、数量/序号/期限/溢出、重复/future、排序与空提交；独立排序数组通过dyn SPI执行四表和100个连续提交，与有序oracle对拍，旧快照保留收费 |
| retention-paged | 80通过 | 五组旧golden、原页/树/外排/发布/overlay回归；不同父池、过期、锁忙/poison、提交后读锁竞争、重试分类、shadow部分插入后超限的原子性、快照收费 |
| 跨crate合同 | 2通过 | 原API/分页同型、真实source/profiler/visitor合同 |
| Engine retention回归 | 18通过，4.26 s | 真实持久投影、完整前缀/重试、runtime安装/同步、恢复/备份/权限和共享投影计划 |
| 全workspace/all-target/all-feature严格Clippy | 通过 | 不等于完整workspace测试 |
| 固定GCC ARM64全目标/全特性交叉 | 通过 | 不等于原生ARM64执行 |
| fmt/架构/正式文档/gate-tools | 通过 | 新依赖方向及3000行硬门禁 |

实际测试产物 SHA256：

- API：`58165c0b508a1efbe8ee959cdc1841cfbf74c001eae4aac0781387bdd0890610`
- 分页：`9456299d923201bdf99fd93e29c86f51866f0680442be7219e64c8ec262d7eb9`
- 跨crate：`5740c9dad6db499575ae4a591ab6eb009e140d6638b32675e13174e7e5699b36`
- Engine：`f27163df91d893c70cd335a00a1a9232fe97bb223f3dc7fb9b76ee9c0e3987b8`

使用 Rust1.98.1、GCC14.2.0 和既定ARM64 musl交叉链；专属 target 为
`target/build-retention-0389.6njPHW`，TMPDIR/测试/报告均在持久ext4，容量保护保持8 GiB。
主线另一源码的production构建同时运行；本次没有性能采样，准备次数减少不是已量化的
端到端加速，也不是物理HDD、RSS或尾延迟证据。

## 4. 未完成边界

本节记录`ca62a535`当时边界。后续`08d23376`已接通打开注册表、分页adapter及动态Active，
见[后续验证](RETENTION_OPEN_FACTORY_VERIFICATION.md)；build/公开控制/lease等仍未完成。

Engine opener/config和已安装实例仍与分页实现相连；新增mutable SPI不是完整工厂注册表。
通用build/open计划、算法适配器、共享lease、verified-prefix token、公开代际控制、历史预算、
失败代管理和HTTP/SDK/MCP仍按ADR-0387继续。没有把排序数组测试算法包装为生产持久provider。

本分支尚未执行完整workspace、production/SDK/ABI/E2E新组合或性能消融；主线另有独立
验收进程，成绩不移记。原生双架构/互换、物理HDD、质量/RSS/P99、安全及长稳仍开放，
production-complete.execution_ready=false。
