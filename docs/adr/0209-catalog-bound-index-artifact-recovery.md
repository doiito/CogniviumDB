# ADR-0209：目录绑定索引制品的恢复与隔离边界

状态：Accepted

## 背景

持久索引 generation 由耐久目录记录、不可变制品和可变增量层组成。启动时既要验证磁盘制品，也要把已验证的
基础快照追平到当前 durable head。两步具有不同语义：制品摘要、manifest 或静态结构失败表明保存的字节不可用；
增量层容量、资源准入或当前数据与配置不兼容只表明该 generation 暂时不能服务最新读。

旧实现把整个打开流程归为一个错误分支。以小增量层配置完成自动重建后，后续写入会使下一次启动追平返回
`INDEX_DELTA_LIMIT`；启动代码随即物理隔离该制品，但耐久目录仍将它记录为 Active。查询可降级到精确路径，
备份却无法导出目录绑定的 generation，形成目录与文件系统不一致。

## 决策

### 1. 分阶段打开

持久 generation 的恢复必须显式分成：

1. **静态制品阶段**：检查目录绑定、水位上界、manifest 摘要和长度，按 provider 的 eager/range 模式打开，随后在
   不应用新 delta 的情况下执行 provider verify。
2. **运行时追平阶段**：从制品水位向 durable head 应用有序 delta/noop，再次 verify，并检查结果水位不落后于
   耐久目录。

错误必须携带阶段，而不能依赖错误字符串推断。该分类位于独立模块，供启动恢复、显式激活和以后在线 generation
切换共同复用。

### 2. 物理隔离规则

- 只有静态制品阶段的非资源错误可以触发物理隔离；这包括摘要不匹配、manifest/目录绑定冲突和 provider 静态
  结构校验失败。
- `ARTIFACT_MEMORY`、`INDEX_MEMORY` 等资源准入错误不得改变磁盘状态，并继续按既有反压规则返回。
- 运行时追平阶段的任何失败均不得移动制品。服务切到精确 fallback，记录原始稳定 reason code，并排队 shadow
  rebuild。原制品仍可被备份、审计和用于较旧 snapshot。
- Reclaimed generation 仍由既有耐久生命周期协调器隔离；本决策不改变显式回收语义。

物理隔离并不修改耐久目录，因此即使确认静态损坏，备份仍应因缺失绑定制品而失败关闭；不能静默生成一个看似
完整但不可恢复的备份。目录状态与隔离状态的原子持久化属于后续独立协议。

### 3. 运行时与备份不变量

1. Active/Ready/Retired 且带 artifact binding 的健康原始文件，不得因追平失败被移动或删除。
2. fallback 的 runtime generation 和 catalog generation 必须分别可观测，健康原因保留 provider 稳定错误码。
3. 备份严格按目录枚举 generation；任一绑定制品缺失或摘要错误时失败关闭。
4. 自动重建继续复用 active generation 的规范配置；若配置容量持续不足，允许再次降级，但每次新 generation 的
   基础制品仍必须保持可备份。

## 验收

1. 以 `max_overlay_documents=1` 构建并激活持久全文 generation，超过增量上限、自动重建、继续写入后重启；启动
   必须精确降级、报告 `INDEX_DELTA_LIMIT`、保留新 generation 制品且备份/校验成功。
2. 篡改制品仍在静态阶段被识别、隔离并切换精确 fallback，不能把损坏字节装入查询路径。
3. 内存准入失败既不隔离也不产生部分磁盘状态。
4. production E2E 的最终长流程备份必须覆盖自愈 generation 的后续写入与多次重启，并以该最终备份作为只读
   副本 seed 输入。
5. 单元、workspace、clippy、架构/正式文档、持久盘 HTTP E2E 和 x86_64/ARM64 门禁均保持通过；原生 ARM64
   证据只能由实际 runner 产出。
