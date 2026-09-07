# ADR-0003：分段 WAL、Manifest 与 Checkpoint

状态：Accepted

## 决策

使用一个 durable WAL 统领提交真相，但物理上按可配置尺寸分段。sealed segment 不可变并形成 hash chain；WAL Manifest 是有效 segment 与 generation 的唯一目录。checkpoint 采用不可变数据文件加原子 base Manifest 切换。v1 使用独立 WAL/base Manifest：WAL 仍是真相，base 只是可验证的恢复加速层，因此不需要跨 Manifest 事务。

保留 version 1 frame envelope 的读取能力，知识与管理事务通过 versioned payload 扩展。索引 artifact 不进入 WAL，只记录可重建的索引目录 mutation 和 watermark。

## 后果

恢复不再依赖单一无限增长文件，并可从 checkpoint 重建后只应用新 WAL 事务。Manifest、CURRENT 和目录 sync 引入额外故障点，必须覆盖每个发布边界。WAL 回收必须晚于 checkpoint 验证与保留策略，空间压力不能绕过该条件；回收功能完成前保留全部 WAL。
