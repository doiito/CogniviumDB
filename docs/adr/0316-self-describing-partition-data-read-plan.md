# ADR 0316：自描述分区数据 ReadPlan

- 状态：Implemented
- 日期：2026-09-28
- 关联：ADR-0308、ADR-0312、ADR-0315

## 问题

分区数据文件已经在固定header中保存page identity、codec、模型摘要、布局摘要和全文件summary，但查询reader仍接收
构建期`PartitionDataBuildPlan`。该plan中的单页最大记录数、tenant字节和Resource ID字节参与解码后对象的内存上界，
进程重启或备份恢复后却没有独立authority可重建。用配置上限猜测会把正常页放大到不可接受的保守内存，省略这些字段
则会低估恶意或损坏页的分配。

## 决策

固定256字节文件header的新minor在CRC保护区内增加三个只读shape字段：

- `maximum_records_per_page`；
- `maximum_tenant_bytes`；
- `maximum_resource_id_bytes`。

非空文件三者必须非零并受既有wire和字符串硬上限约束；空文件三者必须为零。构建plan、header和实际stream summary
逐字段相等。新增`PartitionDataReadPlan`只由规范header、实际source length和已注册codec构造，内存按最大page、最大解码
payload、记录owner及字符串上界用checked算术计算，不接受调用方自报shape。

旧minor只属于尚未激活的format 1.3内部开发产物，不进入生产兼容集合；正式激活前更新golden。query、full scrub和Engine
open随后统一消费ReadPlan，BuildPlan只保留在生产阶段。

## 验收

- header三项shape任一bit损坏均由CRC或语义验证拒绝；
- BuildPlan与header read shape逐字段一致，空文件保持唯一规范形式；
- 仅给定range source和codec registry即可重建ReadPlan，source长度或codec缺失失败关闭；
- x86-64/ARM64使用相同小端bytes和内存算术，所有文件继续低于3000行。
