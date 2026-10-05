# ADR 0360：长稳控制格式的单一权威描述与恢复前准入

- 状态：Implemented in isolated branch；组件、strict Clippy及产品E2E通过，合并门禁待完成；见[验证记录](../SOAK_FORMAT_IDENTITY_VERIFICATION.md)
- 日期：2026-10-05
- 关联：ADR-0341～0348、0350、0358
- 顺序：主线先完成第七槽合并回归，再合入本修复；允许在隔离工作树按本设计实现并执行独立组件测试，不改动正在验收的主线源码。第八槽运行时配置继续复用此格式身份端口

## 问题与范围

代码复核确认`runtime_config::expected_formats_digest`仍写死`soak-plan=1.0`和`soak-event=1.1`，而实际编码器/解码器
已经要求plan 1.1及event 1.2。实际读取仍有严格版本、CRC和摘要检查，因此该问题不是已证实的数据损坏；但计划和最终报告的
“预期格式集合”没有准确绑定当前控制协议，不能作为生产认证的完整证据。

目前supervisor在`SoakStore::open`之后才检查该摘要；open可以先恢复pending或重建非权威状态槽。格式不匹配的运行应当在这些
恢复写入前拒绝，而不是先恢复再报错。修复只涉及长稳控制格式身份与准入，不修改数据库WAL/索引物理格式，分页向量保持1.3。

## 模块设计

认证控制crate新增独立`formats`模块，公开只读、有界且不可替换的typed格式描述集合及其规范摘要。每个成员包含稳定kind/tag、
版本及固定wire长度或JSON上限；版本枚举区分major-only与major/minor，布局枚举区分固定二进制与有界JSON，不用自由字符串推断类型。顺序由显式tag冻结，拒绝重复项。
编码器、解码器、长度常量与报告seal共同引用同一描述来源，删除散落的版本数字，禁止仅修正上层字符串而保留双份authority。

当前集合必须准确包括：

| 控制成员 | 版本 | 长度合同 |
| --- | --- | --- |
| Plan | 1.1 | 512 bytes |
| Workload | 1.0 | 512 bytes |
| Event | 1.2 | 13,312 bytes |
| Window request | 1.0 | 512 bytes |
| Window receipt | 1.1 | 13,312 bytes |
| Attempt diagnostic | 1.0 | 512 bytes |
| Authority accelerator | 1.0 | 1,024 bytes |
| Final report | 1.1 | canonical JSON，上限131,072 bytes |
| Ownership marker | 1（major-only） | 64 bytes；offset 10为长度，不是minor |

实现前复核补充：`OWNER.bin`同样参与控制根身份，不能漏出集合；空`LOCK`没有独立编码版本，不伪造格式成员。
新增`owner_wire`模块拥有owner编码、解码和长度，store只编排文件读写。九个成员统一描述，但保持owner的major-only实际布局。

规范摘要采用固定domain、显式成员数量、稳定tag、固定小端整数及明确布局类型，不依赖Debug/JSON map顺序、架构usize或环境变量。
上层产品格式集合改为组合控制crate摘要与数据库/分页向量实际导出的格式身份，使用新的集合domain，避免旧标签生成相同身份。
数据库根当前由Engine私有`FORMAT_CONTENT`常量实际读写；新增只读摘要入口，直接对该常量作domain-separated摘要并供产品层使用，
不得另写一份`database-root major=1`字符串。此摘要仅标识根FORMAT合同，不冒充所有WAL、Storage、索引内部格式的全集。
WorkloadKey的profile版本与控制wire版本是不同概念，不能混为一谈。格式真实布局、CRC、BLAKE3、magic及既有payload均不变；
行为保持由golden字节/摘要与round-trip门禁证明。以后布局改变必须显式更新格式描述和golden，不自动猜测兼容性。

## 恢复前准入

`SoakStore`提供恢复前身份验证入口：取得既有control writer锁、重复核对namespace并读取验证过的PLAN/WORKLOAD后，
但在打开/清理AuthorityStateStore、协调pending、发布任何状态之前，调用一次只读typed准入函数。
基础`open`继续复用相同内部打开流程；产品supervisor使用准入入口检查本进程支持的格式集合，worker复用同一纯检查函数。
不得用上层无锁预读然后另行打开替代锁内检查，避免身份检查与实际恢复对象不一致。

准入函数不接收控制目录写能力，不执行推理、网络或耗时模型加载；错误保留稳定分类并释放锁。拒绝路径要求control目录内容与成员
逐字节不变，也不启动worker或打开Database；这不是对文件atime或所有只读metadata系统调用的零变化声明。

## 开发期现有计划

新集合摘要与旧硬编码摘要不同，旧不可变计划不得继续执行，不能原地改写PLAN/WORKLOAD或把旧认证证据冒充新格式身份。
没有正式release的本阶段不增加旧标签兼容分支：保留历史只读inspect/report能力及原始证据，新执行必须初始化新的run。
实际control wire没有变化，因此不能把这次身份修复描述成数据库格式迁移，也不能删除用户已有控制目录。

## 验证门禁

1. 描述表唯一性、固定顺序/长度、架构无关golden摘要；与真实编码器header及JSON envelope逐项对拍；
2. 所有现有wire round-trip、CRC/Hash/未知版本/长度拒绝测试保持通过，已有合法编码字节不变；
3. 旧标签摘要、任一成员版本/布局改变均改变组合身份；当前init/run/worker/report关联同一身份；
4. 有pending尾部、损坏/缺失状态槽的实际控制目录在格式拒绝时内容及成员不变、writer锁可重新获取；匹配格式仍可恢复；
5. 真实进程init/run/report E2E、10点状态发布故障矩阵及660场业务故障矩阵、全workspace、production、SDK/MCP和双架构检查；
6. 只证明元数据身份与拒绝合同，不关闭原生ARM64、物理HDD、真实24h/7d/30d或第八槽/完整production profile门禁。

该检查为固定九成员的O(1)CPU/空间工作，不增加payload全量Hash，不使用Merkle来掩盖版本来源重复问题；新增源码按职责拆分并保持
每文件小于3,000行。设计完成不计作实现或验收。
