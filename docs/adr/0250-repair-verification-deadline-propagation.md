# ADR-0250：repair只读Engine校验的截止时间传播

- 状态：Partial implementation；verify内部阶段已共享绝对deadline，打开/单页CPU仍待认证
- 日期：2026-09-22
- 关联：ADR-0238、0243、0247、0248、0249

## 1. 问题和边界

repair候选虽然把绝对deadline注入设备操作观察者，但`Database::verify()`为索引scrub
另建deadline；Storage全量校验、隔离观察到期表检查、WAL/pack历史重放仅在设备I/O
准入时受外层限制，内存循环未检查同一绝对截止时间。因此不能把函数调用前后两次
检查称为全链路门禁。

增加`Database::verify_with_deadline`的显式只读调用路径，保留普通`verify()`的原有
索引scrub配置语义。受限路径在固定顺序的阶段边界检查绝对deadline；索引预算使用
`min(请求deadline, 配置scrub超时)`，每个索引完成后复核；Storage活跃base/run逐成员
检查，隔离观察与到期表逐对象/批次检查，WAL/pack每条持久记录回调检查。下层
已经按同一操作observer在每次设备I/O准入时检查deadline。任何过期返回明确的
`DeadlineExceeded`或同义稳定码，绝不退化为索引缺失或数据损坏。

## 2. 模块化与安全性

Engine的限时入口只编排校验阶段；Storage提供`verify_active_files_with_deadline`，
并保留现有不显式限时入口。恢复历史使用可选deadline参数贯穿已有流式visitor，
避免复制整条WAL/pack扫描实现。内部的序列化、单个大页解码及操作开始时的Engine
打开仍需独立粒度和资源计量认证，本ADR不声称时间完全硬实时。受限入口被repair
核心预检调用，不更改可写恢复或普通用户校验的默认行为。

## 3. 验收和剩余门禁

本机持久卷真实backup→seed已验证有效deadline下结果和候选字节不变，过期deadline
在进入昂贵阶段前失败；单元测试用故意超时返回的索引provider验证scrub后必须
拒绝，且Storage与观察到期表的过期入口直接拒绝。WAL/pack每记录检查已接入，
但其独立故障注入测试仍待补。完整metadata/直接I/O归属、单页/解码CPU
可抢占性、打开阶段逐循环deadline和实际repair发布/恢复适配仍需后续完成。
