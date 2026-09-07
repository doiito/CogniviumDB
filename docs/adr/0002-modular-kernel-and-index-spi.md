# ADR-0002：模块化内核与 Index SPI

状态：Accepted

## 决策

产品采用 Rust workspace 和端口/适配器架构。事务、知识、策略、查询分别拥有稳定语义；具体存储和索引由 registry 注入。索引统一使用 IndexProvider、Index、IndexBuilder、CandidateSet、generation、watermark 和 lifecycle，查询模块不依赖具体算法 crate。

公共工具拆为 common 和 types：前者只含与业务无关的可靠性原语，后者只含稳定跨域类型。Engine 是唯一组合根。

## 原因

索引算法、数据规模和硬件持续变化。如果算法类型泄漏到事务、查询 AST 或 API，替换算法会修改全栈并增加快照不一致风险。窄 SPI 使算法可替换，同时把 MVCC、ACL、时间和知识真值留在唯一权威路径。

## 后果

新增模块必须维护 contract tests 和 capability negotiation。批次接口与计划期绑定用于控制抽象开销。任何绕过 registry 或权威输出复核的优化均是架构违规。
