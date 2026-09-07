# ADR-0004：查询编译流水线与 fail-closed 子集

状态：Accepted

## 决策

查询语言采用独立 parser/binder/logical-plan crate；Engine 只执行已经绑定并经过策略重写的计划。首版公开单节点只读子集，并对所有未支持语法显式拒绝。认证 tenant 不进入可由用户覆盖的 parameter map。

## 理由

把字符串直接翻译为现有 REST 调用无法证明参数类型、双时态、权限重写和预算不变量，也无法形成稳定 Explain。独立 AST 与 logical operator 为标量、全文、向量、图和未来列式后端提供共同优化边界，同时避免查询前端依赖具体 provider。

## 后果

首版语言兼容面较窄，但每个已声明语法都有 parser、binder、policy、执行和 E2E 证据。后续扩展必须更新语法支持矩阵与兼容测试；未知语法继续 fail-closed。
