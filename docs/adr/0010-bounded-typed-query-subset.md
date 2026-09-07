# ADR-0010：通用查询采用有界 typed 子集和独立物理计划

状态：Accepted

## 背景

直接扩大字符串 parser 容易让 alias、tenant、时间和关系方向绕过安全检查；把算法选择编码进 AST 又会使兼容性和 plan digest 不稳定。无界路径和无限制 join 在单机服务中无法提供可验证的资源上限。

## 决策

查询先绑定为带 alias/type/relationship/hop 的 typed AST，再生成强制 tenant/time/policy 算子的逻辑计划，最后由 tenant-safe 统计选择独立物理计划。首版关系查询只接受白名单关系、最多两个显式节点和 1..8 的有界路径；聚合先支持 streaming `COUNT`。不支持语法 fail-closed。

## 结果

该选择牺牲一次性覆盖完整语言的速度，换取确定性计划、安全过滤不可绕过、可执行的 deadline/内存边界，以及未来替换 join、adjacency 和索引算法的稳定接口。新增语法必须同时扩展 binder、逻辑计划、物理计划、执行预算和兼容测试。

