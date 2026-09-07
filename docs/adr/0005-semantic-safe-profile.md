# ADR-0005：离线安全语义处理 profile

状态：Accepted

## 决策

语义处理由无 I/O 的独立 crate 完成；事务路径只使用 tenant 已注册、内容寻址且已编译的 Context/Shape/Ontology。profile v1 拒绝远程 Context、blank node、递归 shape、脚本和未知关键字。canonical truth 与所有 generation proof 持久化，类型化投影保持可重建。

## 理由

运行时网络加载破坏可复现性并引入 SSRF、供应链和延迟风险。对未实现的复杂语义静默降级会改变知识含义；显式 profile 与 fail-closed 错误能保证已接受文档的语义稳定，同时为后续标准一致性扩展保留边界。

## 后果

首版不会接受所有合法 JSON-LD/Shape 文档。扩大支持面必须同时加入 compiler、预算模型、标准用例、恢复兼容和安全审计；不能仅放宽 parser。
