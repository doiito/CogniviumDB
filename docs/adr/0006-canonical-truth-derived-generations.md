# ADR-0006：Canonical truth 与 generation 化派生状态隔离

状态：Accepted

## 决策

Ontology inference 和 typed projection 均实现为无 I/O semantic kernel；Engine 只持久化不可变 schema generation、CAS activation fact、canonical document 与带 generation proof 的派生结果。Canonical document 是权威真相，派生结果可重建且不能反向修改它。

本体 profile 仅允许有界 named-IRI 规则并拒绝循环与预算溢出。Projection generation 必须在固定 snapshot 完成 shadow build，只有零失败的 `ready` generation 才能原子激活；旧 generation 保留以支持 A/B 和回滚。

## 理由

把推理或物理字段直接写回原始语义会丢失来源、阻碍规则升级回放，并使失败产生半更新。不可变 generation 和 proof 使每个派生值能追溯到 canonical dataset、规则、Ontology 与提交序列；shadow build 与 CAS 可阻止未经验证或并发覆盖的规则上线。

## 后果

同一 canonical document 可能对应多个 generation 的派生行，需要额外存储和回收策略。Projection 失败时 canonical write 仍可成功，调用方必须检查 projection status。扩大规则能力必须同时更新 compiler、资源预算、恢复兼容和确定性回归，不能引入任意脚本执行。
