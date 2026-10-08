# ADR-0410：区分物理保护与eager快照准入的内存边界

- 日期：2026-10-08
- 状态：4bd27c4e先行设计后0832a2f8实施；原失败精确复核及52c4b019完整artifact93项通过，生产费用/cap不改
- 输入：组合2a542f1e；ADR-0408模块首轮88通过/1失败/4忽略，runner终态101

## 实际失败

process-l2.0HlTfRLQ已经11:00:31 UTC退出101，源码/五个实际程序摘要终态复核
通过。新增正常释放、process::exit及SIGKILL三个真实父用例通过；子harness
明确忽略，未计额外覆盖。模块唯一失败是原eager内存夹具：它只给旧Manifest
工作费用，新增generation guard先占父池，导致Manifest读前拒绝，而旧断言
要求实际读取1257字节清单。后续file-lock/backup/runtime/Engine/strict/cross
未执行；不将88通过宣称整个模块通过，不重启原runner。

## 修正设计

生产费用和上限均不改，只把原夹具的三个阶段明确区分：

1. 原1字节拒绝保留，增加guard/Manifest/snapshot准入都是0，数据字节为0。
2. 从实际generation路径调用真实guard费用算法；父池仅给guard+Manifest
   工作费用，必须读完整Manifest后在snapshot准入拒绝，无payload字节，
   guard准入1/Manifest1/snapshot0，错误后父池归零。
3. 健康eager打开的瞬时费用是guard+snapshot，retained费用仍是原snapshot；
   guard在全部payload校验完才释放。以实际瞬时费用减1再证明拒绝，不
   临时绕过费用；恰好瞬时费用成功并要求peak相等，clone不重复占费，
   最后owner销毁归零。不能将父池增长冒充生产内存优化。

先提交设计再改该单元。L1只跑原失败及夹具边界；确认后只补未执行的
L2模块/消费者/strict/cross，同源码真实身份绑定。上轮已通过且未受影响
的进程/发布故障无需立即全部重跑；新组合最终稳定批次L3仍必须执行。
不改默认并发/预算/期限，不删除原失败记录，不宣称双原生/HDD/N通过。
