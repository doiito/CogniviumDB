# Paged Retention测试负载隔离诊断

- 日期：2026-10-12
- 设计：[ADR-0488](adr/0488-paged-retention-test-load-admission.md)
- 冻结程序SHA-256：`01b477fa6eb6df874f93260faf78b0d03003c864d7b08036da49bba12e1076c5`
- 结论：原1秒期限语义隔离通过；完整harness失败属于test-only负载竞态

唯一证据根为`target/verification/adr-0488-diagnosis/isolated.T5Cuyr4k`，runner
SHA-256为
`05fce278e4b7677d22e0f610bc1ef56ddfdbe973dd2bbd3bcb361eee4937b391`。
控制HEAD/tree为`96c32cc8`/`b402942f`，相对产品候选`17ee06f8`非文档零差异。
runner没有重编译或传测试线程参数；持久ext4 TMPDIR、8 GiB guard和既有
`COGNIVIUM_RETENTION_STAGE_TRACE=1`开启。

23:16:00 UTC起三个10秒样本的full avg10/avg60均为0/0。23:16:21开始一次
精确测试，23:16:24退出0；1通过/0失败/0忽略、128过滤，harness 2.18秒，
runner wall 3.036秒，最低可用209,390,297,088字节。

| variant | scope→第5次scan | 抵达剩余 | 到期返回 | 收据摘要 |
|---|---:|---:|---|---|
| resident | 约10.2 ms | 989,806 us | `IO_OPERATION_DEADLINE` | metadata=3、data=0 |
| external | 约41.1 ms | 958,890 us | `IO_OPERATION_DEADLINE` | metadata=12、write=68 B |

两者`replay_wait_expired`时remaining均为0、source_calls均为5，随后
`recovery_complete`；没有期限续期或错误成功。runner、stage journal、stdout、
stderr、environment和终态manifest SHA-256依次为
`05fce278e4b7677d22e0f610bc1ef56ddfdbe973dd2bbd3bcb361eee4937b391`、
`47f1121bfde73e5099f48070ebc7f868db51bd6761255e854665bedb6ac13681`、
`c92785b904b1fb0c0163f5b3423c540f18839480f1e98faef9eff96d6146ca21`、
`3077916269185aaaee50510ffa185b8f9234a713cbc5f2cc9bb70b9d42ebd922`、
`9336b80757b5ad759590585d101ff07660241a4e0ec6a6bafe6db430d86e09d8`、
`d8abc41445e65033b0d1ef1a2b6f157a754141c2c512439e783452ad0538ca00`。

本结果只授权ADR-0488 B的test-only物理构建FIFO准入，不计L3通过，不允许
增加产品或测试deadline。0487失败、全部后续未执行阶段及N门禁保持开放。
