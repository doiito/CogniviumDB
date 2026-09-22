# ADR-0244：只读副本索引增量容量耗尽的安全降级

- 状态：Implemented（本机持久卷定向测试和完整E2E通过；双原生与物理HDD认证独立待办）
- 日期：2026-09-22
- 关联：ADR-0240、0241、0242、0243

## 1. 故障与边界

持久卷长流程E2E在有效备份生成只读副本后，索引artifact已验证但活动BM25索引的
`max_overlay_documents=1`不足以回放后续合法提交。可写Engine已把此类
`INDEX_DELTA_LIMIT`标为rebuild pending并改用权威数据路径；只读Engine把所有
catch-up失败一概当成artifact损坏，导致整个副本无法启动。这混淆了容量降级和完整性失败。

## 2. 裁决

仅当持久artifact已完成摘要、目录绑定和provider验证，且后续catch-up/verify的
明确错误码为`INDEX_DELTA_LIMIT`时，只读模式可以沿现有受预算的fallback路径继续：
保留权威状态、记录degraded/rebuild-pending及reason、绝不隔离或改写artifact。
其他artifact打开/验证错误、未知catch-up错误、内存预算不足和权威状态损坏依然失败关闭。
该分类封装在`PersistentOpenFailure`内，由各索引启动分支统一调用，避免散落字符串判断。
只读路径不得启动自动重建，也不得改变源文件；恢复正常须由可写owner重建并发布新generation。

## 3. 验收

持久盘构造合法低overlay artifact与后续两次索引增量：可写源重启维持降级语义，
只读副本重启可服务权威查询，报告`INDEX_DELTA_LIMIT`且artifact字节不变；
损坏artifact、资源不足和未知错误继续失败关闭。长流程E2E应通过最后的
backup→replica-seed→只读服务步骤。系统调用级零写入和跨架构认证仍是独立门禁。

## 4. 结果

持久卷定向测试构造合法BM25 artifact及两次超限delta，确认只读打开报告
`INDEX_DELTA_LIMIT`降级、权威Claim查询仍正确、artifact不隔离且数据库目录树逐字节不变。
完整本机E2E已重跑通过最终backup→replica-seed→只读服务和写入围栏；第一次失败的
数据库及日志保存在本机`target-test-data/`以便复核。该结果不替代repair候选失败分支的
全线程系统调用零写入证明或原生ARM64/HDD性能认证。
