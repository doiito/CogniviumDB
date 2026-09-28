# Format 1.3 External 全链路故障矩阵验证

- 日期：2026-09-28
- 设计：[ADR-0324](adr/0324-format-1-3-external-fault-matrix.md)
- 范围：真实Provider、External builder、持久Store、六文件readback、Manifest发布、range open与KNN

## 测试拓扑

测试在仓库所在持久文件系统创建独立Store，使用真实centroid partitioner与segmented RaBitQ4。九条向量记录各携带
2 MiB不参与索引的输入文本，使正式16 MiB run池实际产生至少两个spill run和一次merge；因此故障矩阵不是空输入或
单run捷径。正常代际必须满足：

- External receipt报告多run/merge，Manifest恰好包含六个最终文件；
- 发布后range open先执行FullArtifact验证，再完成真实量化候选扫描和FP32重排；
- 旧代际查询结果摘要在每个失败case前后完全相同。

矩阵先用不会命中的occurrence校准真实调用拓扑，再生成case。当前成功路径包含六次final write、八次final reopen；后者
包括FP32与量化data在Partition Directory构建时的再次重开。builder直接保留scratch写入返回的受治理source，因此
`open_scratch`为零；如果实现将来引入该调用，动态校准会自动把它加入三类矩阵。

## 覆盖与不变量

- Error：source与高基数read覆盖首/中/末；scratch write/remove、六个final write和全部final reopen覆盖每个实际
  occurrence；scratch/final write另覆盖partial write，scratch read覆盖瞬时损坏，final read在完整语义读取处覆盖损坏。
- Panic：对每个实际存在的source/scratch/final phase注入一次unwind并验证RAII释放。
- Process exit：每个有限生命周期occurrence及高基数phase的首/中/末均在独立子进程退出；父进程重新打开Store完成
  私有namespace协调。
- 每个失败必须实际命中，失败generation不可见，staging仅保留布局标记，设备容量预留归零，旧generation仍可重开查询；
  随后使用相同generation无故障重试，必须重新产生六文件并通过FullArtifact与KNN。

页长度探针会先读取固定前缀、再读取并完整校验整个页面。通用瞬时损坏器固定翻转一次读取的首字节；若该字节属于探针
中未消费的区域，随后完整页读取不受影响，成功并不代表制品损坏被接受。因此I/O错误仍覆盖所有首/中/末边界，而
`CorruptRead`只选择其首字节必然进入CRC/BLAKE3或语义解析的完整读取点。

## 自动化证据

```text
cargo test -p cognivium-index-vector-paged --test format_1_3_fault_matrix
```

error、panic、process-exit测试分别通过；独立子进程以专用退出码证明故障到达，而不是用普通测试panic冒充断电边界。
目录不使用`/tmp`或`/dev/shm`。该结果关闭软件组合故障矩阵，不替代真实ENOSPC、块设备断电、物理HDD性能、长稳RSS或
原生ARM64互产互读认证。
