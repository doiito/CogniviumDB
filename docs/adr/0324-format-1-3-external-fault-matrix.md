# ADR 0324：Format 1.3 External 全链路故障矩阵

- 状态：Accepted
- 日期：2026-09-28
- 依赖：ADR-0320、ADR-0321、ADR-0322、ADR-0323

## 背景

Format 1.3 的各个底层构件已经分别覆盖写入错误、panic、进程退出、损坏与重试，但默认格式切换要求证明真实
`IndexProvider -> ExternalIndexBuilder -> ArtifactStore -> range open`组合链路也保持同样的原子性。仅把六个文件分别测通，
不能证明多轮run、双模型训练、locality sort、复合FP32/Point Route、Partition Directory、最终readback和Manifest发布之间
不存在资源或可见性裂缝。

## 决策

新增独立黑盒集成测试，不在生产实现中加入故障分支。测试使用可复用的source/workspace装饰器包裹真实format 1.3
External builder，并在仓库所在持久文件系统创建Store：

1. 正常代际必须实际产生多run、至少一次merge和恰好六个最终文件；发布后执行range open、FullArtifact验证和KNN，
   以结果摘要冻结旧代际可读性。
2. 先以无命中的装饰器校准真实调用拓扑，再对source、scratch write/read/remove和final write/open/read注入稳定error；
   高基数read/source覆盖首、中、末位置，有限生命周期调用覆盖每个实际occurrence，六个final逐个覆盖，并覆盖
   scratch/final partial write与corrupt read。当前链路直接持有scratch写入返回的source，不发生冗余`open_scratch`；若后续
   实现引入该调用，校准矩阵会自动将其纳入error、panic和进程退出case。
3. 每个error必须命中一次、不得出现Manifest可见性、不得遗留私有staging或设备容量预留；旧代际查询摘要保持不变，
   同generation无故障重试成功。
4. 每个phase至少覆盖一次panic。`catch_unwind`后验证同进程资源释放、失败代际不可见、私有staging清空和重试成功。
5. 对source、scratch生命周期和全部final生命周期覆盖独立子进程退出。父进程重新打开Store触发私有namespace协调，
   证明失败代际不可见、staging清空、容量可重新预留，随后以同generation成功发布并重开查询。
6. 故障装饰器只能依赖通用Index SPI，不识别六文件内部算法或provider ID；因此后续替换partition/quantization算法时，
   原子性合同继续复用。

## 资源与测试边界

组合测试使用小数据但通过受限run形状强制真实spill/merge，不使用内存文件系统，也不把它冒充物理HDD性能认证。
每个case使用独立generation；进程退出case使用独立持久目录，避免跨case协调状态相互掩盖。底层逐系统调用故障测试继续保留，
本矩阵负责组合所有权、可见性、旧代际隔离和可重试性，不重复模拟操作系统块设备故障。

## 验收

- 所有声明case均证明故障实际命中，禁止“未到达故障点却返回其他错误”的假阳性；
- error、panic、process-exit三类矩阵均通过，且旧代际查询摘要不变；
- 重试后的代际通过六文件Manifest、range open、FullArtifact验证和KNN；
- strict Clippy、完整工作区测试、源码行数、正式文档及x86-64/ARM64编译门禁继续通过。
