# ADR 0325：Format 1.3 对抗性格式变异门禁

- 状态：Accepted
- 日期：2026-09-28
- 依赖：ADR-0320、ADR-0321、ADR-0324

## 背景

Format 1.3 的六文件生成、完整语义 scrub、查询、备份恢复及发布故障矩阵已经接通，但固定损坏样例不能证明解析器面对
未知字节组合、长度极值和文件拓扑变异时始终失败关闭。仅篡改文件而保留旧 Manifest 摘要也没有足够证明力：这类样本会在
通用全文件 BLAKE3 校验处提前失败，无法覆盖模型、数据页、Point Route 和 Partition Directory 的内部 CRC、长度、顺序与
跨文件约束。

## 决策

新增独立的 format 1.3 对抗性变异集成门禁，并保持生产代码不含测试分支：

1. 健康语料必须由真实 `IndexProvider -> ExternalIndexBuilder -> LocalArtifactStore` 在仓库所在持久文件系统生成，包含真实
   centroid partition model、segmented RaBitQ4 model、FP32/量化数据、Point Route 和 Partition Directory 六个文件；健康
   range snapshot 必须先通过 provider open 与完整验证。
2. 每个内部格式变异都重新计算被改文件的 `ArtifactFile` BLAKE3、文件长度、Manifest总长度及Manifest摘要，使通用artifact
   scrub接受外层信封，样本真正进入format 1.3内部规划、解析或跨文件语义验证。另保留外层元数据不一致样例，单独证明
   通用信封仍失败关闭。
3. 六个文件逐一覆盖：header前缀/中部/尾部和payload的分层单bit翻转；空文件、首尾截断、单字节与块扩展；header内按
   对齐位置写入`0`、全一、符号边界和大长度模式；固定seed伪随机位置/bit与随机内容替换。再覆盖缺失、额外、重命名和
   不同格式文件互换。
4. 每个宣称为损坏的样本必须实际改变规范字节或拓扑，且必须由provider open拒绝；用`catch_unwind`把panic与普通错误分开，
   禁止以测试panic冒充正常拒绝。测试source累计读取调用与字节数，并设置相对健康制品大小的硬上界，防止恶意长度引起
   无界重读；正常错误不得泄漏到后续样本，每个case使用独立不可变snapshot。
5. 随机序列使用仓库内固定算法和固定seed，不依赖平台PRNG，确保x86-64与ARM64得到相同语料和case标签；环境变量只允许
   在本地/定时任务增加seed和轮数，不得削减CI内置语料。

## 模块与资源边界

变异器、规范Manifest重建器、计数range source和case生成器放在独立integration test文件，避免继续扩大生产模块和既有大型
测试文件。单个样本长度受健康文件大小和固定小块上限约束，不根据恶意声明分配；读取上限由测试source在I/O边界执行并在
case结束后断言。测试中的字节变异在内存完成，但健康语料生成与Store发布使用持久目录；本门禁是解析安全性证据，不冒充
物理HDD性能认证或覆盖引导式长期fuzz服务。

## 验收

- 健康六文件语料可打开，所有分层、长度、字段、随机内容和文件拓扑变异均实际命中并稳定拒绝；
- 所有case无panic、无超限读取，错误码非空，固定seed重跑得到相同case数与语料摘要；
- 独立测试、完整paged-vector crate、strict Clippy、源码行数、正式文档及x86-64/ARM64编译门禁通过；
- 验证记录明确区分确定性对抗门禁、长期覆盖引导fuzz和物理设备性能，未执行的门禁不得宣称完成。
