# ADR 0289：完整 P0 向量距离与显式归一化语义

- 状态：Implemented（软件证据通过，硬件认证门禁开放）
- 日期：2026-09-25
- 关联：方案 16.1～16.7、ADR-0082、ADR-0278、ADR-0288

## 问题与目标

当前向量栈已支持 Cosine、L2、Poincaré 和 Lorentz，但原始 P0 距离合同还要求 L2-square、Inner Product，
并要求 representation 明确声明 normalize-on-write 或 query-time。若归一化仅作为模型侧约定而不进入规范配置、
artifact 身份和查询执行，两个数值相同但预处理不同的 generation 会被错误混用；若把 Inner Product 强行包装成
非负距离，也会破坏负向量、零向量和最大内积排序。

本 ADR 完成 P0 距离语义，不改变知识身份、租户/ACL 权威复核或索引水位。目标是让热图、精确重排、分页冷层、
delta 和 correctness oracle 对同一配置给出相同 score bit、稳定 ResourceID tie-break 和相同失败边界。

## 公共模型

`VectorMetric` 兼容追加：

- `l2`：欧氏距离，score 为负距离；
- `l2_squared`：欧氏距离平方，score 为负距离平方；
- `cosine`：余弦距离，score 为 `1-distance`；
- `inner_product`：ordering distance 为负点积，score 为点积；
- `poincare`、`lorentz`：保持现有精确测地距离和负距离 score。

Inner Product 的 ordering distance 可以为负，不把它描述成满足非负性或三角不等式的数学 metric。公共 SPI 继续用
“值越小越近”的 ordering distance 供图候选算法使用，同时提供独立 score API，避免调用方重复或反向两次。

新增稳定枚举 `VectorNormalization`：

- `none`：写入和查询均保持输入坐标；
- `on_write`：进入 build/apply 前对持久向量做单位 L2 归一化，查询保持原值；
- `query_time`：持久向量保持原值，每次查询在任何候选 I/O/遍历前归一化一次；
- `on_write_and_query`：持久向量与查询均归一化。

双曲坐标只允许 `none`，不能把单位欧氏归一化冒充流形投影。所有欧氏/内积 metric 均允许四种策略，因为归一化对
L2 几何和 Inner Product 分数具有不同但明确的业务语义。零范数只能在不要求归一化的 L2/L2-square/Inner Product
中出现；Cosine 或任何需要归一化的路径拒绝零范数。

## 模块和执行边界

`vector-metric` 继续作为数值信任边界，并增加：

- 单次、确定性的 FP32 单位归一化 helper；
- stored/query 两个角色化 preparation API；
- 对已声明 on-write 的 artifact 向量执行单位范数复核；
- L2-square、Inner Product 的 scalar 与 little-endian 页字节 authority kernel。

底层 `exact_distance` 不隐式改变输入，归一化只能通过角色化 API 发生。这样 stored↔stored 构图不会错误套用
query-time 策略，query↔stored 又能保证热图和最终重排使用同一个已准备查询。

ANN build/apply 在计算摘要和写 artifact 前执行 stored preparation；查询在调用候选图前执行 query preparation，并把
同一 buffer 传给精排。图算法只接收已准备的持久点和已准备查询。分页 buffered/external build、overlay apply 和页写入
遵循同一 stored preparation；resident、overlay、页扫描和 candidate rerank 复用同一 prepared query。

量化 capability 对新增 metric 默认失败关闭。只有量化 artifact、估计公式、质量和排序差分均明确声明支持后才能启用；
L2 与 L2-square 排序单调等价也不能省略持久 metric 身份和最终精确 score。

## 格式与兼容

- `AnnConfig`、`PagedVectorConfig`、`VectorBuildSpec` 增加 serde 缺省为 `none` 的 normalization；旧配置规范化后保持旧语义。
- 图 artifact 写新 header 版本，显式编码 metric、曲率和 normalization；v1/v2 只读时映射为 `none`。
- ANN vector authority table 与图保存完全相同的 prepared stored bits，摘要继续交叉绑定。
- 分页 metadata/config digest 绑定 normalization；data metric tag 兼容追加 L2-square/Inner Product。
- External scratch header 绑定 normalization，未知 tag、非 canonical 保留字或 config 不一致均失败关闭。
- 旧 Cosine/L2 的公开 score、artifact reader 和默认配置不得发生语义漂移。

## 数值、安全与资源不变量

- 所有输入拒绝 NaN/Inf、空维度、维度不等和算术溢出；点积及平方和用 `f64` 固定顺序累积。
- 单位归一化先以 `f64` 求范数，再一次性写入 canonical FP32；artifact 打开用适合 FP32 舍入的固定容差复核。
- query-time 归一化内存必须在首个候选遍历或页 I/O 前准入；每次请求最多拥有一个 prepared query buffer。
- build/apply 的 normalized vector 由现有 Provider memory owner 计费，不增加未治理的全量副本。
- score 必须有限；Inner Product 不进行任意 clamp，溢出稳定失败。
- tenant、snapshot、ACL、delete 和 authority rerank 规则不因 metric 改变。

## 验收

1. 解析值、负/零点积、L2 与 L2-square 单调排序、四种 normalization 角色语义及非法组合测试通过。
2. ANN/图对新增 metric 与非默认 normalization 完成 build/open/search/verify、recall gate、delta 和旧 header 兼容。
3. 分页 provider 完成 buffered/external build、range-open、exact scan/rerank、overlay、重启和 scalar/byte bit 对拍。
4. artifact/config 错配、非单位 on-write payload、未知 tag、零范数和量化不支持均在返回候选前失败关闭。
5. workspace test、strict Clippy、架构/正式文档、单文件 3,000 行门禁通过。
6. 性能报告在持久路径比较 Cosine/L2/L2-square/Inner Product，明确 cache、介质和 physical-read 证据；原生 ARM64、
   物理 HDD 和领域 Recall/NDCG 未取得真实证据前，组合需求保持 `Partial`。

## 实施顺序

1. 先实现并验证独立 metric/normalization authority；
2. 再升级公共 SPI 与格式兼容 decoder；
3. 接入图 ANN 和精确 authority table；
4. 接入分页 buffered/external/delta/query 路径；
5. 补量化 fail-closed、差分、持久性能和全工作区门禁；
6. 最后更新 README、需求矩阵和验证报告，不以设计文件本身宣称功能完成。
