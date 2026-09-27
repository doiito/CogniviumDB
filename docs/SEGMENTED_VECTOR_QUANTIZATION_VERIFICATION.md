# 分段向量量化 Foundation 验证

日期：2026-09-27。范围：ADR-0296 的 provider-neutral SPI、共享模型 Extended RaBitQ
4/7-bit provider、portable model/page artifact 与查询内核复用。分页向量 1.2 的物理文件和
生产查询规划不在本阶段完成范围内，因此本记录不宣称 HDD 冷层已经启用。

## 已验证合同

- `ReplayableVectorSource` 固定 shape，并要求每次从 ordinal 0 顺序发射；漏报、多报、乱序、
  dimension 和非有限值失败关闭。
- model 与 page 分离：中心、确定性旋转和训练计数只存在于共享 model；任意数量的有界 page
  绑定 model BLAKE3 digest，不允许页内重新训练。
- prepared query 是 model-bound 的类型安全 opaque state；中心化/旋转只做一次，page 扫描以
  零序列化、零重复解码的 downcast 复用。provider、format、dimension、metric 或 model digest
  任一不同即拒绝。
- model/page 都使用固定 little-endian header、分 section IEEE CRC 与 BLAKE3；打开先校验长度、
  shape、整数溢出、有限值、误差项和 identity，再复制常驻状态。
- 4/7-bit page 复用已经审计的 portable/Auto 查询内核。相同 model/page/query 下 AVX2 Auto
  与 portable 的全部估计和误差逐 bit 相同。
- train、model open、page build 与 page open 分别公开 peak/retained 内存合同；测试逐一证明
  实际 artifact/常驻容量不超过声明。
- registry 非替换注册，缺失 provider 与重复 provider 使用稳定错误失败关闭。

## 自动化证据

`cargo test -p cognivium-index-api -p cognivium-vector-rabitq --all-features` 当前执行
29 项 API 测试和 24 项量化测试。新增覆盖包括 L2/Cosine、65→128 padding、空/多页、一次
prepared query 跨页使用、预算少一、越界 ordinal、CRC/digest 每类损坏、错 seed、错 model、
portable/Auto 对拍和内存合同。

冻结的跨架构 artifact BLAKE3 如下；任何格式变化必须升级 provider format并保留旧 reader：

| bits | model | 5-vector page |
|---:|---|---|
| 4 | `c2df3f42bcc4ef16b792ff0565f56c56fadb1733acb022e229582d53118f9044` | `b01faa16d4899520ea61014bc028e096b32d31282d076b00f02ee9e592a61fc7` |
| 7 | `ba0419cbc430ace22072880af7a8db9f0022682f890f14a1dd8485faffa84f9d` | `4e52d07ae1831bd94436a2f3785445811fa28351c28a395c4bc19c3a6218eae4` |

## 尚未关闭

- 分页向量 1.2 的 model/code-directory/code-route/code-data 流式构建、range open、顺序租户
  扫描和现有 FP32 routed rerank 集成。
- External final run 的可重放训练/分页编码、workspace/final 文件数与容量计划，以及失败不发布。
- 领域金标 Recall@K/oversampling 激活阈值、百万级峰值 RSS、物理 HDD cold/warm/mixed I/O
  放大和前台/重建干扰。
- 原生 ARM64 model/page golden、NEON bit-exact、完整 E2E 与性能；cross compile 只能证明依赖图。

在这些门禁完成前，新 provider 是可复用 foundation，不作为分页冷层默认或用户可配置生产路径。
