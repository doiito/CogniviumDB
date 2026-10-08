# 借用式回收窗口验证

- 日期：2026-10-09；独立分支，未合入主线
- 设计：392e8972 / ADR-0418；实现与测试：b4c07951；Debug修正：2fc3871a
- 状态：本报告绑定两个Catalog与共通分页基础；后续Engine接线见[全局债务验证](ENGINE_GLOBAL_ARTIFACT_DEBT_VERIFICATION.md)

证据根target/verification/adr-0418.catalog-windows.vJdgRv6b，实际handle97512
于2026-10-08 16:06:01 UTC退出101。fmt/build、新增6+4+3项、排除新增项后的
三个模块72+16+49项通过，共150通过/4忽略；strict因公开请求缺少Debug失败。
2fc3871a只给三个请求类型增加Debug，不改行为、布局、测试或算法。

补缺根adr-0418.strict-completion.1U0BAcYI，实际handle40653于16:09:29 UTC
退出0：三个crate all-targets/all-features严格检查、架构、正式文档通过。
没有重跑150项，没有将补缺源码冒充原测试源码。原三程序、冻结源码及runner
SHA终态复核通过，补缺stages.log SHA为
5f53479a7da4b3733c109bab11c7d3ef2abf3b49f586b03f21a8293f116bdeb4。

真实程序SHA依次为：
common 656ef61279531da20951004989591d446efd0f9f27107d9f95b8239149fa736f；
Index a487a22023d51c13afd671a06f12be97cc457cdbf5c73bf225c0da3c035bdcb4；
Retention 04bb7efca7709b4a5db757cf75837cd7366ed001bc9236fb2d9ade24d3477452。

覆盖固定upper、持续追加、零匹配续页、256上限、完整context与实例身份、
原父内存与candidate守恒、错误/unwind释放、锁busy、64KiB config不克隆、
借用digest指针与实际权威枚举对拍。游标不提供lease或生命周期写授权。
Rust1.98.1/固定GCC、jobs2、持久ext4和8GiB保护保持；未使用云端。
无Engine接线、全workspace/L3、原生ARM64、物理HDD、性能或全产品完成证据。
原主线1ms及Retired默认并发超时、公开控制、bounded purge和全部N仍开放。
