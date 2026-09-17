# Generation V2 与渐进Scrub原生互换验证记录

## 设计范围

[ADR-0232](adr/0232-generation-scrub-native-interchange-gate.md)定义独立于通用backup和replication package的generation-scrub bundle。它要求对端原生consumer完整验证V2 Manifest、Merkle sidecar和payload，并从producer耐久cursor的精确下一叶继续到完整周期。

## 当前状态

门禁源码与CI编排已经完成：

- producer通过正式store/runtime生成V2 Merkle generation，并把payload第一叶后的耐久cursor封入严格bundle；
- consumer先复核目录/文件类型与完整树摘要，再完整验证CURRENT，从叶1精确续扫至cycle完成并重开cursor；
- 本地测试覆盖round-trip、同架构、payload/cursor/control损坏、额外文件与symlink；3项执行通过，2个原生入口按设计ignored；
- `replication-local`全目标92个库测试、generation互换3项、既有package互换2项通过；production profile的generation互换3项通过；
- workspace all-targets/all-features测试、production profile全目标构建、workspace strict Clippy、gate-tool、shell语法、formal与architecture门禁通过；测试文件659行；
- CI两个quality producer、两个反向consumer及7天receipt artifact已经形成失败关闭DAG。

当前执行环境是原生x86-64，但上述本地round-trip为显式模拟来源标签，只验证门禁代码。没有原生ARM64 bundle和双向receipt，因此不能记为双架构认证通过。

## 开放门禁

- 最终提交原生x86-64和ARM64各自产生bundle；
- ARM64消费x86-64 bundle、x86-64消费ARM64 bundle并保存严格receipt；
- 独占物理HDD的渐进scrub性能认证，作为与格式互换分离的门禁。
