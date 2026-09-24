# ADR-0276：可注册逻辑顺序索引 Provider 与算法选择

- 状态：Implemented；物理HDD与原生ARM64认证开放
- 日期：2026-09-24
- 关联：ADR-0274、0275

## 1. 问题

`index-ordered`已经用对象安全的`OrderedIdentityDirectory`隔离查询执行与目录布局，但Engine启动仍直接调用
`OrderedIdentityIndex::rebuild_fallible`和`empty`。因此接口在读取和增量更新处可替换，构建入口却不可注入，
部署也不能显式选择算法。这不满足索引算法可扩展的架构目标，并使未来的分页B-tree、磁盘LSM或混合Provider
必须修改Engine业务代码。

目录是非持久、可由authority重建的advisory index，但算法身份仍必须稳定可观测。否则一次配置漂移可能只表现
为性能变化，运维无法从指标判断实际运行实现，也无法在创建数据库目录前拒绝未知Provider。

## 2. 决策

在`index-ordered`中增加以下独立边界：

1. `OrderedIdentityProviderKey`由稳定Provider ID和非零版本组成，负责语法、排序和相等性；内置实现固定为
   `builtin.ordered.persistent-avl@1`。
2. 对象安全的`OrderedIdentityProvider`只负责用调用方传入的`SharedMemoryBudget`创建空目录或从fallible身份流
   重建目录。Provider不得读取Engine State、WAL、Storage路径、查询语法或环境变量。
3. `OrderedIdentityProviderRegistry`以完整key注册不可变`Arc<dyn OrderedIdentityProvider>`。重复key、空注册表、
   未知key及Provider返回不同key的目录均失败关闭；注册表没有替换或删除接口。
4. `DatabaseRuntime`持有可注入注册表，默认注册内置Provider。`DatabaseConfig`和daemon CLI显式选择完整key；
   Engine在创建数据目录、打开WAL或读取authority前完成查找，因此拼写、版本或部署缺失不会产生磁盘副作用。
5. Engine只把authority身份的fallible iterator、head和受治理子池交给所选Provider。ADR-0275的retryable启动降级
   必须调用同一Provider的`empty`，不能暗中切换回内置算法；non-retryable错误继续阻止开库。

## 3. Provider合同

Provider创建的目录必须满足现有SPI全部语义，并额外满足：

- `snapshot()`报告的Provider key必须与注册key逐值相等；Engine在安装前复核；
- rebuild成功时水位精确等于请求head，empty水位必须为0，失败不得发布部分目录；
- 全部常驻和路径复制内存只能由传入的共享预算拥有，不能创建无治理旁路；
- commit只允许连续推进，同水位重放必须校验身份，固定snapshot不得观察后续更新；
- `(domain, tenant, logical_id)`的字节升序、exclusive lower-bound、visitor早停和`exhausted`语义与算法无关；
- 容量或暂时资源拒绝标记retryable，身份、顺序、水位、算法身份或锁合同错误标记non-retryable。

V1不向Provider传递任意配置bytes，也不持久化目录制品。需要配置或磁盘格式的算法必须另行版本化配置摘要、制品
Manifest、校验打开和迁移合同，不能复用本ADR的进程内选择冒充持久兼容。

## 4. 配置与可观测性

daemon增加`--ordered-identity-provider` / `COGNIVIUM_ORDERED_IDENTITY_PROVIDER`，语法为`id@version`，缺省
`builtin.ordered.persistent-avl@1`。配置解析拒绝缺失分隔符、空ID、零版本、前后空白、控制字符和超长ID。

`MetricsSnapshot`增加`ordered_identity_provider_id`和`ordered_identity_provider_version`。这两个值来自已安装目录
快照，而不是原始配置；现有availability、水位、entries、内存和降级计数保持不变。指标不包含tenant、query、
logical ID或token等高基数标签。

## 5. 验证门禁

1. 注册表覆盖重复、未知、空、锁错误以及完整key区分；内置key和目录报告一致。
2. 注入使用不同key但复用合同实现的测试Provider，证明Engine启动、在线commit、streaming和metrics都经过选择的
   Provider；未知key必须在创建数据库目录前失败。
3. 恶意Provider返回错误key、错误rebuild水位或错误empty水位时失败关闭；retryable rebuild降级仍使用相同key。
4. 现有目录tenant/domain/顺序/水位/旧root/容量失败测试及分页、重启、维护故障矩阵全部保持通过。
5. workspace全目标/全特性测试、strict Clippy、production build、HTTP E2E、正式文档、Rust 1.98.1和单文件
   3,000行门禁通过。

物理HDD、原生ARM64、持久目录算法和新SIMD/`io_uring`/Direct I/O策略仍需独立证据；注册能力本身不授权启用
任何未验证后端，也不把当前AVL实现写入公开查询协议。
