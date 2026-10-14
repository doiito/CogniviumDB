# 有界 OIDC Discovery/JWKS 授权来源验证

- 日期：2026-10-14
- 设计：[ADR-0512](adr/0512-bounded-remote-oidc-jwks-source.md)
- 实现提交基线：`d7c00aa9`及其后本验证批次
- 状态：scoped production E2E、最大配置非功能门禁与 ARM64 交叉门禁通过；完整产品 production certification 未完成

## 已验证实现

`cognivium-oidc-jwks`把严格配置、Discovery绑定、JWKS合成、HTTPS fetch SPI、刷新协调、双槽耐久
cache、调度和固定指标拆成独立模块。daemon 的第四授权源通过单独编排模块接入；请求路径只持有
`OidcMetricsAuthorizer -> ReloadableAuthorizer -> SignedTokenProvider`内存链，不持有网络客户端、
配置文件或cache锁。

启动和后台发布顺序均为：完整解析本地策略/CA → 全issuer获取并验证 → 合成现有`TrustSnapshot` →
0600 staging写入/fsync/严格readback/原子rename/directory fsync → 构造并切换provider。远端普通失败
只在双时钟陈旧窗口内保留最后良好快照；本地配置、CA、cache链或代次错误立即失败关闭。未知`kid`
只返回稳定拒绝，不缩短刷新周期或发起网络。

## 本机范围结果

规定Rust 1.98.1和`/usr/local/gcc-14.2.0`原生工具链下：

- `cognivium-oidc-jwks`：24/24通过；覆盖严格配置/URL、Discovery/JWKS、双槽崩溃切点、200/304、
  并发上限、双时钟陈旧、退避/抖动和低基数指标；
- `cognivium-private-file`：4/4通过；包含任意私有字节/PEM的有界no-follow稳定身份读取；
- `cogniviumd`：42/42通过；包含第四来源CLI全互斥组合、私有source轮询、指标包装和既有来源回归；
- 受影响授权API：8通过、1个需外部daemon的既有测试ignored；
- `cognivium-testkit`：43/43通过；随机测试issuer不暴露私钥；
- OIDC integration：最终production组合2/2通过，34.43秒；第一项覆盖daemon完整生命周期，第二项
  通过相同TLS服务和production fetch/coordinator覆盖传输、绑定与公钥拒绝矩阵；
- OIDC最大配置非功能门禁：production profile 1/1通过，1.73秒；32个issuer、8并发、20轮共
  1,280次Discovery/JWKS fetch，首轮64次200、后续1,216次304，cache sequence精确到20且
  generation保持1；刷新P50/P95/P99为70.086/101.195/103.552毫秒，峰值RSS增量299,008字节，
  FD为7→7；10,000次未知`kid`共31.640毫秒且fetch增量为0；
- daemon、OIDC crate和两类integration test的`-D warnings`严格Clippy通过；架构、正式文档与diff门禁通过；
- `/base-devp/rust-builder-linux-musl-14.2.0`的GCC 14.2.0执行ARM64全workspace、all-targets、
  all-features最新交叉检查通过，45.47秒。该结果只证明交叉可编译，不冒充原生ARM64执行。

production E2E经制品解析器取得`target/production/cogniviumd`，本次SHA-256为
`ebd286a7a0481d7bed2ba144cc1dd93b1eaed3fb21103f886301a615ee1d00e6`。临时CA与Ed25519签名密钥
均在进程内随机生成，不写入仓库；功能文件、cache、数据库与日志位于项目持久盘
`target/oidc-production-e2e`，未使用`/tmp` tmpfs充当存储证据。

最大配置门禁经同一制品解析器取得production-profile integration test，SHA-256为
`362b0ea8ba3b7a8c356b6b2b78342b169e2d347277cfbc66c8c9705c055b0335`。双槽发布目录位于项目持久盘
`target/oidc-nonfunctional`；测试硬拒绝相对路径和任何`/tmp`路径。刷新P99硬上限为2秒、RSS增量
上限96 MiB、unknown-kid总耗时上限5秒，FD结束值不得超过基线2个；所有实测均通过且并发峰值
精确为配置上限8。该门禁验证状态机、耐久发布和请求路径资源边界，不冒充公网TLS延迟SLA。

核心命令：

```bash
./scripts/test-oidc-authorization-e2e.sh
./scripts/test-oidc-nonfunctional.sh
./scripts/check-arm64-cross.sh
cargo test --bin cogniviumd -- --test-threads=1
cargo test -p cognivium-oidc-jwks -- --test-threads=1
cargo clippy --test oidc_authorization_e2e --all-features -- -D warnings
```

## production进程场景

同一测试以TLS 1.3-only loopback IdP和真实production daemon完成：

1. 无cache首启200取得Discovery/JWKS并耐久发布generation 101；
2. 重启从cache立即服务，后台发送独立`If-None-Match`并接受Discovery/JWKS 304；
3. 随机未知`kid`返回401，前后IdP请求计数不变；
4. generation 102保留新旧key重叠，两种token同时有效；generation 103删除旧key后旧token为401；
5. 本地配置损坏令readiness和业务授权立即503，恢复最后良好配置后经完整远端重验证恢复；
6. IdP不可用期间在陈旧窗口内继续服务，到期后业务授权/readiness均503，liveness语义不受改变；
7. IdP恢复后按有界退避重新验证、同语义恢复而不制造generation；
8. 再次TERM退出后让IdP离线，daemon从新鲜耐久cache重启并继续授权；
9. token、私有配置路径和完整issuer均未出现在三段daemon日志。

同一production门禁的第二项逐一拒绝：HTTP redirect、错误Discovery issuer、错误`jwks_uri`、
65,537字节Discovery body、8,193字节单header、非identity Content-Encoding、`no-store`、携带私钥
参数的JWK、证书主机名不匹配，以及只支持TLS 1.2的服务。错误文本再次断言不包含host、redirect目标
或私钥marker。

测试开发过程中保留了三个被门禁发现并修正的问题：无cache首取后按服务端30秒缓存期调度而非立即
304，故304合同改由cache重启验证；仅等待新token成功无法区分overlap与删旧代，故增加精确generation
等待；直接执行测试二进制的受限沙箱不能绑定loopback，production门禁以显式本机测试权限重跑。
这些均未通过放宽TLS、DNS、陈旧或代次策略规避。

## 尚未关闭

32 issuer最大配置、成功轮次资源上限和unknown-kid放大门禁已经关闭。尚需完成持续失败长稳的
CPU/RSS/FD与退避延迟消融、静态trust对照、长时间fuzz/Miri/ASan、原生ARM64运行及双原生
TLS/cache/换钥E2E。也未替代入站TLS/mTLS、KMS/HSM、外部不可变审计、WORM、break-glass、完整L3
与全产品长稳；`execution_ready=false`。
