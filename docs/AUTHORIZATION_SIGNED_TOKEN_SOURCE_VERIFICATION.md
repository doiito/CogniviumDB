# 签名令牌daemon来源接线验证

- 日期：2026-10-14；前置：ADR-0507、内核/provider提交`b1992211`。
- provider-neutral来源细节先设计并提交`baf75fbb`，再实现本单元。
- 状态：daemon来源模块验证通过；后续Rust/MCP与五语言SDK production E2E已通过，完整产品L2仍未完成。

## 实现

原`authorization_reload.rs`移动/拆分为`authorization_source.rs`和`authorization_codec.rs`。
唯一轮询状态机只处理完整provider、文件身份、内容相等与单调代次，静态API key和签名trust
分别通过object-safe codec解释。签名codec持有production算法注册表和跨代共享指标sink，
只接收公钥trust；请求路径仍不读文件或解析配置。

新增`--signed-token-trust-file`与对应环境变量，和内联/文件静态key严格三选一。通用轮询
选项与旧参数互斥，默认1000毫秒、范围250～300000毫秒。来源在开库/监听前完整验证，
错误候选失败关闭；相同良好字节恢复保留provider缓存，更高代才构造并发布新provider。

私有JSON入口复用原单一no-follow/权限/读取前后身份实现，只额外允许JSON空白控制字符；
静态key单行合同保持，trust最多1MiB、静态配置最多8MiB。`PrivateTextSnapshot`自定义Debug
隐藏文本。源码与测试分离，新增生产模块分别不足250行和150行，所有文件低于3000行。

## 实际验证

本机x86-64，Rust1.98.1；GCC `/usr/local/gcc-14.2.0`，显式CC/CXX/AR/RANLIB、禁用ccache、
nice15/jobs2；`TMPDIR=$PWD/target/test-tmp`位于持久盘。

1. 首次检查在rustfmt子模块路径解析阶段失败，尚未编译/执行；修正测试子模块的显式路径后
   定向来源11项全部通过：编译2分39秒、harness2.49秒。
2. 去除冗余测试导入、补充trust原始文件1MiB上限反例后，完整daemon39项全部通过，无ignored：
   增量编译2.39秒、harness3.60秒。6项新增包含三方CLI所有组合/参数别名、prepare复核、
   私有JSON文本/权限/链接/竞态/脱敏、生产算法初始trust、真实轮询及无变化零读取。
   定向11项包含在39项内，不重复累加。
3. 真实轮询合同使用生产Ed25519注册表：N=7→8显式key overlap→9删除旧key；同代不同内容
   拒绝并返回provider unavailable；恢复最后良好字节只恢复可用与原缓存；破损→10恢复；
   11代提高minimum-issued-at拒绝旧签发token而接受新token；缺失→原11代字节恢复；跨代
   signature/cache指标不回退，abort结束同一任务。该合同直接调用provider，不能替代HTTP E2E。
4. 默认strict首次暴露既有故障注入辅助声明在普通特性下误编译的5项dead-code错误。只给
   专用imports/constants/static/function添加与调用方一致的`fault-injection`条件，保留
   通用Duration导入；中间一次Duration误条件化的编译失败也保留。没有修改2并发帽、32
   waiter帽、600秒等待、任何测试体或产品逻辑。最终默认strict15.97秒、all-features strict
   8.51秒均通过，不通过allow(dead_code)豁免门禁。
5. 规定GCC14.2.0的原ARM64脚本执行全workspace/all-targets/all-features交叉检查通过，
   增量32.38秒；架构、正式文档、格式与diff门禁通过。这是可编译与结构证据，不替代ARM64
   原生运行或生产daemon E2E。

39项daemon测试使用`target/debug/deps/cogniviumd-114947717af47ccd`，SHA-256：
`b641db3f4a4b9632f9e60531c941a8c8a90686b07c6eb30fae6bc4ec5d60774e`。
后续只有根库`cfg(test)`辅助声明的特性条件修复；daemon产品体和39项测试体未改，按源码
差异复用该运行证据，不为条件声明修复重复39项或原172项API组合。

主要命令为固定环境下的`cargo test --locked --offline -p cogniviumdb --bin cogniviumd -j2`，
以及默认/全特性`cargo clippy --locked --offline -p cogniviumdb --bin cogniviumd --tests -j2 -- -D warnings`。
原静态文件读取反例和来源poll合同完整复用同一测试集合，新source未复制第二套状态机。

## 范围与下一步

本单元生产逻辑只改变daemon来源/CLI与共享文件入口；Engine产品逻辑、HTTP extractor、
客户端和MCP行为未改。原[provider验证](AUTHORIZATION_SIGNED_TOKEN_VERIFICATION.md)中
141通过/5失败/26ignored的API组合仍有5个Retention期限失败，不能由本单元39通过覆盖；
故障注入helper的条件修复不改变all-feature行为，也不关闭原组合失败。

HTTP以及Rust/Python/TypeScript/Go/Java/MCP的16KiB主/审批凭证统一、签名双审批、生产
daemon签发/过期/轮换/恢复/重启/脱敏E2E、算法性能、fuzz campaign、原生双架构和完整L3
继续开放。TypeScript/MCP的审批surface缺口已登记，后续先设计再接线。根lock的既有维护
公告仍未关闭；`software_l3_pass=false`、`execution_ready=false`。
