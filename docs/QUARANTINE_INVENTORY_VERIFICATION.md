# 统一治理隔离字节清单专项（ADR-0425）

- 日期：2026-10-09；日志时间使用2026-10-08 UTC。
- 分支：feat/retention-runtime-spi，先行设计4e946059。
- 生产实现2a71fc9f；最终夹具d6d806a5，不修改生产逻辑。
- 结论：5项新增及48项相关覆盖分别通过，最终runner 23:55:07 UTC终态0。
  不是全产品L3/production/N，完整目标仍为execution_ready=false。

## 实际反例、修正与终态

证据根位于此worktree的target/verification，均有独立runner、源码/HEAD/程序
身份、Cargo JSON构建声明、inventory、命令、stdout/stderr和capacity日志。

| 证据根（adr-0425.前缀） | 候选 | 实际结果 |
|---|---|---|
| inventory-counterexample.hx4W1Zdo | 8141b02a（测试新增） | 23:49:44终态101；计数类型From<i32>编译失败，未执行测试 |
| counterexample-type-completion.K1Z3LlFM | 1e1d9a57（仅测试类型修正） | 23:50:11终态101；真实旧普通隔离漏计反例：24次而非26次metadata，0通过/1失败 |
| governed-inventory.e6TlEiUD | 2a71fc9f | 23:52:19终态101；新5项4通过/1夹具失败；原漏计反例已通过。cap=22实际拒绝发生于rename后的屏障，不是inventory入口；其余阶段未执行 |
| inventory-fixture-completion.OA4qXC5S | d6d806a5 | 23:55:07终态0，实际handle11901；仅将夹具cap=18定位inventory首quantum，原失败1及相关48通过；未重复已通过4项 |

先核实各具体handle和terminal，并验证该轮source/runner/程序摘要，才修改下一
候选。原失败完整保留；不将夹具或类型修正称为新的生产算法，也不通过提高
cap或原产品deadline换绿。新拒绝夹具比旧夹具更严格，不改变产品默认预算。

## 实现及实际覆盖

全部普通/绑定隔离复用同一flat inventory，接受原Option<Deadline>和captured
governor/context。rename前扫描，64项一个收费quantum，最大4097项含Manifest；
正常返回metadata字节和，不读payload、不跟随symlink、不遍历嵌套目录。
未知/超上限/溢出仍是不认证0，不宣称空目录；I/O/预算/sealed/deadline错误
直接返回。唯一旧checked_tree_bytes调用及实现已删除，不再分配树路径Vec。

新增5项：普通3/67成员精确字节和及26/27次metadata计量；inventory cap前
拒绝保持源目录/所有字节及空quarantine；nested/link不遍历不破坏内容；显式
过期准入零FS；None不逃逸已sealed的原捕获账户。均有费用/队列/inflight归零。

相关48项：age7、bound claim14（含4097/4098精确边界与量子计量）、prepared4、
recovery10、普通移除/确定性/symlink/range lock/独立pin/只读6，以及实际Engine
债务worker5、公开回收1、损坏active索引启动隔离与精确回退1。
普通套件按原默认并发执行；没有以串行诊断替代并发，没有把ignored算通过。

新Local/Engine实际测试程序分别由Cargo JSON声明选出且另行归档，生产Local
变更后没有复用旧Engine二进制。受测最终HEAD为
d6d806a56b1094c9367d80fb1528c415e55e3c5b；实际程序SHA-256：

- Local：492f691b164b865156a6c6289901c7383dfe30953de9754e7658dec18a9ca602。
- Engine：cd771fb9d5d4968ef47a1e7d1d86b1a3f40377b86d1ec4b380bda578b9a00e26。

最后终态source/runner/artifact SHA复核通过后才更新文档；文档提交不冒充受测HEAD。
Local/root all-feature及no-default-feature all-targets严格检查、格式/架构/
正式文档通过；原ARM64 cross于23:55:07通过，不是ARM64原生执行证据。

## 成本、环境与剩余目标

本轮Local编译约3秒、真实Engine消费者编译40.79秒；相关用例执行合计约
10秒（每项真实test wall见日志），guard等待/编译/严格检查/交叉分别记账。
没有为夹具修正重启全workspace/production、重跑无关后台2048目录或全客户端
与配置矩阵；没有测得整体开发节省比例，不以专项wall宣称HDD性能收益。

Rust1.98.1/GCC14.2.0及原musl builder、jobs2/incremental0/遥测禁用不变。
TMPDIR位于持久ext4，非tmpfs；仍是虚拟盘，不替代物理HDD。8GiB guard保持，
最终专项最小可用9,421,828,096字节。编译前自有5个已结束历史程序副本无损
压缩并核对解压SHA，约释放1.84GB；记录见[归档](VERIFICATION_ARCHIVE_STORAGE.md)。
测试数据、失败日志和用户.gitignore未删除或覆盖。

本专项关闭旧普通隔离的未治理树扫描回退，不关闭所有生命周期/历史常驻
预算问题。None仍是原每次I/O准入语义，不是新端到端deadline承诺。背景
部分删除后长期busy、公有Retention HTTP/SDK/MCP、cancel/reset、逐代持久grace、
Ready恢复、原主线namespace1ms/Retired并发根因，以及新组合L3/production、
双原生/互换、真实HDD、30对性能/RSS/P99、安全/断电/长稳仍待完成。
未合入主线，不继承旧整产品通过记录。
