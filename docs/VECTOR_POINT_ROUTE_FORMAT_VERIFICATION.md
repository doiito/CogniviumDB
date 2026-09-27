# Vector Point Route格式基础验证

日期：2026-09-28
状态：Node codec/file header/staging writer/bounded batch reader complete；完整point-route未完成

## 已实现

- 独立`point_route`模块及`PointRouteKey`、`PointLocator`、叶record与内部child类型；
- tenant原始UTF-8字节、随后Resource ID原始UTF-8字节的规范比较，不使用摘要决定顺序；
- tenant/ID独立前缀压缩、每16条restart及严格entry-boundary验证；
- 叶节点精确key→locator语义与内部节点闭区间child路由；
- 固定little-endian node header、首末完整key与摘要、header CRC、payload CRC和完整node CRC；
- node 16 KiB～4 MiB、字符串、entry、level、reserved、排序、范围和checked locator边界门禁；
- decoder在字符串分配前验证重建长度上限。
- 规范256字节文件header，绑定最大node、FP32文件长度、partition model/layout摘要、计数、末尾root
  locator/CRC与节点区BLAKE3；空文件为唯一表示，非空root必须恰好结束于EOF。
- `Read+Write+Seek`私有staging writer，逐条严格有序输入、有界叶/node层、child-before-parent、末尾
  root、跨物理节点叶链、最终节点区顺序readback摘要和header回填；buffered helper复用相同writer。
- `ArtifactByteSource`批量reader只常驻header，严格有序/唯一输入、候选预算预扣、逐node I/O/deadline
  扣账、批内物理node去重和逐层offset顺序调度；查询结果为all-or-error。
- parent/child位置、level、CRC、精确fence与subtree count交叉验证，root count绑定header；locator在返回
  前重新验证FP32文件边界。内存估算显式覆盖output、双frontier、visited和前缀解压工作集。
- 独立原子metrics覆盖root/node读取、字节、共享候选、命中/缺失、source/CRC失败、预算/deadline拒绝
  及单层最大任务数，并支持并发reader共享观测而不共享请求预算。

固定单条fixture的node BLAKE3为：

```text
2fb2a30dd70fd62583bf70d729fde39311a23ca4361eaa4e6e301678dc5dd263
```

## 验证

```text
cargo test -p cognivium-index-vector-paged point_route --all-features --no-fail-fast
cargo clippy -p cognivium-index-vector-paged --all-targets --all-features -- -D warnings
cargo check -p cognivium-index-vector-paged --target aarch64-unknown-linux-gnu --features blake3/pure
```

15项定向测试通过，覆盖40条跨restart叶、跨tenant内部范围、精确/缺失路由、重复键、node限制、
locator文件边界、固定golden、空/非空header、identity/root/计数绑定，以及对完整node和header每一个
byte分别翻转后的拒绝。10,000条fixture进一步证明多层树递归计数、child-before-parent、child CRC、
全部叶链、末尾root、最终节点摘要，以及buffered/streaming逐字节相同。3,000条批量oracle同时覆盖
命中/缺失、node共享、逐层offset顺序、候选预算少1零node I/O、过期零node I/O、I/O少1无结果、root
损坏、重签校验和但parent fence错误、空/乱序batch、显式内存单调性和4路并发隔离。strict Clippy
和ARM64纯Rust交叉检查通过；后者不替代原生ARM64运行与双向工件互换。

## 开放项

本记录不能证明完整point-route。writer正式内存/容量计划、External sorted-output接入、Error/panic/
进程退出矩阵、顺序scrub、FP32反向交叉证明、External构建、发布恢复、format 1.3集成、reader随机
property/fuzz及持久介质性能仍未实现。默认writer/query路径没有改变。
