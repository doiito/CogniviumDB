# Vector Point Route格式基础验证

日期：2026-09-27
状态：Node codec/file header/staging writer complete；完整point-route未完成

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

9项定向测试通过，覆盖40条跨restart叶、跨tenant内部范围、精确/缺失路由、重复键、node限制、
locator文件边界、固定golden、空/非空header、identity/root/计数绑定，以及对完整node和header每一个
byte分别翻转后的拒绝。10,000条fixture进一步证明多层树递归计数、child-before-parent、child CRC、
全部叶链、末尾root、最终节点摘要，以及buffered/streaming逐字节相同。strict Clippy和ARM64
纯Rust交叉检查通过；后者不替代原生ARM64运行与双向工件互换。

## 开放项

本记录不能证明完整point-route。writer正式内存/容量计划、External sorted-output接入、Error/panic/
进程退出矩阵、ArtifactByteSource批量reader、candidate/I/O/deadline少1、同node共享、顺序scrub、FP32反向
交叉证明、External构建、发布恢复、format 1.3集成和持久介质性能仍未实现。默认writer/query路径
没有改变。
