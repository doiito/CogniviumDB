# 实际构建产物绑定与发布配置验收

日期：2026-10-06。状态：Partial；独立分支，尚未合入主线。

## 先行设计与实现

ADR-0382先行设计c87b8980。核对发现验收使用共享CARGO_TARGET_DIR，
但部分SDK/ABI/E2E/benchmark入口写死target/production，存在误用旧二进制或找不到新制品的风险。
新增独立共通Shell入口与有界流式Cargo JSON解析器；先成功构建，再按目标name/kind/profile.test
选择唯一compiler-artifact，不猜目录、不复制或软链接产物、不回退旧路径。
必须收到成功build-finished，且Cargo进程整体退出0；缺少/冲突/坏JSON/超长消息均失败关闭。
在执行前验证实际文件，并将所选二进制或两份FFI库的SHA256写入验收日志。

正常服务使用普通产品features，故障注入测试harness由调用者显式选择all-features，不能混同。
SDK/daemon/MCP E2E、portable backup、两个benchmark、MCP配置门禁及主E2E的两个sourced脚本
已统一；C ABI的动态/静态库、-L和rpath也绑定同一真实目录。门禁增加禁止这些入口重新硬编码目录的检查。
临时数据库/日志仍由原独立测试根管理，绝不将外部target目录用作递归清理目标。
只修改验收工具胶水，数据库/模型Rust源码仍为3dcd1a97；不改60秒/4 GiB、模型、默认缓存或format。

## 已取得证据

- 9项解析/管道测试通过：默认/外部/含空格路径、无关目标、重复/冲突、bin/test区分、
  非法路径/坏JSON/行上限、FFI双库，以及Cargo先输出完整产物后退出19时禁止回退。
- 真实离线小Cargo项目通过：默认目录、含空格共享目录、native可执行程序、bin-test、
  integration-test执行及同目录so/a真实产物；无registry依赖，使用原固定工具链。
- 完整gate-tools自测、架构/工具链、正式文档和所改Shell语法检查通过。
  初轮日志target/verification/adr-0382/gate-tools-initial.log；不冒充完整服务E2E已通过。

## 待取得证据

按先行设计先执行production优化测试harness的一对关闭/恢复填充后启用臂，绑定实际路径/SHA256、
源码/dirty、工具链与日志；沿用head1495备份、256条、60秒/4 GiB及原断言。
一对是pilot，不输出P95/P99或总体吞吐倍率；关闭臂失败不能被启用臂覆盖。
优化test harness也不等于实际panic-abort服务制品；整进程maxRSS不当作操作窗口增量。
完整workspace/all-target/all-feature、production全目标/特性、五语言SDK/C ABI、
真实模型HTTP及SDK/daemon/MCP三组E2E必须分别等到终态，本项尚未取得。
后续还须至少30对AB/BA重复采样、明确全冷cache状态、原生ARM64/物理HDD/领域质量/RSS/P99与长稳。
不改写ADR-0381的debug关闭臂61.429秒超时；全产品execution_ready=false。
