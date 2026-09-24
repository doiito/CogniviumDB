# 语义安全 Profile 导出验证记录

- 日期：2026-09-24
- 设计：[ADR-0277](adr/0277-bounded-semantic-safe-profile-export.md)
- 状态：软件功能与持久重启门禁实现；完整标准profile、全库流式、独立共享内存owner、物理HDD和原生ARM64性能认证开放

## 已实现合同

`cognivium-semantic::export`是独立于Engine、HTTP、WAL和文件系统的kernel模块。它先重算stored expanded
canonical JSON、dataset digest、processing profile及固定Context digest。compactor只选择能够通过同一Context
反向展开到原IRI的term、vocab、base或prefix候选，按最短长度和字节序确定选择；完成后重新执行安全profile
processor，canonical bytes与dataset digest任一不等即失败。

compacted JSON-LD嵌入已注册本地Context；数组根以无名`@graph`包装。该输出格式不改变摄取规则：写入口仍拒绝
inline或remote Context，只接受tenant内已注册hash。N-Quads writer只接受可无损映射的named node，支持IRI引用、
RDF type、string/language/datatype、boolean、integer/number及named graph。所有IRI/literal按记录安全规则转义，
quad去重并按完整UTF-8行排序；anonymous、null、非法language、复合datatype或未知keyword稳定拒绝，不丢弃事实。

Engine在短状态锁内固定历史document、snapshot和其提交时的Context hash/generation，转换在锁外。公开收据绑定
document version、snapshot、Context、dataset digest、output digest及精确字节。HTTP端点复用`semantic.read`，返回
`application/ld+json`或`application/n-quads`、精确Content-Length、`private, no-store`和低基数proof headers。
缺省输出上限4 MiB，可请求1～64 MiB；绝对deadline为1～30,000 ms。上限拒绝为可重试503且没有部分格式body。

## 自动化证据

- semantic kernel：term/vocab/base/prefix、typed IRI、datatype/language、nested named node、named graph、排序、
  转义、anonymous/null/language拒绝、1-byte-short及proof drift；
- Engine：两个不同Context的两版文档按历史snapshot固定旧Context，当前N-Quads固定新版；跨tenant NotFound，
  output digest、精确长度、重启逐字节一致及持久dataset proof篡改失败关闭；
- HTTP：真实media type、cache/proof headers、精确body、未授权、跨tenant、未知format和可重试限额响应；
- 真实daemon E2E：写入带Ontology/Projection证明的semantic document后导出两种格式，验证限额拒绝，并在重启后
  再次逐内容读取。
- production x86-64 kernel benchmark：10,000轮逐轮验证输出长度和BLAKE3稳定，compacted JSON-LD
  P50/P95/P99为63.1/83.2/108.5 us，N-Quads为47.9/63.5/92.4 us；计时包含输出BLAKE3，机器可读结果见
  [报告](performance-reports/2026-09-24-semantic-export-x86-64.json)。

## 证据边界

这不是完整JSON-LD 1.1 conformance或通用RDF dataset canonicalization；blank node、remote Context、任意容器与
完整Shape Core仍保持拒绝/开放状态。Ontology派生没有静默混入canonical truth，尚无独立provenance graph导出。
当前操作内核具有精确output byte/deadline上限，但中间JSON树、HTTP body/socket/TLS和客户端复制尚未接入独立
共享内存owner，因此不能宣称全进程RSS有界。它也没有生成物理HDD吞吐、cold-cache或原生ARM64性能证据。
