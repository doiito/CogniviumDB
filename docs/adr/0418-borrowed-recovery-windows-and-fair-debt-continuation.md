# ADR-0418：借用式恢复窗口与公平债务续跑

- 日期：2026-10-08
- 状态：两个Catalog与共通基础已验证；ADR-0419 Engine接线专项通过，bounded purge等继续开放
- 基线：69affa69；承接ADR-0417第3步，最终目标仍为完整全局债务协调

## 范围与计划

1. 先实现共通有界borrowed scan、Index/Retention Reclaimed identity visitor。
2. Engine用原父费的最多256项key/digest集合替换全历史clone；Catalog转为
   可共享owner，选取后释放State/Catalog锁再FS。启动、历史Index请求及
   现有maintenance worker共享Index/Retention续跑；重启重新建立游标。
3. 接线后覆盖真实Failed/Retired/Index恢复、reader busy、同步失败、跨页/
   新债务公平性、writer不被FS持锁、候选/I/O/期限守恒与准确attempt/收据指标。
4. 继续消除quarantine sweep的全目录集合及历史常驻费用缺口；只有全局
   接线、受限purge与对应门禁完成，才声明0417第3步闭环。

本轮先交付必需的两个Catalog实际读取基础，随后继续实际消费者接线。
实际150项与严格/静态补缺证据见[BORROWED_RECLAMATION_WINDOW_VERIFICATION](../BORROWED_RECLAMATION_WINDOW_VERIFICATION.md)。
不是用新增SPI替代全局实现；上述其余部分明确保持开放，不收窄原目标。
原12项Retired组合超时、主线1ms失败及完整L3/N仍开放，不改期限换取通过。

## 游标语义与公平性

共通catalog_scan模块只管窗口，不依赖Index/Retention或FS。opaque游标
保存独立Catalog identity Arc、after、固定upper、完整context及原父费用。
不Clone/Serialize，也不是生命周期/lease/版本授权。跨Catalog、重建后的
实例、过滤或durable-head变化均拒绝；错误不返回新进度，调用方保留旧游标。

首窗口从有序BTree选取当前过滤范围的最大键作为upper，后续范围为
(after, upper]。每次最多256 examined；包括非Reclaimed、无artifact与
被排除项，不能用稀疏匹配扫描无限历史。每个examined扣原candidate，
前后检查同一绝对期限，visitor错误/panic释放窗口费用，不进行FS或reentry。
matched不等于examined，0匹配也返回有进展的续页；不为判断has_more多读
一个候选。范围最大键与after比较即可判断是否有续页。

窗口不因无关Catalog revision变化而失效：扫描仅取durably Reclaimed且
不可再激活的终态，过滤固定reclaimed_through及excluded_commit。新出现
的较早键债务或upper之后新键由下轮重新覆盖，不能追着持续增长尾部导致
较早债务饥饿。Engine不得每轮只扫第一页；到达固定upper后重置两个域，
各域公平配额及失败重试需在接线阶段明确验证。页本身不承诺瞬时全局快照。

## 内存、锁与类型

common先验证参数/游标/期限，再借用范围，不复制完整Record、provider_config
或Manifest。只有成功且需要续页时保留after/upper/context；在任何key clone
前先从调用者的SharedMemoryBudget准入固定控制及堆上界。游标费用在字段
释放后最后Drop；不能into-key后丢掉费用。每个新游标独立准入，不提供可
复制heap而不重复收费的Clone。空范围无需费用；无续页则立即归还本页费用。

Index key为(IndexId, Generation)，context含可选IndexId、固定durable head
和excluded_commit；实际id超过4096字节失败关闭，固定key heap上界4096。
Retention key为Generation，context含相同head/excluded，无大字符串。
context堆及两份key通过checked arithmetic计费；borrowed digest不复制。
Catalog实例identity不保留整个Catalog历史，避免游标逃逸把历史一并pin住。
Index新增与Retention一致的独立identity，持久Record/wire/格式不变。

两个Catalog均try_read，busy立即retryable失败，不等待锁来耗尽原窗口。
visitor只在有限读锁内调用，Engine仅复制已预付的小identity，随后锁外IO。
参数、候选/期限不足、foreign cursor、超界key均不返回伪成功；部分visitor
结果由调用者owner丢弃，不能将无cursor的错误当作完整扫完。

## 验证与后续接线门禁

L1：共通固定upper、持续追加、0匹配续页、candidate/期限、context/identity
拒绝、费用生命周期/不足/错误/unwind、无多读；两个实际Catalog验证借用
指针、64KiB config不克隆、256上限、空页/过滤/排序、snapshot head与fresh
排除、跨实例/锁busy、终态来源和完整页与既有权威枚举对拍。

基础稳定后L2只跑common、Index/Retention Catalog模块及三个crate严格检查。
未改变物理namespace/WAL与Engine接线时不重跑88场或全workspace/production/
全SDK/E2E；接线阶段再按真实影响补Engine/故障/默认/原cross。结构工作量
用于证明有界，不冒充HDD/双原生/30对性能。每个文件保持3000行以内。
