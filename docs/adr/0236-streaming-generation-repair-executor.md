# ADR-0236：流式Generation修复执行器与逐范围耐久证明

- 状态：Partial implementation；ledger、provider-neutral extent SPI、Flat及本地Merkle三动作执行/恢复已实现，最终发布与传输适配仍待实现
- 日期：2026-09-18
- 关联：ADR-0124、0223、0227、0233、0235

## 1. 上下文

ADR-0235已经交付分层Merkle差异、逻辑动作计划、物理资源准入、耐久workspace和重启后的剩余容量
重准入。当前实现已能把Flat `ReuseWhole`和`ReplaceWhole`推进为逐文件耐久prefix；Merkle成员、
`PatchMerkleRanges`和最终不可变generation发布尚未实现。

执行层同时面对四类不能混淆的事实：

1. basis是本机已发布、完整验证并由CURRENT绑定的不可变generation；
2. source可以来自远端，响应头和body都不可信；
3. workspace中的目标文件在checkpoint之前可能只有部分写入；
4. ledger只证明已同步且重新读取验证过的prefix，不能把“调用返回成功”当作耐久证明。

本决策冻结provider-neutral执行内核、传输SPI、逐文件/逐范围状态转换和崩溃恢复合同。HTTP路由与客户端
是后续适配层，不进入本地generation store，也不能改变相同字节的证明语义。

## 2. 模块边界

执行实现拆分为独立文件，继续执行单文件不超过3,000行门禁：

```text
generation_store/
  repair_workspace.rs       # 初始化、固定合同、resume和能力所有权
  repair_contract.rs        # 固定长度bootstrap codec（当前v2为768 byte）
  repair_ledger.rs          # ledger规范、状态转换、双槽发布与恢复选择
  repair_source.rs          # provider-neutral extent请求/响应/Reader SPI
  repair_executor.rs        # next-work、文件动作编排和checkpoint
  repair_file.rs            # 顺序copy/replace、positioned patch、sync/readback
  repair_merkle.rs          # sidecar认证、逐范围patch、混合状态恢复与full proof
  repair_publication.rs     # 最终inventory/full proof/Manifest/CURRENT发布
```

`repair_workspace.rs`不再增长为文件执行器；ledger规范从现文件移出时必须保持既有v1字节和故障测试不变。
通用exact-copy、positioned I/O、BLAKE3和Merkle证明继续复用共通内核，不在修复模块内复制算法。

## 3. 传输SPI

### 3.1 规范请求

`GenerationRepairExtentRequest`至少绑定：

- execution、source generation和source receiver state digest；
- source文件ordinal、规范relative path和成员种类`Payload | Sidecar`；
- 半开offset、精确bytes及完整成员bytes；
- 完整文件或sidecar digest；Merkle payload还绑定算法、配置摘要、root、leaf大小和leaf区间；
- 单次请求deadline和最大响应头/body字节。

整文件替换仍是一个逻辑extent，但Reader必须流式提供，执行器只持有计划中的transfer buffer。范围补丁请求
必须恰好覆盖计划中的一个规范连续叶区间；客户端不得自行拆分、扩展或合并成另一身份。空payload使用
零字节成员请求，不发伪造的一字节body。

### 3.2 object-safe source

本地内核使用object-safe `GenerationRepairExtentSource`：

```text
open_extent(request) -> GenerationRepairExtentResponse
response: echoed identity + declared bytes + declared digest + owned bounded Reader
```

执行器在读取body前逐字段比较echo、Content-Length等价量和摘要声明；随后通过固定buffer读精确长度并要求
EOF。执行器独立计算实际body摘要，远端声明只用于交叉绑定。Reader错误、零进展、短body、尾随body、超
deadline或重复/冲突身份均不产生checkpoint。

SPI保持同步流语义，使文件执行在专用blocking worker中完成。异步HTTP客户端负责在blocking边界创建
严格Reader，不允许把完整响应先收集为`Vec`。本地测试source和未来对象存储source实现同一接口，执行
内核不依赖URL、TLS库或运行时。

## 4. 规范进度模型

现有进度字段解释冻结为全局规范prefix：

- `completed_files`：按source Manifest顺序完整完成的文件数；
- `completed_ranges`：上述完整文件及当前patch文件中已完成差异范围的全局数量；
- `durable_payload_bytes`：已完成文件的完整payload，加当前patch已完成范围的payload；
- `durable_sidecar_bytes`：只在对应文件完整完成后增加；
- `coverage_digest`：从初始化摘要开始，对每个范围和文件完成事件按规范顺序形成的Hash chain。

下一个动作完全由plan和这些prefix值推导，不持久化可漂移的路径游标。任何跨文件跳跃、范围跳跃、计数
与计划不一致、byte合计不一致或coverage chain不一致都拒绝。sequence每个成功checkpoint只增加1；
候选ledger写入仍使用ADR-0235双槽协议。

coverage事件绑定前一摘要、execution digest、事件种类、file/range ordinal、offset、bytes、目标成员digest
和验证proof摘要。它不是payload健康证明；resume仍必须重新读取所有ledger声称完成的输出并验证。

执行API以`execute_next`推进至多一个耐久checkpoint，返回`RangeCompleted | FileCompleted |
AllFilesDurable`。原有`execute_next_file`只作为兼容包装；遇到Merkle范围时也不得在一个调用中隐藏多个
ledger提交。workspace只允许缓存当前文件的已认证sidecar reader和目标descriptor，ordinal变化、错误、
poison或drop时必须释放；缓存不是恢复事实，ledger仍是唯一耐久进度。

## 5. 三类文件动作

### 5.1 `ReuseWhole`

1. 再次确认CURRENT和basis lease身份；
2. 按规范路径创建所需父目录；
3. 从basis顺序复制payload；有sidecar时按source ordinal复制sidecar；
4. 复制过程中计算强摘要并核对精确长度，要求源文件打开前后身份不漂移；
5. 同步文件，重新打开目标并执行Flat完整BLAKE3或Merkle full proof；
6. 同步最深父目录后发布文件完成ledger。

不得使用硬链接、reflink或copy-on-write作为默认路径，因为basis回收、底层共享块错误和跨文件系统行为会
改变故障合同；这些优化只能在独立格式不变A/B及故障证明后加入。

### 5.2 `ReplaceWhole`

1. 以create-new创建目标payload，通过source Reader和固定buffer顺序写入；
2. 精确长度、EOF和完整payload digest通过后同步；
3. Merkle成员再流式取得规范sidecar，验证sidecar长度、摘要、header、shape、root及完整树结构；
4. 重新打开目标payload，Flat重算完整BLAKE3，Merkle执行full proof并交叉核对完整文件digest；
5. 同步父目录后才发布文件完成ledger。

进程在文件checkpoint前退出时，目标payload/sidecar都属于当前未完成文件。resume在证明完整workspace清单
后只删除或重建这个确定性成员，不采纳其已有字节，也不前移计数；因此最多重传一个整文件动作。

### 5.3 `PatchMerkleRanges`

1. 顺序复制并验证完整basis payload到目标；
2. 取得source sidecar并先完整验证其摘要、shape和root；
3. 按报告顺序为每个叶区间请求一个精确extent，通过positioned writer写到目标固定offset；
4. 每个extent写完后同步目标文件，再从目标重新读取该叶区间，通过source sidecar生成
   `ProgressiveRangeProof`；proof与请求、计划和source root全部一致后发布范围checkpoint；
5. 最后一个范围后执行完整payload scrub和完整文件digest，重新验证sidecar，随后发布文件完成checkpoint。

网络中断或进程退出可能留下当前范围的部分写入。resume验证所有已checkpoint范围、未来差异范围的basis
内容及不变区间，但明确跳过唯一可能半写的下一范围；下一次请求会精确覆盖并认证该范围。这样已完成范围
不用重传，最多重传一个差异extent，也不会把半写范围当成source内容。恢复不能重新复制整个basis后丢失
已完成范围。

### 5.4 Merkle实现级状态机

Merkle执行以Manifest ordinal推导规范sidecar路径，不从远端接受路径。三类动作共享下列内核：

1. `ReuseWhole`复制payload和basis sidecar，分别核对强摘要；打开目标sidecar完成header、shape、root和
   全树认证，再对目标payload执行full scrub，最后形成动作区分的文件proof。
2. `ReplaceWhole`先流式安装payload，再流式安装source sidecar；两个成员都完成精确EOF、摘要、文件sync
   和父目录sync后才打开树并执行full scrub。任一成员未完成时不提交文件checkpoint。
3. `PatchMerkleRanges`先完整复制并验证basis payload，再安装和认证source sidecar。每次只请求计划中的下
   一个规范叶范围；目标descriptor先seek到checked offset，再以受治理固定buffer覆盖精确字节，要求远端
   EOF和实际extent摘要，通过文件sync后用source树重新读取同一叶范围。只有`ProgressiveRangeProof`的
   algorithm/config/root/sidecar/shape/leaves/offset/bytes全部匹配，才提交range successor。
4. 最后一个range提交后，下一步对payload执行source full scrub并核对完整file digest，再提交file
   successor；range和file是两个独立耐久边界。

`completed_ranges`是跨文件全局计数。当前patch文件内的range ordinal等于它减去所有已完成文件的range
总数；`durable_payload_bytes`等于完整文件payload，加当前文件已完成range的实际字节；sidecar虽然已经
落盘，但只在文件full proof完成后计入`durable_sidecar_bytes`。BuildingFiles的sequence必须严格等于
`3 + completed_files + completed_ranges`，不能只检查单调增加。

恢复时分三种情况：当前文件没有已提交range则删除payload/sidecar并从basis重新初始化；已有range但仍有
下一range时，完整枚举后保留目标，source树认证已完成range和所有非差异区间，basis树认证未来差异区间，
唯一可能半写的“下一range”从恢复proof中排除并在下一次精确覆盖后认证；全部range已提交时，source树必须
认证整个payload。恢复按规范range重新生成proof digest和coverage chain，绝不从文件内容猜测进度，也不
重传已提交range。source与basis树分两次打开，避免两个分页cache同时驻留；目标payload区间合计最多读取
一遍，唯一未提交range可跳过。

range proof digest绑定完整`ProgressiveRangeProof`和动作版本；file proof digest绑定动作种类、完整
`FullPayloadProof`、source sidecar摘要和文件摘要。二者都用显式大端长度编码并设置跨架构golden，禁止把
serde字段顺序作为证明格式。

## 6. workspace清单与崩溃恢复

`Prepared`只允许控制目录。进入`BuildingFiles`后，清单允许：

- plan推导出的父目录prefix；
- 前`completed_files`个完整payload/sidecar；
- 当前文件的可选payload和sidecar；
- 不允许未来文件、错误ordinal sidecar、符号链接、特殊文件或临时随机名称。

恢复先在完整父内存能力下枚举全部namespace，再验证每个已完成文件的精确长度与完整证明；当前patch文件
按第5.3节恢复未完成范围，当前replace/reuse文件删除后重做。验证所有声明完成的事件后重算coverage chain
并与ledger比较。在证明完整清单前不得删除第一个成员，避免攻击者利用修复前缀扩大删除范围。

目录创建是幂等的，但已存在目录必须是非符号链接真实目录。输出文件只使用create-new；positioned patch
只允许当前计划文件的已打开descriptor，所有offset/end使用checked arithmetic。设备I/O通过同一
maintenance context和deadline治理，逻辑、backend及设备层证据分开计量。

## 7. 最终验证与发布

全部文件完成后ledger进入`VerifyingGeneration`：

1. 重新检查CURRENT仍为basis；
2. 对精确namespace执行source Manifest绑定；
3. Flat成员完整BLAKE3、Merkle成员sidecar认证及full payload proof全部通过；
4. receiver控制文件与source receiver state完全一致；
5. 调用数据库只读语义验证端口，不能由Merkle proof代替；
6. 把规范SOURCE内容以create-new `GENERATION.json`发布并同步，ledger进入`ReadyToPublish`；
7. 删除并同步`repair-control`后，workspace必须已经是规范generation目录；
8. 复用generation no-replace安装和CURRENT替换协议，成功后记录`Published`外部收据。

控制目录删除后的退出通过完整Manifest、namespace、payload和语义proof识别ready workspace；没有这些证明
不得猜测ledger。CURRENT替换进入不确定区后沿用store publication fence，必须重开判断旧或新generation。

### 7.1 避免同一执行尝试重复全量Hash

Merkle树解决差异定位和范围验证，但不能在完全不读取payload时证明介质当前没有静默损坏。当前V2安全模型
因此保留每个最终文件一次source full proof；不能把只比较root或历史ledger当作当前介质健康证明。最终发布
阶段不得再无条件重复这一轮全payload Hash，而应构造attempt-local覆盖证书：本次进程中刚完成文件携带其
full proof和冻结文件身份，重开时由prefix恢复扫描重新构造同一证书；全部文件的证书连续覆盖source Manifest
后，发布阶段只重复namespace、Manifest、文件身份和数据库语义验证。任一身份变化、证明缺口或进程重启都会
丢弃内存证书并重新读取受影响的完整文件，不能跨尝试复用未持久化健康结论。

范围patch仍需一次basis目标回读、每个变更范围写后回读和一次最终source full proof。若要进一步取消最终
full BLAKE3，必须在新格式中把Merkle root升级为唯一权威内容身份，并重新冻结source不可信条件下的证明
语义；现有V2不能用性能理由改变该安全边界。后台progressive scrub负责发布后的周期性介质健康，不进入修复
关键路径，也不能替代发布前覆盖证书。

## 8. 资源与HDD约束

- payload和sidecar始终顺序传输；basis复制和最终full proof使用大extent，不执行逐叶文件open；
- patch按合并后的差异范围做positioned I/O，一个范围内部顺序写和顺序回读；
- transfer buffer、Merkle leaf buffer、分页sidecar cache和ledger buffer共用已准入父能力；执行range时
  分页tree与transfer buffer同时存活，不能以两者最大值冒充峰值；
- 当前物理计划已包含basis copy、range readback、final readback、输出写、sidecar和checkpoint上界，执行器逐项
  记账并在任何累计值超过计划时失败关闭；
- 不在本阶段默认启用Direct I/O、`io_uring`、额外SIMD或sidecar压缩；是否启用只由独立物理HDD及双原生
  A/B证据决定。

Merkle执行前物理计划升级为v4：resident峰值至少包含常驻PLAN/SOURCE，加`tree reader + transfer
buffer + response-header bound`的同时峰值；patch恢复读取增加basis sidecar一次，sidecar安装后的摘要
回读与分页打开各计一次。正常初始化的basis目标回读与最终full scrub、恢复时的混合prefix proof与继续执行
分别按最坏单次尝试计入。该计划仍是一次执行/恢复尝试的硬上界，不声称对无限次外部重启给出有限累计I/O。

v4新增显式`basis_sidecar_recovery_bytes`，等于所有range patch文件的basis sidecar长度之和。设备读上界为
`basis_read + basis_sidecar_recovery + patch_readback + 2 * final_readback + control_read`；设备写上界仍为
`output_write + patch_write + control_write`，其中现有`patch_readback_bytes`同时是远端range覆盖写和随后的
目标range读回上界。`final_readback`含payload及source sidecar，一份覆盖安装后的目标强回读/树打开，另一份
覆盖恢复prefix proof或最终full proof；恢复当前patch额外打开basis sidecar只计入新字段。resident临时峰值
取`tree_reader + transfer_buffer + response_header`、ledger、合同和规范文档操作缓冲的最大值，再与常驻
PLAN/SOURCE相加；所有加法、乘法和usize转换都checked并有精确少1拒绝测试。

## 9. 实现顺序与硬门禁

1. `repair_ledger`抽取与纯状态转换oracle，证明既有ledger字节不变；
2. 本地basis `ReuseWhole`及Flat `ReplaceWhole`，覆盖短读写、Interrupted、摘要/长度错误和每个sync边界；
3. 先把本节Merkle状态机、range successor、v4同时内存/I/O预算及共通exact range writer固化，再实现
   sidecar传输、范围patch、逐范围写后回读和真实进程退出恢复；
4. 最终完整验证、语义验证端口和不可变发布；
5. 严格HTTP Manifest/sidecar/range路由与客户端，覆盖短/超body、重复头、redirect、timeout和代际漂移；
6. 真实服务E2E覆盖0/1/10/100%差异、重启、旧代lease、readiness、backup/restore；
7. `${PERSISTENT_DIR}`持久卷功能验证；独占物理HDD执行1/4/16 MiB leaf、cold/warm和前台干扰至少30对；
8. 原生x86-64与ARM64分别生产、消费、修复并逐字节比较合同、ledger、Manifest和结果。

任一步只要缺少CURRENT不变、父资源归零、CURRENT旧或完整新二选一、跨架构规范字节或最终语义证明，就
不能把差异修复标记为生产可用，也不能改变默认generation格式或性能策略。

## 10. 实现记录

第一实现切片已经把ledger规范、coverage初值、状态转换、双槽发布和恢复选择从
`repair_workspace.rs`独立到`repair_ledger.rs`。workspace只持有能力并调用显式
`prepared_successor`，不再直接修改sequence、phase或ledger digest。既有v1 JSON字段顺序和canonical
digest域保持不变；新增固定合成ledger wire BLAKE3 golden，连同完整workspace恢复、22个耐久边界和
replication-local全量测试共同作为后续状态转换扩展的回归门禁。

第二实现切片增加独立`repair_source.rs`：版本化extent身份绑定execution、source generation、receiver、
文件ordinal/path、完整文件与Merkle身份、成员种类以及规范叶范围，并以固定request digest跨架构锁定。
object-safe source只返回owned `Read + Send`；响应在Reader暴露前必须逐字段匹配身份、声明长度、完整成员
摘要以及header/body上限。空payload保持真实零字节请求；sidecar不能伪装叶范围，Flat不能发范围请求，
最后一个非整叶extent由payload长度规范截断。实际body的精确长度、EOF、BLAKE3和Merkle proof仍由下一步
执行器独立完成，SPI不会把远端声明当成健康证明。

第三实现切片增加独立`repair_file.rs`和`repair_executor.rs`。Flat `ReuseWhole`从再次冻结的CURRENT basis
顺序复制，Flat `ReplaceWhole`从已验证extent Reader顺序写入；两者都以固定buffer处理短读和
`Interrupted`，要求精确长度、EOF及实际BLAKE3，随后执行文件sync、重新打开全量回读、文件身份复核和
父目录sync。只有完整proof成功后，ledger才以规范文件prefix、耐久字节合计及coverage hash chain提交
下一sequence。未checkpoint目标只在完整namespace证明后删除并重做，不采纳部分文件。

resume现在允许并精确计量已完成prefix和一个当前部分Flat文件，重新打开所有已完成文件并重建coverage；
任一摘要变化、未来成员、符号链接、特殊成员或超计划长度都在删除前失败关闭。ledger发布返回错误后，同一
workspace实例进入poisoned状态，必须重开并从双槽最后有效sequence裁决，避免把“目录已sync但调用报错”
误当成未提交。物理执行计划升级到v3，修正读/写字段的语义对应，并保守计入最坏情况下resume prefix与最终
full proof各一次完整输出读取；响应头上限也纳入准入内存峰值。

第四实现切片增加独立`repair_merkle.rs`并把物理计划升级为v4。`ReuseWhole`会从冻结basis复制payload与
正确basis ordinal的sidecar，`ReplaceWhole`会从source流式安装两成员；两者都在checkpoint前重新打开分页
树并执行source full proof。`PatchMerkleRanges`先复制basis、安装并认证source sidecar，每次调用只覆盖一个
规范差异范围，完成文件sync和目标范围回读证明后才推进range ledger；全部range之后的full proof与文件
checkpoint保持独立。三类文件proof摘要显式区分动作，内部sidecar路径不接受远端路径输入。

当前文件的分页树在同一workspace尝试内缓存，换文件、完成、错误或drop时释放，避免每个range重复打开
sidecar。resume已实现混合恢复证明：已提交范围及不变区间由source树认证，唯一可能半写的下一范围跳过，
其后的未来差异范围由basis树认证；两个分页树顺序打开，目标payload覆盖区间合计最多读取一遍。自动测试
证明已完成范围损坏和未来basis范围损坏拒绝恢复，而下一范围损坏可恢复并被随后精确覆盖；整文件Merkle
复用/替换也能在完成后重开并重建coverage。replication-local全特性回归为132个库测试全部通过。

本切片仍没有进入`VerifyingGeneration`、attempt-local覆盖证书或发布CURRENT，也没有HTTP传输适配、真实
进程退出range故障矩阵、物理HDD参数裁决和双原生性能证据；`AllFilesDurable`只表示文件prefix耐久，不代表
generation可发布。第9节第4项是下一实现边界。
