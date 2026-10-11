# Retention HTTP有界追平会话

HTTP现在可以跨请求真正持有Ready/Active/Retired候选，再推进、消费或取消。
这不是把观察报告当成可恢复实例。七个入口已实现，HTTP单元和普通daemon
专项通过；关联L2有一个构建期限回归失败尚未关闭，不能视为完整验收或
生产就绪，见[验证与失败](RETENTION_HTTP_CATCH_UP_VERIFICATION.md)。Rust SDK/
MCP七helper现已[专项接线](RETENTION_CATCH_UP_CLIENT.md)，Python同步/异步与
TypeScript也已[专项交付](RETENTION_LANGUAGE_CATCH_UP.md)，Go/Java已
[接线与验证](RETENTION_GO_JAVA_CATCH_UP.md)。全部生产认证仍开放。
原生调用见[指南](RETENTION_NATIVE_CATCH_UP.md)。

## 调用顺序

先用既有管理入口register/build到Ready。所有下列路径均为POST，前缀
`/v1/retention/catch-up`，要求真正system scope与`retention.manage`凭据、
`Content-Type: application/json`；受约束凭据仍须提供purpose/workspace。
授权先于不可信输入。全部拒绝query、未知/重复字段和有损整数。

| 动作 | 后缀 | JSON body | 成功结果 |
| --- | --- | --- | --- |
| 准备 | 空 | `{"generation":1}`，可带原`limits` | session、observation |
| 观察 | `/status` | `{"session":"原32位小写hex"}` | 同一固定快照 |
| 推进 | `/advance` | 同上 | 同实例新suffix及累计观察 |
| 激活 | `/activate` | session、显式expected_active | 原Active操作收据 |
| 回滚 | `/rollback` | session、显式非零expected_active | 原Active操作收据 |
| Active刷新 | `/refresh` | session | 消费后观察，不含session |
| 取消 | `/cancel` | session | `{"released":true}` |

表中token是说明占位符，实际必须原样使用准备响应中的32位小写hex。
准备例如`{"generation":1,"limits":{"maximum_tail_commits":16}}`。观察字段
包括generation/state/base_seq/catalog_revision/observed_head、FullArtifact
计数、累计commits/mutations/candidates及逻辑/设备工作；是最后验证的固定
快照，不代表此后最新head或当前磁盘健康。status不重新验证；同head的
advance不扫描历史/base/delta，不新增设备I/O。fresh scrub仍是独立显式操作。

Ready激活body例如`{"session":"实际token","expected_active":null}`；null
明确表示“没有Active”，不是忽略CAS。切换已有Active时给出其准确代号。
Retired回滚必须给出不同且非零的当前Active代号。只有这两个耐久消费者
要求规范单一`Idempotency-Key`；其他五个入口拒绝此header。session是易失
定位符，不是凭据、租约文件或持久证明，不能放入URL/日志或跨Router/进程。
每次重新授权，并核对原subject、policy generation及请求context摘要。

## 原预算、取消与回收

prepare采用原有限`RetentionSwitchLimits`及服务端上限，缺省deadline30秒。
初始body读取、blocking排队、准备、网络空闲、全部后续body/工作/编码共用
原绝对期限。后续请求不能给generation/limits/deadline，不能续租或补额度。
同一Router只有一个有界槽位和一条有界命令通道，busy返回503；每DB仍共享
原昂贵操作permit。不要在持有会话期间等待人工审批或进行其他昂贵管理工作。

cancel先撤销定位符、关闭sender并设置取消标志，再在原剩余期限内等待实际
worker/candidate退出。成功才表示本会话真实所有权已释放；其他读者或已
安装Active runtime仍可能合法持有自己的读lease。超时不承诺已经释放。
空闲工作者立即醒来；执行中的原生调用按安全边界结束，不强制中断内核I/O。
已派发激活/回滚可能已提交或fence，取消不会撤销耐久效果。

原deadline到期或最后Router owner丢弃会释放会话。HTTP接收者在工作结束前
消失会导致释放；响应已经发送之后发生的网络断开可能留到原期限，不保证
即时中止。一次活跃会话占一个blocking线程，OS线程栈不冒充受治理堆费用。
控制元数据预付8192字节；输入/dispatch另有有限费用；真实candidate/lease/
permit/累计工作及设备账本仍由原生句柄持有。响应最后一个Bytes clone保留
实际容量及共通owner费用，受4096字节wire帽约束，不等于固定4KiB常驻。

## 不确定结果与边界

派发耐久消费前保存原generation、完整原limits、CAS、key和scope语义。
成功或派发后的执行错误/异常都会消费会话。错误身份、坏语法或准入拒绝
不能偷走别人的会话。未知、错误身份/Router、消费、到期、重启token统一404。
失败后不要自动换key、重新准备或做反向补偿。

不确定时显式使用普通`/v1/retention/generations/{generation}/activate`或
`/rollback`，携原key、CAS、原limits及同scope，确认/继续原操作；已经耐久
时返回同commit/trace的原收据。未提交的原操作可能在该显式调用中完成，
它不是纯只读状态查询。原limits不是已花费额度的快照，不能凭它恢复旧实例。
原Active收据也不代表该代际目前仍Active或健康。

Active refresh仅认证observed prefix并替换易失实例，不新增WAL/audit、不推进
Catalog水位、不清fence。只读副本允许准备/status/advance，不允许消费安装。
u64必须精确保留，不能先转换为JavaScript Number；协议与全部schema见
[OpenAPI](openapi.yaml)。本单元不宣称物理HDD、原生ARM64、性能或全产品认证。
