# ADR-0102：Linux构建线程CPU纳秒门禁

- 状态：Accepted；实现与smoke完成，clean-tree复测待执行
- 日期：2026-09-13
- 关联：ADR-0100、ADR-0101

## 问题

ADR-0101紧凑复测使用`/proc/self/stat`的user+system ticks作为CPU证据。本机`CLK_TCK=100`，单次构建约46～48 ticks；一个10 ms量化单位即约2.1%，大于1%门槛。第三轮CPU配对均值95%区间上界0.654%，但经验P95从47变成48 ticks而失败，无法区分真实约10 ms回归和分桶边界。

增加文档数或每样本批量构建会把持久I/O从约6.3 GB放大数倍，仍不能保证tick边界稳定，也会偏离当前真实多run工作量。不能为获得“通过”而删除CPU P95门禁。

## 决策

Linux专用持久性能测试使用`/proc/thread-self/schedstat`第一字段作为当前测试线程的CPU执行纳秒权威；第二字段run delay和第三字段timeslices同时保留用于诊断。该接口只用于测试报告，不进入生产crate路径。

- 每次构建紧邻wall计时读取before/after，使用checked单调差；回退、字段缺失、非数字、倒退或零CPU增量均失败关闭；
- 基准构建是同步单线程调用；测试先验证当前线程schedstat在受控CPU工作后单调增长。若未来builder并行化，必须改为进程/线程组CPU权威，不能继续把单线程值冒充总CPU；
- 1% CPU硬门禁改用schedstat纳秒的配对相对变化95%区间上界和经验P95；100 Hz ticks继续报告但只标记`coarse_diagnostic`，不再参与通过条件；
- wall、制品、receipt、workspace和governor I/O门禁不变，因此修复CPU量化不会把wall失败改写为通过；
- 报告明确Linux/内核依赖。x86-64与ARM64功能/格式门禁不依赖该接口；两种原生Linux性能runner都必须先证明schedstat可用。

## 非目标

本ADR不改变生产计量器、线程模型、持久格式、codec、CRC实现或I/O后端，不授权SIMD、Direct I/O或`io_uring`。若schedstat与独立受控CPU基准不一致，则该证据失败，不回退到粗tick宣称达标。

## 实现结果

测试基准现严格解析恰好三个无符号字段，以checked减法生成execution/run-delay/timeslice差值，execution为零或任一字段倒退均失败。独立非忽略测试覆盖缺失、额外、非数字字段和当前线程CPU单调增长。报告schema升级为v2，CPU CI/P95门禁只使用schedstat execution纳秒，100 Hz ticks移入明确的coarse diagnostic字段。

持久ext4的2对smoke中，粗ticks分别为disabled 47/48、enabled 48/49，显示分桶偏差；同一构建的schedstat execution为disabled 468.15/480.28 ms、enabled 472.30/477.69 ms，配对区间上界0.887%。该结果只验证精度和报告合同，不构成30对性能裁决。
