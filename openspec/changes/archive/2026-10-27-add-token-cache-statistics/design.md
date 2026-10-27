# Token 与缓存统计设计

## Context

三语言实现设计。算法、示例与来源见 [17.3–17.8](../../../../docs/design/runtime/17-model-identity-and-usage.md#173-五个计数与最终确认)。原生实现设计见 [TypeScript](../../../../typescript/docs/model-identity-and-usage.md)、[Python](../../../../python/docs/model-identity-and-usage.md)、[Rust](../../../../rust/docs/model-identity-and-usage.md)。

## Decisions

- requestRef/attempt 是唯一计量事实，selected model key、用途与执行归属从原请求读取。统计按一个不可变 session 快照投影，不能只用 loop 当前轮视图。
- 用 finalFields 替换一位 usageFinal。值与确认信息同批更新，省略值不删除已知事实；非法更新原子拒绝，最终值不被不同重报覆盖。
- 全量 token、可选分项和业务成功分别解释。最终 input/output 可完整而 cacheWrite 未知；缓存命中率只采用最终 input/cacheRead 的共同样本。
- session usage 输出统一 Metric 与缓存分母/覆盖，byModel 和 byPurpose 分别从同一 attempt 集合计算。父子统计不相加第二次，不存累计账本。
- 基础统计读取只校验相应当前 session 权限和范围归属，不加载或交付正文附件，不要求旧业务实现、凭证或模型目录可运行。
- 新能力覆盖四个现有 channel，接口仅 session 范围；第 13 章全局报表延期，时间窗、耗时及费用不混入本增量。

## Risks / Trade-offs

本地计量只反映已提交观测，provider 已收费而进程尚未保存时仍可能未知。协议最终确认与传输/业务成功不同；临时观测可修正，不把 observed 称作账单或保证下界。读取缺失字段返回未知，引用损坏则失败，不能混淆两者。

## Validation

以共同数字 fixture 对比三语言：100/90 加 900/unknown 的命中率为 90%、token 覆盖 10%；明确 0 后命中率为 9%。另覆盖局部最终确认、空范围、零分母、重复/冲突重报、重试、取消、完整行丢回执、loop 同名调查、摘要归属、失权及安全整数溢出。运行验证和跨语言证据见 [tasks](tasks.md)。
