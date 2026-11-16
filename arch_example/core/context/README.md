# Context：按冻结历史准备模型输入

## 职责

- `context/` 负责把某个确定的分支 head、已接纳输入、已提交消息和参考材料投影为模型可用的 canonical history，并在发送前计算预算、固定 payload。
- 它不拥有会话事实：事实来自 `session/records/` 与 timeline；写入和采用仍归 `session/` 或调用它的 channel。
- 模型返回后，conversation/tool 再把结果形成新事实。
- 这样重试可以复用同一个冻结请求，分支切换也不会让旧请求悄悄读到新历史。

## 正常路径

正常路径是：

- conversation 以原 request 的 `head` 与固定配置读取历史。
- 按来源引用校验材料读取权。
- 组装消息与工具定义。
- 估算输入、输出预留和 headroom。
- sampler 保存冻结 payload。
- endpoint 消费它。
- 上下文可包含摘要投影，但原始消息、摘要来源和被覆盖闭合区间仍保留在记录中。
- 若冻结材料的当前读取权被撤销，应停止或阻塞该请求；不能删掉无权材料后把改写后的 payload 当成原请求重试。

## 文件职责

- [budget.py](budget.py) · [文件设计](budget.md)　输入是已经组装的完整消息、工具 schema、选定模型窗口、输出上限与 headroom；输出是冻结前的输入估算和剩余预算。
- [frozen_payload.py](frozen_payload.py) · [文件设计](frozen_payload.md)　输入是原 request 绑定的 branch/head、配置快照、历史闭合边界、材料来源和有效工具选择；输出是不可变的 canonical payload 与来源索引。
- [history_prefix.py](history_prefix.py) · [文件设计](history_prefix.md)　输入是指定 conversation 的持久消息引用和调用方请求的前缀边界；输出是可继承的闭合消息前缀，并标记初始化私有前缀与公开消息的来源。
- [material.py](material.py) · [文件设计](material.md)　输入为用户纳入的目标、调查阶段材料、已提交证据或指导正文及它们的来源引用；输出是带来源标识的材料值，供 canonical message builder 排序和渲染。
- [model_messages.py](model_messages.py) · [文件设计](model_messages.md)　输入是冻结的指令层、材料值、闭合 history、新输入与工具提示；输出是协议无关的有序消息/工具描述。
- [source_refs.py](source_refs.py) · [文件设计](source_refs.md)　输入是冻结材料里的 callRef/requestRef、技能 ID 或原始消息来源；输出是可按原 head 解析的记录引用集合，供权限层逐项校验读取权。

## 相关规则与实现

- [压缩规则](compaction/README.md)只替换已闭合的历史区间。
- [timeline 规则](../../records/timeline/README.md)解释分支与 head。
- 实现对照：[Python context.py](../../../python/src/solaris_agent/core/context.py)、[Python 模型执行](../../../python/src/solaris_agent/core/execution/_model.py)、[Python session 查询](../../../python/src/solaris_agent/core/session/_queries.py)。
- 设计依据：[上下文组装与冻结](../../../docs/design/runtime/15-context.md)、[预算](../../../docs/design/runtime/08-context-budget.md)、[时间线分支](../../../docs/design/runtime/16-timeline-branches.md)。
- 共同合同：[工具对话](../../../openspec/specs/tool-conversations/spec.md)、[时间线分支](../../../openspec/specs/timeline-branches/spec.md)。

## 状态归属与失败示例

- Context 派生消息，不另建第二份可变 transcript，也不决定用户输入是否纳入或摘要是否采用。
- 提交后的记录由 `session/records/` 持有。
- 摘要候选和替代请求由原 request 的 compaction 记录描述。
- 权限由 permission 在发送前按当前状态复核。
- 例如，旧分支的冻结请求引用了一条已撤销读取权的工具证据。
- 恢复时 `source_refs.py` 仍能定位到原证据，但授权失败；调用方必须停止或进入既有 blocked 路径。
- 若直接过滤该证据再发送，模型看到的就不是原冻结请求，幂等和审计都失效。

[上一级模块](../README.md) · [完整文件索引](../../DIRECTORY.md)

## Prompt 资产与组装器

- 上下文组装在 [model_messages](model_messages.md)(各语言对应 `messages.py`/`messages.ts`/`messages.rs`):L0 围栏与 L1 声明指令已物理存在于持久历史第 0 条消息,模型输入只做一次投影。
- [prompts/](prompts/README.md) 只存文本资产(foundation 围栏/compaction 摘要)。
- L0→L3 的 [assembly/](assembly/README.md) 分层经两轮独立评审判定不立项(理由见 `openspec/changes/close-contract-gaps/tasks.md` 的「assembly 分层评估」)。
- 文案修改只动资产,L0 结构变更仍须三语言同步。
