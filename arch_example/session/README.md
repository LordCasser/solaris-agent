# Session：持久接纳与执行生命周期

## 职责

- `session/` 负责单个 session 的写入协调和生命周期：它把调用主体、channel 实例、Journal 和单一活动执行连接起来。
- 它不拥有模型协议、工具实现或 HTTP 连接。
- 首次接纳、业务采用、停止与分支切换都要进入该 session 的串行提交边界。
- 授权和远端调用在提交锁外等待。
- 受控文件 I/O 按本语言的写入所有权收尾，但提交时要重新确认原 epoch、head 和资格。
- 当前可运行的 Python 实现位于 [`core/_state.py`](../../python/src/solaris_agent/core/_state.py)、[`core/session/`](../../python/src/solaris_agent/core/session) 和 [`core/storage/journal.py`](../../python/src/solaris_agent/core/storage/journal.py)。
- 本目录只是职责示例，文件均为空。

## 数据流和状态所有者

- 入口从 [`handle.py`](handle.py) 取得已绑定主体的句柄。
- 写操作先经当前授权，再由 [`admission.py`](admission.py)、[`configuration.py`](configuration.py)、[`rebind.py`](rebind.py) 或 [`rewind.py`](rewind.py) 准备本次候选。
- [`commit.py`](commit.py) 在同一串行边界核对 stop/head/epoch，调用记录候选校验并交给 storage 追加完整批次。
- 只有批次确认持久后，`state.py` 才发布新 records、索引并通知观察者。
- `state.py` 是活动 session 的本地协调者，Journal 是持久事实的所有者。
- 缓存、通知、worker 和 timer 不是恢复事实。

- 已接纳 input 固定原始内容、解析结果、requestId、配置/实现 binding、分支和期限。
- driver 根据已提交 input 调用 channel。
- 执行层把模型 request、attempt、tool call、配对回执和业务结果交回 commit。
- 成功结果或失败终态由原调用者决定是否采用，迟到结果不能绕过 stop。
- 关闭使本地 epoch 失效并停掉唤醒，不等于业务取消。
- 显式 `resume` 才能按原检查点、期限、实现和当前授权恢复。

- 读取与观察经 [read 子目录](read/README.md) 确定并授权读取范围，再交给纯投影函数。
- 附件分片还可能涉及受控 I/O。
- 校验从 [records 子目录](../records/README.md) 处理记录约束。
- 查询、重连或观察断开都不得恢复、取消或重做业务。
- 读权限在建立范围和交付时都要检查。
- 执行资格不等于读取资格，过去的授权也不替代当前授权。
- 相关共同合同：[session-service](../../openspec/specs/session-service/spec.md)、[session-configuration](../../openspec/specs/session-configuration/spec.md)、[timeline-branches](../../openspec/specs/timeline-branches/spec.md)。

## 竞争与失败边界

- 相同 `requestId` 的并发 submit 在持久提交边界去重；第二个调用得到首条输入视图，即使其正文不同，也不创建第二个工作。
- 若取消先持久化，随后返回的模型成功或校验错误只能完成有限收尾，不能覆盖停止原因；若成功终态先提交，晚到取消保留成功。
- 若 Journal 写入结果不明，当前候选不得发布，session 停止派发。重开从完整批次核实事实；不能把旧内存视图当成已成功写入。
- `resume` 等授权时遇到 close，旧 epoch 的恢复不得重新启用执行。之后的新显式 resume 重新从持久检查点核验。
- 观察队列溢出或权限撤销只关闭观察，不改 JSONL 中的已提交结果；队列里尚未交付的敏感正文要丢弃。

## 文件职责

| 文件 | 职责、上下游与单列原因 |
|---|---|
| [__init__.py](__init__.py) · [文件设计](__init__.md) | 装配 session 子系统并导出公开句柄；让公开入口不依赖内部写操作模块的拆分。 |
| [handle.py](handle.py) · [文件设计](handle.md) | 绑定调用主体与具体 session 实例的公开句柄；把 API 调用路由到操作模块。 |
| [state.py](state.py) · [文件设计](state.md) | 活动 session 协调对象，持有 Journal、epoch、worker、timer、锁和观察者；提供共同 commit / active-commit 边界。 |
| [metadata.py](metadata.py) · [文件设计](metadata.md) | 创建入口把应用 metadata 与初始化记录同批保存，读取时返回副本；单列是为了让创建重试不覆盖初值，也不把只读描述混入可变配置。 |
| [admission.py](admission.py) · [文件设计](admission.md) | 接受当前授权后的 requestId/input，解析并绑定配置后提交；driver 只消费已提交输入。 |
| [binding.py](../records/binding/binding.py) · [文件设计](../records/binding/binding.md) | 从创建/重绑定记录为输入解析固定实现、配置和来源快照，供 driver、恢复及读取授权复用；单列是为了让后续部署默认值变化不改写旧工作。 |
| [configuration.py](configuration.py) · [文件设计](configuration.md) | 向调用方投影允许选项并处理 session 选值；admission 再把当时选择固定到 input。 |
| [rebind.py](rebind.py) · [文件设计](rebind.md) | interactive 在安全静止边界按 `expectedHead` 追加新实现 binding；与一般配置更新分开，因为它改变后续工作可运行的实现身份。 |
| [commit.py](commit.py) · [文件设计](commit.md) | 唯一持久采用入口，核对 epoch、当前记录、停止优先级和提交约束，再追加完整变更批次；成功后发布通知。 |
| [driver.py](../core/execution/driver.py) · [文件设计](../core/execution/driver.md) | 接收 commit 已发布的接纳/检查点状态，按 channel 调度后续执行并把结果交回 commit；单列是为了将“何时推进”与“哪些结果可持久采用”分开。 |
| [stop.py](stop.py) · [文件设计](stop.md) | 按终态、已保存停止、deadline、明确取消/撤权/blocked、执行资格的顺序定案；将“谁先在提交边界生效”集中处理，避免迟到成功覆盖取消。 |
| [resume.py](resume.py) · [文件设计](resume.md) | 宿主显式恢复入口，从持久 stop/检查点开始复核 deadline、原 binding、剩余额度、实现和当前授权，再恢复原工作；单列是为了保证查询与登录不隐式唤醒执行。 |
| [close.py](close.py) · [文件设计](close.md) | 使本地 epoch 失效，停止 timer/观察并等待受控 I/O 与任务收尾；保留持久检查点而不写成用户取消，因进程生命周期结束不等于业务停止。 |
| [deletion.py](deletion.py) · [文件设计](deletion.md) | 在授权且静止条件成立后从 registry/可见目录移除 session 并使旧句柄失效；与 close 分开，因为删除改变可发现身份，而 close 只结束本地活动持有。 |
| [rewind.py](rewind.py) · [文件设计](rewind.md) | 校验 operationId、目标安全点和 `expectedHead`，在一次批次中切换分支；旧分支事实仍存在，rewind 不撤销已经发生的 usage。 |
| [continuation.py](continuation.py) · [文件设计](continuation.md) | workflow 从指定旧检查点创建新分支并走 admission 接纳新的 continuation submission；interactive 后续 turn 由新 input 开启。 |
| [submission.py](submission.py) · [文件设计](submission.md) | 输入接纳回执及按 requestId 查询/等待入口；其回执描述原接纳事实，不因稍后的关闭状态而被重写。 |
| [shared_budget.py](shared_budget.py) · [文件设计](shared_budget.md) | 在接纳请求或工具批次的同一提交中，按原输入的监督调用树核对共享额度；将额度约束与易变执行计数分开，避免并发调用超额。 |
| [watch.py](watch.py) · [文件设计](watch.md) | 建立 input/activity 观察、发送首快照和后续事件，并在每项交付前重新授权；清理订阅但不驱动 session。 |

## 与当前实现的对应

- `read/` 下的文件只读固定快照并投影公开视图。
- `records/` 下的文件解释及校验已提交候选。
- 当前 Python 用 [`_commands.py`](../../python/src/solaris_agent/core/session/_commands.py)、[`_lifecycle.py`](../../python/src/solaris_agent/core/session/_lifecycle.py)、[`_queries.py`](../../python/src/solaris_agent/core/session/_queries.py)、[`_watch.py`](../../python/src/solaris_agent/core/session/_watch.py) 合并承载这些职责。
- 公开 server/session 装配见 [`_server.py`](../../python/src/solaris_agent/core/_server.py)。
- 对应关系见各子目录 README。
- 本示例小文件不代表已逐文件实现。

[上一级模块](../README.md) · [完整文件索引](../DIRECTORY.md)

## 当前授权(横切,原 core/permission/)

- authorize/execution_access/read_sources/tool_scope 的裁决发生在提交、派发、材料采用与读取交付的边界处。
- 本树不设独立 permission 目录——目录由实际复用和依赖决定。
- 操作边界调用宿主授权回调，共同来源解析和裁决可以复用。

> driver 选择原输入的职责归 core/execution/driver.py(唯一唤醒点);session 管资格与提交。
