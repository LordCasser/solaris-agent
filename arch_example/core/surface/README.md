> 本目录即三层模型中的 **surface**(timeline 的用户侧投影);三语言实现目录现名 `core/projection/`,surface 改名列入大改批次。下文实现导航按现存路径书写。

> SDK 输出是普通值与异步事件。下文出现连接、远程事件等词时指使用方的包装；本模块不包含网络路由或 SSE 编码。

# Trajectory：从事实派生的活动视图

## 职责

- trajectory 在读取时从提交记录和必要的本地活动摘要派生阶段/活动/工具事实。
- 它不自己追加持久事件，不拥有执行任务，也不等同于完整 transcript。
- 其公共边界由 session 的 activity/events、tool facts、response、reasoning、context budget 等分资源读取构成，每种资源有独立 scope 和授权。
- 当前没有完整 transcript/export API；完整 transcript 是未来诊断视图，不能从现有 trajectory 文件名推断已交付。

当前 Python 对应 [`core/surface/activity.py`](../../../python/src/solaris_agent/core/projection/activity.py) 和 [`core/surface/facts.py`](../../../python/src/solaris_agent/core/projection/facts.py)，watch 和交付在 [`core/session/_watch.py`](../../../python/src/solaris_agent/core/session/_watch.py)。设计边界见[观察设计第 14 章](../../../docs/design/service/14-observability.md)。

## 文件职责

| 文件 | 职责、上下游与单列原因 |
|---|---|
| [progress.py](progress.py) · [文件设计](progress.md) | 从 input、停止决定和 channel 检查点投影当前阶段；上游是已提交执行状态，下游是 activity 视图。 |
| [activity.py](activity.py) · [文件设计](activity.md) | 从 commit snapshot 及必要的本地活动摘要投影 conversation/request 活动；供 SDK activity 读取和 watch 首快照/更新复用。 |
| [preview.py](preview.py) · [文件设计](preview.md) | 收纳流式 text/reasoning 的临时预览，并绑定原 requestRef 与 attempt；由模型流事件更新、由 activity/watch 展示。 |
| [tool_event.py](tool_event.py) · [文件设计](tool_event.md) | 从持久调用状态投影工具身份、状态、时间和有限参数指纹；供 activity/events 展示。 |
| [facts.py](facts.py) · [文件设计](facts.md) | 从已配对调用投影结果摘要和可读取值引用；工具配对持久事实是其来源，读取正文由 tool_value 再检查来源权和附件范围。 |

## 具体边界

- 已保存的 model/tool/result 事实是持久事实；delta preview 是本地临时事实。watch 首个快照从固定边界生成，后续逐项交付重新检查当前读取权。
- 一项读取可能在准备后失权：尚未写出的事件不能交付，已有 session 终态不随之改变。连接关闭只停止观察，不向 worker 发出业务取消。
- 只拿到 activity 权限不代表能读取工具参数/附件；trajectory 只能显示可授权摘要或引用，正文读取仍走独立 scope。
- 慢消费者超过有界观察队列时，清空未交付缓冲并结束观察。它不能把缓冲内容当作必须补发的持久队列。

活动投影可解释“正在做什么”的有限快照，但不会列出所有 prompt、压缩上下文、完整授权决策或未落盘远端副作用。需要这类完整轨迹时应先定义诊断授权和不完整标记，不能由当前投影拼接冒充。

[上一级模块](../README.md) · [完整文件索引](../../DIRECTORY.md)
