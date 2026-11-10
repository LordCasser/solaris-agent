# Python：timeline 分支实现设计

状态：实现、共同验收与归档已完成。[共同合同](../../openspec/specs/timeline-branches/spec.md)和[宏观架构](../../docs/design/runtime/16-timeline-branches.md)规定行为；[根 tasks](../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/tasks.md)保存跨语言验收，原生约束已合入当前 native-runtime。

## 记录与 API

Session 的异步安全点查询、rewind 和 submit 使用 Python 的关键字参数；workflow 续行与新正文接纳采用明确的互斥数据形态。HTTP 按根合同编解码，不另建分支状态机或新通用 Operation 类。

`journal.py` 继续保存唯一 JSONL 和已发布记录视图。分支关系、种子、回执与 current 在同一提交；过去可变记录的版本要能按节点定位，不能只读取最新 dict。内部可以用小型 dataclass/明确字段表达新边界，但不把全库 JSON 无关地改造成类型框架。

`core/context.py` 按不可变路径展开模型历史。现有线性 id/count 只是一个路径前缀的表示，无法单独区分分叉；新的定位要保留 branch/head 和原冻结请求引用。新消息不得占用旧后缀的 key。摘要采用检查完整源区间和来源，原始历史不删除。

`read_history` 从固定路径的历史版本定位目标 conversation 的原始消息；`read_payload` 才构造本次模型 messages，不要求每次重走提交链。提交中没有模型消息不代表可以从前驱链中删除，摘要请求自有的 history 也不属于主对话。用既有记录形态及来源区分消息、证据/状态、派生摘要/说明，保留 Python 普通数据和纯投影函数，不新增持久上下文列表或可变可见性标记。

`select_range` 继续选择最老闭合范围；端点最终对应源路径上的稳定原消息引用。`summary_payload` 的列表切片不可将渲染后位置当作原始位置，尤其摘要块可能附带多条原始输入。重复压缩使用旧摘要投影及新增原文，覆盖范围仍从相同原始起点扩大；`previous` 只表示来源，一次请求只渲染当前替换块。notes 按原始消息间隙定位，右边界与历史末尾的说明留在尾部一次，范围内的说明作为摘要材料；历史输入原文从原记录去重保留。

现实现从原消息的 `(turnId, providerCallId)` 找工具回执，分支改造保留这种归属匹配，并把候选限定在冻结路径与 conversation 内，不能退化为全 dict 顺序切片或只按 provider ID 查找。摘要 references 和附件也使用同一来源范围。通过一次原提交发布采用记录与替换请求；旧 payload 持有原历史/摘要引用，不随 dict 最新状态漂移。候选尚未采用不改变投影，原消息或前驱缺失不能用摘要兜底。

`facts.py` 保持原调查、submission 和 callRef 归属，增加由安全点种子明确继承的只读范围。新 ctx 不能因 requestId 不同拒绝所有继承引用，也不能为此取消 owner 检查。摘要、事实游标和附件读取绑定同一固定路径与提交边界。

## 结构共享的历史索引

用 historyRef 查找该版本的分块序列 root。局部节点可采用 frozen dataclass 与 tuple 子引用，内部保存累计数量、叶块保存 entry 引用；不要对每次 append 做整条 list 切片或对旧历史 deepcopy。tuple 包含的节点和叶引用也保持不可变，不能只冻结外层对象却继续修改共享子列表。分叉复用截点 root，新追加只构造末端路径，原正文仍在既有记录中。

在读取日志时根据完整批次增量派生索引，在现有锁保护的候选/提交/发布路径内处理新增版本。文件线程不能发布未确认的 root，调用方取消 await 后仍沿原写入结果处理；模型读取捕获不可变版本后不重新查 current。每个相关状态版本保留原 history、compaction 和 notes 引用，即使消息 root 未变也不合并采用状态。

原始区间使用定位后迭代，保留输入、说明和具体授权依赖使用同版本的稀疏计数或引用，避免扫描全部原消息再做列表推导过滤。授权仍使用原资源与参数，不缓存旧 allow。测试分别统计热态区间访问、正文读取、节点分配和冷重建；覆盖很深的空分叉、共享末块、固定尾部配巨大压缩区间、撤权及重开。冷启动、dict 候选复制和完整校验成本不计入消息索引的局部复杂度承诺，整体 Journal 优化另列债务。

## asyncio 与文件线程

所有运行态仍由事件循环持有；`_Stored` 的 `asyncio.Lock` 串行化状态检查、候选构造、文件提交和发布。模型、工具、authorize、advance 等外部回调不跨等待持存储锁。rewind 先获取固定读取范围并授权，取得锁后重读整个 `{branchId, head}`、操作回执及收尾状态；变化则冲突，不使用锁前候选盲写。

文件追加沿既有线程路径执行，线程不修改事件循环中的当前分支或观察对象。调用方被 CancelledError 中断不证明线程写入已撤销；沿用现有在途存储等待/完成规则，明确写入结果后再发布或使 Journal 故障，不能提前释放状态所有权后让另一个提交越过它。close 必须等待原存储路径收尾。

调用资格增加原 branch/execution 关联，保留现有 epoch、requestId 和 turn 校验。当前分支有未终结业务、队列或本地调用时拒绝 rewind；异步任务被取消但仍运行不算收尾。切换提交后清 partial，旧回调不能修改任一冻结记录或新分支。取消入口也固定目标分支，不能在等待授权后改取消 B。

workflow 在初始 checkpoint 和 `save` 同批生成安全点，保存已处理的子结果引用；child end 与 finish candidate 不单独生成。续行种子引用祖先 checkpoint 版本，新 submission 独立起算本次 revision/transition 预算并从 advance 推进，不重新执行 initial/parse_input。新稳定 key 只索引本次 execution。

## 验证边界

用 asyncio.Event 和受控线程写入门复现锁前授权、切换时取消、调用方取消 await、close 等待存储和迟到回调。文件故障覆盖不完整尾部、完整行丢回执和进程重启；检查 B 的实际模型输入不含 A4，旧冻结请求仍还原 A。

再验证同名 key、新旧 requestId、只读继承事实、来源撤权、摘要越界、固定历史游标及不支持 channel。证据写入 [validation](validation.md)，完成相关 pytest 与真实 sdist→wheel 外部消费；本轮证据见该验证记录。

压缩验收固定原始消息、预期模型消息和采用时刻三者：连续两次摘要及输入原文恰一次、notes 在 from/内部/to/count、工具组不可半选、非消息提交不截断路径、A4/B4 相同 provider tool-call ID 不串引用。再从摘要覆盖内部与采用之后的安全点分别分叉，覆盖采用提交前后重开、旧请求恢复及缺失原始引用拒绝，确认公开历史没有被模型投影裁短。

## 已落地的 Python 接口

```python
view = await session.view()
branch = view["branch"]
points = await session.safe_points(branch_id=branch["branchId"])
receipt = await session.rewind(
    operation_id="choose-earlier-point",
    point_id=points["items"][0]["pointId"],
    expected_head=branch,
)
# interactive：沿准备好的新分支接纳新问题。
submission = await session.submit(
    branch_id=receipt["branch"]["branchId"], request_id="new-question", content="继续调查",
)
# workflow：改用 continuation=True，并省略 content 与 mode。
```

`safe_points` 默认当前分支，可传 branch_id、limit、cursor。`messages` 可传 branch_id、head、until_commit、limit、cursor；游标固定资源、session、分支、head 与提交上界。`cancel(branch_id=..., turn_id=...)` 的精确终态 turn 重试可读取冻结分支回执。旧 request_id 优先返回原输入，不占当前分支名额。generation/loop 不要求 branch_id，也不提供 rewind。

实现中的记录版本是持久 treap，消息和路径是最多 32 项叶块的平衡序列。每批只派生变化引用，旧版本不保留整份 dict 快照；候选容器与校验的后续独立改动见 [D-J01](journal-candidate-validation.md)，其完整提交成本不归入此处的局部索引承诺。新格式没有旧卷迁移：保留原卷，使用新目录验证或部署，不能让本轮运行时静默改写旧日志。

句柄打开只检查可信 owner 和锁定 knowledge 的基础 read，固定历史数据由各具体读取入口继续完整授权。这样后缀工具来源失权不会阻断原 prefix 的 input/SSE/messages/head；当前 session view 和整段历史仍会拒绝包含失权来源的正文。取消有独立 cancel 权，不把读取权作为取消的前提。
