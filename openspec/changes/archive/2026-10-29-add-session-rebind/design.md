# 设计

session 初始化存在性必须由持久事实决定，而不是某个 API 调用碰巧没找到文件时走新建分支。`create` 是幂等首次创建：原 ID 已存在时返回原 session，不覆盖；`open` 表示仅打开已存在对象，不存在即 404/session-not-found。session 数据缺失不等于首次使用。recover 是不同的显式动作，只由宿主调用以调度可恢复工作；open、view、list、观察不得启动 loop 或 worker。

实现身份比较使用 session channel 已冻结装配对该 session 行为有实际依赖的实现身份。变化的其他 channel 或不相关应用装配不得全局污染 hash。若实际依赖已变化，session 可读取和通用取消，但新业务输入须经 rebind 明确接受当前实现。

rebind 只在同一串行状态边界确认 session 无在途调用、排队/待执行输入、尚未提交的辅助工作、父级回调或活动 loop 后生效。它不恢复工作、不取消工作、不改历史消息、旧 request payload、旧结果或已存 input 的实现绑定。后续新输入才采用新 channel 实现。首版对未完成 workflow 无迁移路径：保持 blocked 并允许读取/通用取消；用户需先按合同收尾或另行处置，不能借 rebind 从头重跑。

三语言实现方案分别记录在 [TypeScript](../../../../typescript/docs/README.md)、[Python](../../../../python/docs/README.md)、[Rust](../../../../rust/docs/README.md)。

## Binding scope and history

全局单个 implementationHash 改为按 channel 名称提供的 implementationHashes（各语言惯用拼写）。宿主对每个已装配 channel 提供其实际使用代码、共享实现和依赖产物的内容标识；SDK 只比较对应 channel 项，不把整个映射做全局哈希，也不构建运行时函数依赖分析器。当前缺少 channel 时旧历史仍可授权读取，不能执行或 rebind。

初始 init 及旧 input/request 保持不可变。rebind 追加一次新绑定的配置快照与实现标识；未来输入引用接纳时的绑定，旧输入缺省引用初始绑定。绑定只保存一次配置数据，不给每个请求重复复制整个 channel，不形成新执行实体。旧工具事实、材料来源、请求模型和统计从原输入的绑定解析，不能通过当前配置解释旧调用。

新绑定重置后续默认选择为当前部署的宿主默认；历史输入仍保存原选择。主 conversation 的身份与历史保留；新输入使用新绑定下经当前授权的工具范围，旧输入/child 的出生上限不变。这是显式接受新绑定，普通重新授权或默认配置更新仍不能扩大旧工作权限。

首版 rebind 开放 interactive 在初始或 turn 已收尾的安全边界；generation、workflow 和 loop 返回 unsupported-capability。workflow continuation 会消费旧业务 checkpoint，通用 JSON 不能证明新程序能解释它，因此包括已完成 workflow 的跨实现 continuation 在内均不隐式迁移；该能力须另有显式状态迁移合同。

## Admission and branch races

HTTP rebind 请求为 `{expectedHead:{branchId,head},implementationHash}`，确认原可见分支头与当前部署目标标识；不接受任意配置、代码、凭证或 accept_incompatible。成功返回 session view。会话视图提供 `implementation:{boundHash,availableHash,compatible}`；availableHash 在当前 channel 缺失时为 null，compatible 还须考虑实际所需实现/provider/tool 定义是否可用，而不是存储是否损坏。

rebind 与新输入同批串行判定。已接纳输入即阻止 rebind；尚在授权等待中的输入若在 rebind 之后接纳，必须按新绑定重新准备和授权。配置更新同样不能把旧绑定的 options/授权套用到新绑定。复用既有配置竞争与提交边界，不增加 pending 输入账本或后台重试循环。

rewind 继承截点的绑定和默认选择，旧分支读取仍使用原绑定；若截点实现不可用，只能读取/取消或再次显式 rebind，不能让回退自动选用最新代码。rebind 失败或写入结果未知时沿原 Journal 故障/冷重开处理，不能改写旧 init 或猜测操作已经接纳。
