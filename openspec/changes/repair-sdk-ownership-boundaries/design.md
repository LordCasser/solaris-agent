## 事实归属

三语言协议层只解释 wire 格式，不能因出现 tool delta 改写明确的 finish_reason。现代 stop+toolCalls 保留矛盾，由现有 core 拒绝且不派发。旧式 function_call 尚不支持完整转换，非 length 返回 invalid-stream；length 仍走截断收尾，避免丢掉旧片段后按普通正文成功。

原输入决定 binding、选择、来源和额度；当前默认值只决定后续新输入。原始消息前缀和新模型前缀使用两个坐标：前者由不可变历史确定，后者按本输入有效配置构造。Python/TS 的公开消息身份确定原私有前缀结束位置；Rust 初始 init.config 与初始物理前缀一起持久保存，取原 init 的长度，不取最新 binding。原 request 已冻结的 prefix/head 不重新生成，ask 与压缩沿同一投影规则。

保留在固定分支历史中的回答仍有原输入的材料来源。读取和后续模型上下文必须检查这些来源，不能只检查新绑定；没有原历史输入时，不把已经替换的私有前缀当成保留回答的来源。TS/Python 补原 binding 来源，Rust 原路径已有对应检查，保持原状。

## Python 和 TypeScript 生命周期锁

全局 gate 内只扫描目录、登记 load/delete task、协调目录 rename 和注销；不等待单个 Journal 的冷重放、修尾或首次 init 写盘，也不在 gate 内等待每 key 锁。

- load task 自己取得 key 锁，安装原 Stored，返回该对象及装载时是否已初始化，自己清除登记。等待者通过既有 `_finish_io` 等待，取消不能提前放弃在途文件操作。
- create 授权在锁外，初始化在 key/storage 锁内，确认原 Stored 身份和关闭状态。旧授权不写同 ID 的新对象。
- recover 在 gate 内捕获已初始化原对象，并登记未加载目录的 load task；gate 外收集装载结果，只恢复装载时已初始化的原对象。后来的 create 不能把先前空目录变成旧 recover 选中的工作。
- delete task 自己持有 key 锁、忙碌检查、rename/失效与清理。rename 和注销协调扫描；临时目录的递归删除在 gate 外。close 先关闭接纳，在 gate 内捕获任务，gate 外等待任务，再关闭原 session 和卷。

目录扫描和原子 rename 仍是全局结构边界，本批不承诺慢文件系统上完全无全局等待。冷重放的逐批全量校验也未在此修改。

TypeScript 复用现有 sessions Promise 与每 key 的 serialize 队列。结构门返回包有 pending 的普通对象，避免 Promise 自动展开使 gate 等到加载结束；recover/list 在捕获原 Promise 时即绑定初始化状态，门外只等待原结果，不在等待慢会话后重读另一对象的初始化状态。delete 的 retire/清理在 key 队列内，结构门只协调 rename/注销。close 在门外等待 lifecycle tails/deletions，再等待 session 的恢复与执行任务全部收尾；明确因本次 close 产生的 server-closed 拒绝不冒充清理故障，其他错误仍保留。Rust 加载已使用共享读锁及原 Arc 快照，本批未照搬 TS/Python 的锁实现。

## 模块边界

Python 的材料选择留在 config，模型消息和原前缀定位留在 history；TS 的原输入/绑定归属在 session-records，消息投影在 history；Rust 的绑定与输入选择在 session_configuration，纯消息/历史投影在 history。调用只传 records/config/标识，避免这些纯函数取得整个可变 Stored。执行资格、授权决策与原子提交继续属于 session 运行时，不增加第二份状态。

Python 共享 resume task 完成时清除自己的登记；首位等待者取消不再清除仍运行 task 的身份。MCP 初始化在取消时也关闭已经进入的 AsyncExitStack 并传播取消。

## 验证边界

本轮不执行测试、探针或构建。已做控制流审查、差异检查、Python AST 解析、TypeScript noEmit 类型检查，以及 Rust rustfmt 标准输入解析（输出丢弃，不格式化仓库文件、不编译）。必须后续运行的反例列于 tasks，尤其包括真实 wire 零工具派发、rebind 的 knowledge 数量变化及旧来源撤权、冻结请求/ask/压缩/rewind、冷加载与删除/重建/关闭竞争。Rust BoundTool 跨 timeout/worker abort 的清理所有权尚未修复，不以移动 close 的位置冒充闭环。
