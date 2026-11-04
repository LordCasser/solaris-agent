# 持久记录与活动状态的边界

`Journal` 拥有文件、串行提交队列、当前 Map 与 commitSeq；先在候选 Map 上校验，完整写入后才发布。重放每个完整批次时执行同一个校验，并传入前一个 Map，检查消息、冻结请求及压缩替代关系的不可改写约束。session 的路径与 init 身份匹配仍由 `AgentServer.load` 检查。

`StoredSession` 拥有 epoch、当前 job/controller、恢复 Promise、deadline/loop 定时器、partial 与观察注册。执行资格、停止优先级、工具许可及异步回调迟到检查依赖这些共同状态，继续留在 core。提交闭包仍在原状态所有者内构造，不增设 actor、代理或第二条提交路径。`Permits` 只有进程内许可，没有独立提取收益，本次保留。

## 提取内容

`session-records.ts` 集中唯一的 snapshot、input、request、attempt、workflow、conversation 与 tool-call 类型，以及 `data`、`entriesOf`、`attemptsFor`、`inputRecordId`、`savedTurn` 和 `validateSessionRecords`。`contextBudget` 同时用于运行预算和重放压缩范围验证，只读取锁定配置，也随记录解释移动。`contextMessages` 与 `conversationChanges` 构造后续提交，仍留在 core。

新模块只读传入记录，不保存活动状态，不调用宿主权限、模型或工具。它不导入 core 或 Journal；history 对 Journal 的 Change 引用是擦除的类型依赖。core 把唯一 validator 传给 `Journal.open`，Journal 继续在重放、尾部恢复和候选提交三个入口使用同一回调。loop 的各轮递归校验沿用原表达式。

这个边界使记录形状与跨记录约束能够一起审查，依赖方向不经过活动调度模块。没有拆分四类 channel 执行器：那会把共享停止与 invocation 检查变成跨对象协调，超出本次有证据的提取范围。

## 2026-10-26 执行证据

- 提取前和提取后 `npm test` 均为 182/182，0 失败；`npm run check` 通过。
- `npm run test:package` 1/1；仓库外 tarball 消费者未装 MCP 时执行 generation、导入 HTTP/协议并严格编译 ServerOptions/Session/Submission，显式安装 MCP 后子路径运行与声明仍通过。
- 对提取前源码逐字比较：移动的记录表达式仅新增模块 export 与 validator 更名；保留的运行代码仅替换 `Journal.open` 的回调名。编译后 ESM 依赖闭包为 records、history、loop、compaction、protocol 与 util，没有 cycle 或 core 反向引用。
- 损坏完整行、无效 UTF-8 与部分写入由 journal 测试覆盖；历史消息及冻结请求前缀改写由 history 测试拒绝；完整工具调用缺少配对消息由 workflow 测试拒绝。core、interactive、loop 既有测试继续覆盖取消/成功提交顺序、close/resume 竞争、逐项观察授权及终态缓冲清理；workflow-recovery 继续以独立进程 SIGKILL 验证证据保存后不重复执行。纯移动没有新增未覆盖分支，复用这些行为测试，不添加与实现结构镜像的测试。
- Atlas 先 open，再以 core.ts scoped search 确认旧 validator 位置。其 Focus 调用图查询曾返回 `call_graph_failed`；新文件查询又被旧 full structural 缓存跳过（`Full structural index already present; skipping lazy extraction`，新文件依赖查询报未找到），因此不把空结果作为无调用或新图完整的证据。实际回调调用点、源码比较、编译后 import 闭包与消费者编译用于交叉核验；未执行全仓索引。

独立源码对抗审查通过；共同 HTTP/SSE 与 SIGKILL 进程恢复联测已通过，三种实现的可观察结果一致，明细统一记录于[根实现矩阵](../../../../../docs/implementation-matrix.md)。本 change 保持既有共同行为，不新增跨语言能力。

上述均为本地受控验证，没有真实 provider、MCP 或 IAM 联调。
