# Rust 运行时架构

`solaris-agent` 当前是 Rust 2024 的单 crate，四类 channel 共用 `core`。应用通过 trait 提供业务实现和权限依赖，Tokio 负责异步调度，session 内的 Tokio 异步锁决定哪些事实可以提交。功能和 HTTP 合同见[根规格](../../openspec/specs/)，Rust 的结构约束见[native-runtime](../openspec/specs/native-runtime/spec.md)。

本文依据当前 `src/` 与 `tests/`。其中“当前”描述已经存在的代码；末尾债务是后续独立工作，不算本轮实现。

## crate 与模块

公开入口集中在 [`lib.rs`](../src/lib.rs)，不按 channel 拆成多个 crate，也不将产品客户端打入 SDK。

| 模块 | 当前职责与边界 |
|---|---|
| [`definitions/channels`](../src/definitions/channels.rs) | `Kind`、`Channel`、`Handler`、四个 `define_*_channel`；校验角色、额度与 channel 声明；`definitions/mod.rs` 持有共享的标识/整数校验 helper |
| [`definitions/tools`](../src/definitions/tools.rs) | `Tool` 保存 schema validator，`ToolHandler`/`BoundTool`/`ToolContext` 承接工具实现，系统工具名保留 |
| [`definitions/providers`](../src/definitions/providers.rs) | `validate_provider` 与 `model_parts`：provider 声明校验与模型引用解析 |
| [`core/session`](../src/core/session/mod.rs) | 会话公开面与运行态：`state`（`Runtime`/`State` 守卫、`Stored` 运行态、提交管线、live/epoch 资格与授权访问、`CONVERSATION_SCOPE`）、`handle`（`Session`/`Submission` 与选项 DTO、薄生命周期转发）、`commands`（submit/configure/rebind/rewind/cancel）、`queries`（response/context/messages/safePoints/listInputs/facts 读取）、`watch`（input/activity 流）、`lifecycle`（Stored 侧 resume/close/停止传播/到期/block） |
| [`core/execution`](../src/core/execution/mod.rs) | `Stored` 执行侧按方法组拆分：`driver`（schedule/drive/arm_timer 与 work 选择）、`generation`、`conversation`（investigate/run_conversation）、`model`（sample/prepare_request/attempts/压缩与 catalog/budget/remove/append_preview_block）、`tools`（工具执行、消息回执与证据 artifact/bounded_text）、`workflow`（`WorkflowContext`/`Invocation` 与推进）、`loop`（tick_loop/admit_loop/loop_time）、`delegation`（见下） |
| [`core/session/state`](../src/core/session/state.rs) | `Runtime`/`State` 守卫与 `Stored` 运行态、提交管线（`commit_locked`/`publish_commit`/timeline 追加）、live/epoch 资格与授权访问、`CONVERSATION_SCOPE` task-local |
| [`core/server`](../src/core/server.rs) | `ServerOptions`、`AgentServer`（`Authorizer`/`CredentialResolver` 等 ports）、`Inner`/`Permits`/卷独占：进程创建、session 载入/创建/删除/恢复/关闭与列表 |
| [`core/projection`](../src/core/projection.rs) | core 的纯投影 helper：activity/input/message 投影、response 规范化与分页，只读快照不取锁 |
| [`core/records/validation`](../src/core/records/validation.rs) | core 的记录校验 oracle：`validate_records`/`validate_changes` 及 timeline、closed history 校验 |
| [`core/records/timeline`](../src/core/records/timeline.rs) | 从原日志派生 Arc 分块消息/完整路径/资源序列及稀疏输入、调用与 conversation 定位；不另建持久索引；含 branch 存在性/当前分支/可达性 helper |
| [`core/execution/delegation`](../src/core/execution/delegation.rs) | intrinsic conversation 工具、Tokio 子任务、冻结问答与 send 来源、父子资格及局部停止 |
| [`usage`](../src/usage.rs) | 原 request/attempt 快照的 token、缓存、模型/用途分组与归属范围，只投影原事实 |
| [`core/storage/attempt`](../src/core/storage/attempt.rs) | 私有模型 attempt 工作类型及互斥结果/错误；serde 维持原扁平 JSON、开放 usage 和未知扩展 |
| [`core/storage/journal`](../src/core/storage/journal.rs) | JSONL 批次序号、重放、尾片段修复、记录校验回调与故障锁定；存储接口为同步函数 |
| [`core/storage/native_codec`](../src/core/storage/native_codec.rs)、[`volume`](../src/core/storage/volume.rs) | 响应正文/工具证据的附件编码读写与冷还原；数据目录卷独占锁 |
| [`core/context/messages`](../src/core/context/messages.rs) | 模型消息组装：system 组装、参考材料与 delegation 身份前缀 |
| [`core/context/history`](../src/core/context/history.rs) | `Changes`、模型历史快照与原历史前缀投影、冻结 payload 投影 |
| [`core/context/compaction`](../src/core/context/compaction.rs) | 闭合压缩选区、摘要请求构造与摘要来源验证 |
| [`llm`](../src/llm/mod.rs) | `Protocol`/`ModelStream` 抽象；[`chat_completions`](../src/llm/chat_completions.rs) 是 Chat Completions wire 实现与输入估值，不负责业务接纳或恢复 |
| [`adapters/mcp`](../src/adapters/mcp.rs) | `mcp` feature 下的 RMCP Streamable HTTP 客户端，经普通 `Tool` 接入 |
| [`deployment/artifacts`](../src/deployment/artifacts.rs) / [`error`](../src/error.rs) / [`util`](../src/util.rs) | 部署产物 hash；统一 `Error`/`Result`；跨模块叶子 helper（`text`/`number`/`record`/`now` 等），不含模块状态 |

`lib.rs` 将这些源码模块保持为 crate 内部模块，仅从 crate root re-export 支持的 SDK 类型和函数。外部应用应使用 `solaris_agent::{...}`；`journal`、`history` 和模型 attempt 类型不属于下游 API。测试内部存储与投影算法的用例位于 crate unit-test 模块，不依赖把这些模块公开。

HTTP 交付层不是 SDK 分发面：`examples/http_server/router.rs` 是参考交付层（`Authenticator`、Axum `Router`、路径及 JSON 请求、错误响应、分页和 SSE；调用同一个 core，非 SDK 合同，使用方可复制修改），`examples/http_server/main.rs` 是演示入口。它只依赖 crate root 公开导出；引用它的 6 个测试文件与 `model_usage_contract`、`timeline_contract_server` 示例以 `include!`/`mod` 共享该源码。

`core/records/binding` 集中解析原 input 的绑定、显式选择与 submission 归属（`options` 负责声明/取值/生效校验与 skills 冻结）；`core::context::history::model_history` 从同一 Records 快照读取当前 input 的有效配置生成新模型前缀。替换数量仍取首次持久化的物理前缀长度，rebind 不重写旧消息或已冻结 request。

`Cargo.toml` 的 `default = []`，仅 RMCP 是这里的 feature 可选依赖；reqwest、Tokio 等仍在默认依赖中。Axum 随参考 HTTP 交付层移入 `[dev-dependencies]`，仅 examples 与测试可用的装配，不是 SDK 运行时依赖。

## trait 与所有权

宿主通过 `ServerOptions` 提供数据目录、channel、provider、工具、按 channel 命名的 `implementation_hashes`，以及 `Arc<dyn Authorizer>`、`Arc<dyn CredentialResolver>` 和 `Arc<dyn Protocol>`。`ServerOptions::new` 默认选择 `ChatCompletions`，测试可直接替换 `protocol`。`Channel` 的业务逻辑是 `Arc<dyn Handler>`；工具定义和编译后的 JSON Schema validator 随 `Tool` 共享，具体动作交给 `Arc<dyn ToolHandler>`。

这些 trait 使用 `async_trait`，跨任务共享部分要求 `Send + Sync`。`Handler` 的输入解析、渲染、输出校验、初始检查点及进度投影是同步方法，`advance` 是异步方法。因而慢的同步 handler 同样会占用调用它的线程；宿主应在业务实现中明确阻塞工作边界，不能仅因外层是 async 就认为回调自动进入阻塞池。

所有权沿服务到 session 单向持有：

```text
AgentServer -> Arc<Inner> -> VolumeOwner(File lock)
Inner.sessions -> Arc<Stored>
Session -> Arc<Stored> + principal
Stored -> Weak<Inner> + State(Arc<Tokio Mutex<Runtime>>)
Runtime -> Journal + worker/timer JoinHandle + ready/epoch/观察状态
```

`Weak<Inner>` 使 session 不反过来永久保活整个服务。`AgentServer` 和 `Session` 可克隆，克隆的是共享句柄；同一 `(channel, sessionId)` 由服务 registry 返回同一 `Stored`。`WorkflowContext` 持有 session、输入 ID、epoch、checkpoint revision 和一次 invocation 的共享状态，不能在阶段保存或 finish 后继续创建工作。

`ToolHandler::bind` 可返回 `Box<dyn BoundTool>`。绑定对象要求 `Send`，通过 `&mut self` 独占执行及关闭，适合连接资源；无绑定的普通工具直接走 `ToolHandler::execute`。这里没有插件容器或产品级工具层。

## 一次提交如何穿过运行时

创建服务先创建并 canonicalize 数据目录，校验装配并固定 channel 快照，再通过标准库 `File::try_lock` 取得 `.solaris-agent.lock` 的非阻塞独占锁。锁文件保留在卷内，不保存 owner 文本，也不 unlink；OS fd 所有权覆盖服务生命周期。同进程 `VOLUMES` 集合保留为快速重复检查，跨进程拒绝由 OS 锁完成，返回 `volume-already-open`/409 与 `{constraint:"storage-owner"}`，不暴露路径。其他锁文件 I/O 错误仍为 `storage-failed`。实现只承诺本机 OS 文件锁，不提供 NFS 或跨主机分布式协调。

`Inner.storage_gate` 让 session Journal 打开、恢复/列表目录扫描与服务关闭按次序收尾。recover 在读门内完成目录快照及对应 `Stored` 加载，然后释放读门再逐个恢复；授权等待期间的删除会使快照里的旧 `Stored` 失效，恢复跳过它，不按旧 ID 重新载入同 ID 新对象。`resume` 在对象状态锁内先确认未删除且已有 `init`，再修复 Journal 尾部；未初始化孤立目录不会被修尾或创建空 Journal。关闭先拒绝新操作，等受控存储打开完成，逐个停止 session 并关闭所有 Journal，即使某个 Journal 关闭失败也继续清理；最后 drop owner fd 并移除进程内登记。服务句柄直接 drop 时，RAII 也会回收 fd 和登记。文件锁初始化失败会回滚 `VOLUMES`，锁竞争进程不会打开或修复业务 Journal。Rust `File::try_lock` 的最低工具链声明为 1.89。

`tests/recovery_snapshot_consumer.rs` 固定恢复快照后的同 ID 删除重建时序：A 的 execute 授权门闩期间创建并关闭新 B，旧 recover 不得重新派发 B；冷开后的显式 `Session::resume` 才继续 B 的原输入。`scripts/check-package.py` 将此公开 API 回归放入 `.crate` 解包后的默认与 MCP consumer 测试。

模型 response artifact 保存 canonical `blocks` 与原始 `toolCalls`；request 保留 `requestRef`/`resultBody`，assistant history 和 call 用 `responseRef` 绑定原 request，物理行省略重复正文与调用参数，恢复时由 codec 唯一还原。工具 call 保存 provider ID，`rawArguments` 从精确配对的原 response 还原；配对同时校验 provider、工具名、conversation、turn 和 submission。schema 解析后的 `prepared` 是一次性快照：超过内联阈值时沿用 artifact，恢复直接载入，不再解析；无论内联或 artifact，序列化尺寸都受 `maxArtifactBytes` 限制。持久化失败以 `storage-failed`/`not-executed` 结束，尺寸超限为 `tool-arguments-too-large`/`not-executed`。`tests/tool_argument_storage.rs` 覆盖冷恢复、分片读取、解析只执行一次、artifact I/O 失败及大小边界；包检查把该公开 API 回归加入真实 `.crate` consumer。

session 载入时，在服务已持有卷 owner 后 `Journal::open_validated` 重放 `main.jsonl`，`Runtime` 初始为 `recovery-required`。读取使用已保存的投影，不自动开 worker。新的 session 可由创建入口启用，已保存工作则通过 `Session::resume` 或宿主显式 `AgentServer::recover` 恢复；owner 正常关闭或进程异常退出后，新 owner 必须显式按此恢复合同继续工作。

`AgentServer::create_session(channel, id, owner, metadata)` 将可选 object metadata 与 `init` 在同一 Journal 批次保存；相同 ID 重试返回首次 metadata，省略值时 view/list 不增加 `metadata` 字段。`list_sessions` 与 `Session::view` 继续走当前 read 授权，不恢复或调度 session。`delete_session` 只需归属和当前 delete 授权，不读取历史材料或检查旧实现；任何未终结 input、在途 worker/timer、活动 child 或等待下一轮的 loop 都以 `session-busy` 拒绝。静止删除在 session 锁内原子 rename 到 channel 下 `sessions/` 之外，关闭旧 Journal 并使旧观察失效，再从 registry 移除并清理临时目录。rename 后清理失败不会使其重新被枚举。整个删除 task 持有 `storage_gate` 到清理完成，因此 `AgentServer::close` 等待后才释放卷 owner；旧 session 句柄失效，同 ID 显式 create 会得到新 `Stored`。

恢复先在 `storage_gate` 读边界载入目录快照中的原 `Stored` 对象，再逐个恢复。每个对象在修尾前于自身状态锁内确认未删除且包含有效 `init`；孤立空目录不会建 Journal。授权等待期间被删除的对象会跳过，恢复不会按旧 ID 重新载入同 ID 新 session。其他实际 Journal 损坏和存储错误仍返回错误。相应竞态回归见 [`recovery.rs`](../tests/recovery.rs) 与 [`recovery_snapshot_consumer.rs`](../tests/recovery_snapshot_consumer.rs)。

每个 session 在 init 中保存创建时 channel 的 hash 与冻结配置。安全边界通过 `Session::rebind(RebindOptions)` 显式接受当前 channel 实现：只支持 idle interactive，追加新 binding 快照并更新 `session-binding` 指针。新接纳 input 固定当时 binding；未带 `bindingId` 的旧 input 归属 `initial`。历史 request、材料与工具来源按 owner input 的 binding 解释，child 按创建它的 submission input 解释；rewind 按安全点恢复 binding 和配置默认值。视图的 `implementation` 状态按 channel 报告 bound/available hash 与静态依赖兼容性；该检查不重新扫描 skills 或调用运行时 credentials、MCP 和宿主 callback。

模型/工具选择通过 `Session::configuration()` 与 `configure(values, branch_id)` 更新。`channel.tools` 是用户工具上限：interactive `conversation.tools` 省略时继承上限，显式空数组关闭用户工具，显式名称列表与上限求交；workflow/loop 的具名 `configurations` 遵循相同规则。配置没有 `roles` 或 `modelTools` 别名。知识目录通过 `configuration.knowledge.directory` 声明，session 创建时冻结其内容；input 可选择的技能以 `skill:<id>` 成为参考材料，并进入该 input 的来源授权，不自动追读链接、工具权限或委派权限。没有 `load_skill`、`preloadSkills` 或通用 hooks 的运行时接口。具体 JSON 与替换语义见[共同 session-configuration 合同](../../openspec/specs/session-configuration/spec.md)及[Rust native-runtime 约束](../openspec/specs/native-runtime/spec.md)。

提交输入先做当前权限和输入处理，再在 `Stored.state` 的 Tokio owned guard 内复核执行资格、requestId 和队列/调度状态，接纳记录与相关初始事实同批提交。锁内没有异步授权或网络等待。`commit_locked` 还为 interactive 消息分配稳定位置，提交成功后捕获该次通知的视图与消息，避免观察者授权等待时被后续状态覆盖。

执行侧的 `active_commit`/`checked_commit` 在同一 session 锁内核对 ready、server closed、journal faulted、epoch、输入 stop/terminal、deadline，以及 workflow 所需的 active/revision/settled 条件。异步调用前做检查不够：授权等待或网络请求结束后，session 可能已经关闭或推进，所以采用结果仍须回到这个边界。

`Stored::records()` 在锁内克隆 `Records` 的根 `Arc`，取得不可变版本，跨 await 继续读同一组记录。`Records` 位于 `journal`，封装 `Arc<BTreeMap<String, Arc<Value>>>` 及同边界派生的索引 Arc；获取快照为 O(1)，不复制索引或历史正文。`get`、索引及 iterator 返回 `&Value`，需要修改单项或输出业务 JSON 时才克隆该项。

候选表首次 `insert` 通过 `Arc::make_mut` 复制索引键与记录引用，未改记录继续共享；替换记录获得新 Arc。因而旧快照保持原状态，候选校验失败或写入失败也不会污染已发布版本。候选索引复制仍为 O(记录数)，不是持久树的 O(变更数) 更新；模型 payload 投影成本仍然存在。热提交已按写集复用完整校验规则，旧引用可能失效时完整回退；cold 保留逐批完整校验，边界和测量见 [Journal 候选与写集校验](journal-candidate-validation.md)。共享快照消除的是每次快照及候选表克隆隐式复制全部正文的路径，没有容量承诺。实现与对抗性验证见[已归档的 share-record-snapshots](../openspec/changes/archive/2026-10-26-share-record-snapshots/design.md)。

## Tokio 并发、停止和观察

每个 session 保存至多一个活跃 worker 和一个 timer。`schedule` 将 `drive` 放入 `tokio::spawn`，worker 顺序处理该 session 的工作；四类 channel 在 `drive` 中选择 generation、主 conversation 或 workflow 路径。loop timer 只负责按已保存时点唤醒，真正接纳在 session 锁内再检查停止与 epoch。服务级模型/工具并发分别由 `Semaphore` 管理，等待人数由 `Permits` 的计数限制；这不改变工具批次串行执行的合同。

`watch::Sender<bool>` 传播本地停止，worker 用 `tokio::select! { biased; ... }` 优先响应；显式取消还先保存停止事实，在同一锁边界取出目标 worker/timer，再 `abort` 并等待任务结束。epoch 让旧异步调用失去提交资格，不能只依赖 future 已被丢弃。取消已完成旧 turn 不取出当前 turn 的 worker，相关回归见 [`audit_runtime.rs`](../tests/audit_runtime.rs)。

`Stored::close` 禁用 ready、递增 epoch 与 `observer_generation`、清空 partial，发送关闭通知，并停止及等待 worker/timer。它保留业务检查点；`AgentServer::close` 额外串行化整个服务的关闭、逐个关闭 journal，保存所有调用共享的关闭结果并释放卷登记。应用应显式 await 关闭；`Arc` 的析构不能执行异步收尾。

取消 future 只中止本地等待，不证明远端模型或工具未执行。普通工具和 RMCP 绑定都必须按持久 attempt/evidence 决定恢复；`replay: never` 的未知外部结果不能再次调用。`BoundTool::close` 在正常工具执行路径显式调用，但超时或 worker abort 会丢弃 future，不能保证这段异步 close 已运行完毕；远端动作仍须按未知结果处理。

观察使用 `broadcast` 通知，容量当前为 32；每次交付重新检查读取权限，关闭通过 `observer_generation` 使已有观察资格失效。慢观察者落后于缓冲后结束为 `slow-observer`，通过查询和重新订阅取得保存状态。interactive partial/delta 为运行中视图，消息与终态来自已提交事实。HTTP SSE 使用同一 `Session::watch`，并在事件和 15 秒 keep-alive 前重新认证主体与读取权限；连接断开只丢弃观察流。

Chat Completions 的 text/reasoning partial 以 `requestRef+attempt` 分开保存在进程内；session activity snapshot 可带当前 `partials`，session SSE 对每段内容发带 `kind`、`blockIndex`、`sequence` 及 conversation/turn identity 的 delta。retry、失败、取消和 close 清除对应 preview，不记入 journal。完整响应的 canonical blocks 存在 session `artifacts/`，request 记录保存带长度和 SHA-256 的正文引用；内存 Records 和 SDK 投影仍保留完整 `result.text`/`blocks`。`native_codec` 在 Journal 编码时省略可由 request 重建的 text、blocks、assistant message、interactive turn/input terminal 正文及 timeline/safe-point 中固定形状的相同副本；冷重放先按引用校验并 hydrate，再运行原完整记录 validator。空工具响应无需正文文件。`Session::response(request_ref)` 和 HTTP `/responses/:requestRef` 按原 input binding/source 与当前 read 权限读取已接纳结果，rewind 后仍可查旧分支请求。`Session::context(request_ref)` 与 HTTP `/context?requestRef=...` 可在 request 冻结后读取同一原 input/binding 下的模型窗口、保存的估值、payload 输出预留和 headroom；它不要求 result 已产生、不调用模型或重算历史，未知预算项保持 null。assistant history 的正文 `content` 保持 text-only，`blocks` 保留类型，Chat Completions 下一次请求将 reasoning 内容合并回 `reasoning_content`。

## 同步文件与 JSON

`Journal` 直接使用 `std::fs::File`、`Read`、`Write` 和 `Seek`。打开会读完整文件并重放完整 JSONL 行，尾部不完整片段在只读打开时忽略，在显式 `repair_tail` 时截断。`commit` 先校验候选记录、编码批次，再写 JSON 和换行；只有写入成功才更新内存 records/seq。写入失败会 fault session，之后不能继续沿旧内存派发。

每批提交仍使用 `write_all`，journal `close` 才调用 `sync_all`，没有逐批 fsync 的掉电持久性承诺。runtime 的重放、修尾、提交、关闭、附件、服务目录及 async 列表/恢复枚举进入 Tokio blocking pool；crate-private `Journal` 和 session 目录枚举保持同步实现，crate root 仅公开的文件工具 `hash_artifacts` 也保持同步。

`StateGuard::blocking` 将 Tokio `OwnedMutexGuard<Runtime>` 移入阻塞任务；同一任务完成写入、发布和通知后归还 guard。取消 await 不撤销已取得的所有权，关闭须异步取得同锁，因而等待在途事务完成再使旧 epoch/观察 generation 失效。尚未取得所有权的旧调用重新核对资格。状态读取异步等锁，单 session 读取仍会等待其磁盘事务，其他 session 不等该锁。全局 registry 不跨 replay 持锁；并发同 key 最终只采用一份 `Stored`，未采用的只读 replay 不取得 append 文件。选择与受控证据见 [isolate-blocking-storage](../openspec/changes/archive/2026-10-26-isolate-blocking-storage/design.md)。

较大工具证据写临时文件后 rename 为附件，再提交 ref、字节数和 SHA-256；读取重新核对长度/hash及访问资格。附件文件本身不是可读授权，也不替代 journal 中的调用、证据与回执配对。

类型边界目前是混合的：`Kind` 有 serde 的 lowercase 映射；`Authorization` 是 enum；`ServerOptions`、各句柄和上下文是 struct。模型 attempt 已用私有 `Attempt` 表达必需字段，`Option<AttemptOutcome>` 区分结果未知与互斥的 `Result`、带 code/retryable/retryAt 和可选 details 的 `Error`；采样、重试、累计 usage 更新及摘要剩余额度实际使用该类型。公开 `Error` 可选携带结构化 `details`，由受控 SDK 错误点构造；input stop/terminal 和失败 ToolCall 沿原 Journal 事实保存，HTTP、watch result、wait 与 ToolFact 复用相同投影，不建错误账本。它在读写单项时与原 JSON journal 转换，`Records` 仍是唯一权威账本，没有 typed cache 或第二份状态。serde 保留扁平 camelCase 字段、未知顶层扩展；usage 保存五个可选安全整数与 finalFields，字段确认和数值同批合并，缺失保持未知，累计观测覆盖而不相加。读取拒绝缺字段、非法终态/错误字段组合及 key 不一致，避免 optional flattened enum 吞错或扩展覆盖 typed 错误字段。实现边界见 [type-core-records](../openspec/changes/archive/2026-10-26-type-core-records/design.md)。

channel/provider 配置、principal、其余持久记录、payload、模型事件和公开投影仍使用 `serde_json::Value`，没有宣称整个 core 已类型化。这次加强的是损坏 attempt 的拒绝边界，合法记录和共同外部合同保持不变。

Rust API 使用 `create_session`、`deadline_at` 等 snake_case；配置与输出 JSON 保留 `maxOutputTokens`、`deadlineAt` 等共享拼写。当前大量 JSON 由 `json!` 显式构造，不存在将所有 Rust struct 自动序列化为共享合同的统一机制。应用可在 handler 边界用 serde 将业务正文转为自己的类型，再返回 JSON；不应为未来类型化预建一套平行 record 账本。

## OpenAI 协议与 MCP

`Protocol::stream(Value) -> Result<ModelStream>` 是模型边界，`ModelStream` 为 `Pin<Box<dyn Stream<Item = Result<Value>> + Send>>`。当前 `ChatCompletions` 使用 reqwest 直接实现 Chat Completions HTTP/SSE，未使用 OpenAI SDK。适配器把内部 `toolCalls`/`callId` 映射到 provider 的 `tool_calls`/`tool_call_id`，按 provider 选择输出额度字段及认证头，处理分块 UTF-8、结束标识、工具参数增量、usage 和错误分类。

Chat Completions adapter 仅识别 `delta.content` 与真实的 `delta.reasoning_content`：同帧先处理正文再处理 reasoning，跨帧保留接收顺序，相邻同类内容并入同一 block。摘要、签名和 opaque 字段不作为文本。没有 blocks 的自定义 Protocol result 被表示为一个 text block，绝不推断 reasoning。core 对一个模型结果中全部 text/reasoning blocks 合计限制为 1 MiB；Chat Completions adapter 另限制 SSE wire 响应为 512 KiB。工具传入模型的 `maxModelOutputBytes` 仍只限制工具正文，不是模型输出上限。request 的 `text` 与 assistant `content` 只含普通正文。

一次 `stream` 发起一次 HTTP POST。请求冻结、attempt 登记、重试次数、原期限、执行前授权以及结果采用位于 core；adapter 不另造业务重试循环。输入估值按 wire 消息与工具 JSON 的 UTF-8 字节数约每三字节一个 token 计算，是工程近似，不是 provider tokenizer。受控协议测试验证格式与失败路径，不等于任意 OpenAI 兼容 endpoint 均已真实验收。

`mcp` feature 才编译 `mcp.rs` 和导出 `define_mcp_tool`。它使用 RMCP 官方客户端的 Streamable HTTP transport，在原 tool deadline 和 watch 停止信号内完成凭据解析、连接、list 与 call；绑定及调用前后比较远端 schema，并把工具列表变化/连接失效视为不能继续采用的变化。结果接受文本 content 和 structured content，经同一个 `Tool`、参数 validator、证据保存和有限输出路径处理。

## 后续独立债务

| 问题 | 当前依据 | 后续工作边界 |
|---|---|---|
| 模型 attempt 以外的核心状态仍依赖动态 JSON | input、request、conversation、tool call 和 compaction 保持原 JSON 表达 | 本次 [attempt 闭环](../openspec/changes/archive/2026-10-26-type-core-records/proposal.md) 已实施；其他记录仅在对应真实变更需要时再评估，不预建 DTO、兼容层或批量重写 |

共享记录快照、阻塞存储隔离及模型 attempt 闭环均已实现、审查并归档。原始审查事实仍保留于[历史记录](../../docs/native-sdk-audit.md)。后续重构须保留共享的提交、当前授权、停止优先级与显式恢复不变量，并通过相应竞争路径测试。

## 调查结果与已提交工具事实

workflow/loop 用 `configurations` 保存具名普通配置，`WorkflowContext::investigate` 使用所选配置的 `end` JSON Schema。`ServerOptions::registered_tools` 注册全局用户工具；channel 的 `tools` 是用户工具上限，配置省略 `tools` 时调查 conversation 继承该上限，显式列表与上限求交。SDK 将本机 `end` 注入实际模型工具定义和初始 system 消息；调查配置仍须提供 `end` schema。业务 `Tool` 和 MCP 工厂不能注册系统保留名。模型请求冻结当时实际提供的工具 schema，恢复不读取新注册表来解释原候选。`WorkflowContext::request` 仍用于无工具的直接请求，返回原来的 `text`；generation 与 interactive 主 conversation 不使用调查完成协议；interactive 委派子项仍由 `end` 完成。工具上下文提供 `configuration_key`、`generation` 和 `parent_conversation_id`。

调查完成返回 `{status:"completed", ref, callRef, candidate}`。`candidate` 与工具事实中的参数、证据共用 `ToolValue`：小值为 `{value: ...}`，大值为 `{ref:{callRef,field,bytes,sha256}}`。内联阈值为 `min(8192, maxModelOutputBytes)`。终态只存成功 `end` 的 `callRef`，读取时从原工具证据投影候选；不会复制候选账本。父 handler 仍须检查候选和所需工具事实，再调用 `save` 或 `finish`。

批次接纳后、任何派发前检查 `end` 独占条件；混合/多个 `end` 的全部调用分别配对为 `end-exclusive-batch`，没有外部执行。无效参数允许在原额度内纠正。workflow/loop 调查的正常无工具文本停止会保留原 request.result，在同一 `checked_commit` 中追加非空 assistant 正文和固定 system 运行时反馈、消费 `turn.request`；空正文只追加反馈。反馈不是接纳输入，不创建 submission、授权或工具回执。原循环继续使用累计模型/工具额度和原期限；持续遗漏由 `model-call-limit`、deadline 或 `context-budget` 收尾，没有专用纠正计数器。`stop=stop` 同时携带工具调用按 `invalid-output` 拒绝。证据、工具配对和调查终态分别持久提交，成功后不再采样。end 当前权限否定为 `tool-permission-denied`；权限未知会阻塞，显式 `resume` 沿原输入期限继续。停止和 epoch 检查仍在原提交边界生效；调查终态与文本纠正提交在锁内另外复核子调查期限；纠正也核对原 turn 和 request.result，模型请求与活跃调查的授权在等待前后均使用父子较早期限，授权等待跨过子期限时，deadline 先于 Denied/Unknown 的处理；已成功调查只按父流程期限采用原候选。纠正前、纠正后及下一请求冻结后的恢复分别消费原结果或沿已冻结请求继续，不重复反馈和已完成取证。system 反馈可进入原阻塞压缩路径，不会被重建成历史已接纳输入。

公开只读接口集中于 `Session::tool_facts` 和 `Session::read_tool_value`，`WorkflowContext` 委托同一实现。`ToolFactsOptions::new(request_id)` 默认每页 50 项/65536 字节；可设置 `until_commit`、`cursor`、`limit`（1..100）及 `max_bytes`（256..65536）。父 context 隐式覆盖为本次 request ID。调查引用必须属于该 submission；跨 session、调查和 submission 的调用引用不能互相替代。

事实从原 call 记录投影，仅交付已配对的调用，包含 `investigationRef`、`submissionId`、`callRef`、`name`、`outcome` 和 `commitSeq`，以及存在时的 `arguments`、`code`、`details`、`evidence`、`isError`。`arguments` 只在原 schema 验证成功后出现；`outcome` 区分 `succeeded`、`failed`、`not-executed`、`cancelled`、`unknown`，不解析格式化消息。外部适配器将无结果证据的未知异常映射为 `external-outcome-unknown`，Rust `Error` 中已有的结构化原因保持原 code；显式 `isError` 结果保留证据并记为 `tool-returned-error`。证据存在不代表已成功配对。

records 与默认提交位置在同一 session 锁内捕获，分页按终结提交位置和调用引用排序。cursor 绑定 session、调查、request 和固定提交位置；整个 JSON page 受字节限制，必要时将内联值改为引用，最小引用也放不下则返回 `fact-page-too-small`。不创建历史全量快照或第二份持久索引。

`read_tool_value(investigation_ref, request_id, call_ref, ToolValueField::{Arguments,Evidence}, offset, max_bytes, until_commit)` 分片读取原 JSON UTF-8 字节，`max_bytes` 为 1..65536，返回 `{text,nextOffset,done,bytes,sha256}`。传递 page 的提交边界可阻止读取较新的调用；每片可按 `nextOffset` 继续还原完整 JSON。引用不是权限：page 与每个值读取复查所属主体、知识/工具来源及实际 `{name,arguments}` 的当前 read 授权。终态重启后也可读取，不触发执行授权、模型、工具或隐式恢复。附件沿原长度/hash 校验与阻塞文件隔离路径读取。

`Session::activity(conversation_id)` 从同一 Journal 快照派生当前 conversations 与 requests；`watch_scope(request_id, conversation_id)` 选择原 input watch 或 session activity watch，两个 scope 不能同时提供。session 观察发首个 snapshot，之后对提交的活动投影发 activity；工具记录变化另发只含身份、状态、时间和 SHA-256 原参数摘要的 tool 事件，不携带参数或结果。没有已保存时间时投影 null。Timeline session 只显示当前分支输入关联的 conversation。工具事实可用 `ToolFactsOptions::conversation` 读取 interactive 主 conversation 或其原输入所属 child；child 事实按 child 自身 turn 和 submission 归属，不要求 turnId 与主输入相同。workflow/loop 使用 `requestId+investigationRef`。所有事实都含原 conversation 的真实 `conversationId`，workflow/loop 另外含 `investigationRef`；参数和证据通过 `read_conversation_tool_value` 或 `read_tool_value` 分片读取。两类读取均固定 request、turn 和 commit 边界并复查原 binding 来源的当前 read 授权，授权等待后再次验证 session 仍有效。删除完成后旧句柄不可读取事实或值；response/context 在定位 ref 前先检查基础 session read 授权，因此基础读取被拒时已知与未知 ref 均返回 403。完成后的 workflow 进度仍通过 `find_input(request_id).progress` 读取。


## Timeline 与安全点

interactive/workflow 在原 `publish_commit` 中保存完整提交节点及 current `{branchId, head}`。节点仅固定主 conversation 的必要版本，安全点另外固定原输入与 workflow checkpoint/progress；所有原调用仍保留原 owner。rewind 同批冻结原分支、建立新分支/history-base、选择 current 并保存 operationId 回执，确认后失效旧 epoch/观察 generation。新分支不启动 worker，workflow 的显式新接纳跳过 parse/initial 并采用新期限和额度。

主 conversation 的新 history id 共享原序列前缀，旧请求的 history id/count/compaction/notes 不变。`timeline::Sequence` 用不可变 Arc 叶块与平衡节点做范围与稀疏查询；采用状态由冻结请求或 conversation 版本固定，不由消息 root 判等。完整重放仍校验原始引用和父子收尾；D-J01 已优化热写集与无关索引更新，主 BTreeMap 首写及完整 cold 的保留成本见 [Journal 设计与验证](journal-candidate-validation.md)。API、复杂度和验证边界见 [timeline-branches](timeline-branches.md)。


## 父子 conversation 委派

共同语义见 [conversation-delegation](../../openspec/specs/conversation-delegation/spec.md)。workflow/loop 的调查与 interactive 主 conversation 可在 channel 顶层配置 `delegation: {targets, maxGeneration, maxChildren}`。targets 是带 `end` schema 的具名配置，根代数为 0；`maxChildren` 限制 session 同时未终结的子项数。未配置 delegation 时不注入系统工具。宿主不注册 `conversation_create/observe/cancel/message`，这些名字由 SDK 保留。

`core/execution/delegation.rs` 复用原记录和提交锁。create 按父 turn 与 key 定位原子项，子记录与创建回执同批保存，随后由 Tokio 任务并发驱动原调查循环。每个子项冻结目标模型、指令和出生工具上限；用户工具按 channel 上限、目标配置、原输入选择和当前授权计算，不与父 conversation 当前工具列表求交。子项达到限深时，工具 schema 和初始指令移除 create；实际创建仍在提交锁内检查。初始 system 消息包含自身、父级 conversationId 与 generation，压缩时保留该系统上下文。

任务内 `CONVERSATION_SCOPE` 为模型、普通工具及原 `checked_commit` 提供局部资格。检查沿当前父 turn 追溯祖先；子项失败和 `conversation_cancel` 关闭目标子树，父级与兄弟不会被写成输入失败。ToolContext 的 watch 接收本地子树停止，并接收全局停止传播；这是本地取消通知，不证明远端动作撤销。正常父终态等待直接子任务完成清理，祖先终结前所有后代必须收尾。运行时关闭停掉执行任务，保留原记录供显式恢复。

observe 只投影状态、活动类别及计数。省略 `conversationIds` 仍选择直接子项；显式 ID 可选择同一 input 和当前有效根树中的其他 conversation，cancel 仍只接受直接子项。`wait=true` 先订阅现有 commit broadcast，再在原 state 锁内检查候选依赖环并保存首次派发；等待期间释放锁和模型/外部工具并发许可。依赖图从活动父级到未终结子项的收尾边、以及原 ToolCall 中仍阻塞的等待边派生。若目标可达 caller，回 `wait-deadlock` 和 `wait-cycle` 定位信息，不停止目标。消息优先唤醒，其次任一目标终结；通知丢失时重读 Journal 快照。创建回执含原 ID 的可调用 wait 对象，完成后仍只返回状态摘要。没有 synthetic turn、后台采样或定时轮询。

send 按接收方模型和当前 read 授权验证发送方来源，再将原来源调用引用与回执、收件事实按同一原 callRef 原子保存；读取某工具产生的材料不要求接收方也能执行该工具。接收者在没有 request/batch 的闭合边界消费一次，历史正文明确标记内部发送方。send 与成功终态共享锁次序：先接纳的消息必须在完成前处理，先终结的目标拒收。内部消息不会新建用户 input 或授予权限。主 interactive 历史公开可选 senderConversationId；模型 wire 去掉该元数据，保留正文中的来源标记。子项历史与流片段不进入主历史及 partial。

内部 tool 消息保留原 callRef，模型 wire 剥离该引用；闭合历史中的 ask/send 来源沿原记录递归追溯，消费和后续实际模型派发继续检查当前读取权。

ask 固定目标最近闭合有效历史、sourceCommit 和原工具调用引用，复用原 request/attempt 发起独立无工具请求。问题计入调用者模型额度，usage 的 purpose 为 ask，子项和问答都归原 submission。采用前、模型实际派发前和恢复时复查当前模型与来源 read 权限；目标曾经 ask 获取的信息递归追溯原来源，不要求来源工具名属于接收方可执行工具集。已终结子项可回答固定结果，ask 不改写其历史或重新启动它。

专测见 [delegation.rs](../tests/delegation.rs)；[delegation_contract](../examples/delegation_contract.rs) 只经公开 SDK 和模型工具回执验证两种 channel、并行子项及无工具问答，可供三语言共同脚本和打包消费者使用。
