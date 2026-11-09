# server：进程内运行时

`server/` 负责装配部署资源并管理跨 session 的生命周期：创建或打开存储句柄，返回服务级句柄，持有 registry、服务级模型/工具许可和数据卷生命周期。

## 架构位置与职责边界

职责参照 [arch_example/server](../../../arch_example/server/README.md)。关键边界来自该文档：每个 session 的记录状态由 session 句柄及 storage 管理；server 持有 registry、许可和卷所有权，不持有另一份 session 状态副本。server 不替代 session 的输入提交边界，也不因适配层断连关闭活动 session。

arch_example 把 server 定位为管理多个 session 的进程内运行时，对外 HTTP 路由、认证中间件、SSE 编码与部署信号由使用方实现。Rust 骨架当前没有适配层或网络依赖。

本目录的父模块声明在 crate 根相邻的 [../server.rs](../server.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 的服务入口、F2 的卷所有权与恢复入口、P0 批的归属与 registry 身份、F5 的 server 级工具注册，加 F6 的 workflow 配置绑定：

- `ServerOptions`（`data_dir`、`channels: Vec<Channel>`、`providers`、`authorize`、`resolve_credential`、可选 `protocol`（缺省 Chat Completions）、`registered_tools`）声明一次装配。`Channel` 统一 generation 与 interactive 两种声明；未校验的声明在装配时按 kind 再校验一次。
- `registered_tools`（F5）是 server 级用户工具注册：`define_tool` 冻结的声明按名称唯一登记（重复 `invalid-tool`）；interactive channel 声明的 `tools` 名单在装配时逐名与之求交，未注册名 `invalid-channel`——全局注册本身不授予某个 conversation 调用权，channel 名单才是上限；系统工具（`read_artifact`/`end`）按场景注入，不接受注册。求交后的有效用户工具随绑定进入每个 session。
- workflow channel（F6）没有 channel 级模型：装配时逐个解析它的命名配置——每个配置各自解析 `provider/model`、模型条目与用户工具名单（同一套注册求交规则），绑定随 session 进入执行层。channel 级 provider/model 条目对 workflow 为空，`WorkflowContext` 的请求与调查只按配置采样，凭证也按该配置的 provider 解析。
- `AgentServer::create(options)` 校验 provider 声明与 channel→provider/model 目录绑定、创建数据目录，并以 [VolumeLock](../storage/README.md) 取得卷所有权：卷已被其他进程持有时以 `volume-already-open` 409（details `{"constraint":"storage-owner"}`）拒绝，且不读、不写、不修复该卷的 Journal。
- `AgentServer::create_session(channel, session_id, principal)` 先做 create 动作授权；registry 以 `(channel, sessionId)` 为键（同 ID 的不同 channel 是两个 session，各自有独立日志）。命中 registry 时先按持久记录核对归属再返回原对象；否则打开 `data_dir/<channel>/<sessionId>.jsonl`——日志为空（`seq == 0`）则把 `owner`（调用主体）与 interactive/workflow/loop 的有效工具批上限（`limits.maxConcurrentTools`，缺省有效值1；generation 不带该项）随 session 初始化记录一起持久化后新建；已有日志则先核对持久记录的 channel 与归属，再从原 session 快照还原并发上限，不采用当前部署值，然后经 `Session::restore` 冷重放（已收尾输入返回原结果不重跑，未收尾输入等待恢复）。
- 归属核对：持久化记录的 `channel` 与请求不符时是 `corrupt-session` 503（日志放错了位置）；记录的 `owner` 以 `{namespace, id}` 界定一个主体，与请求主体不一致时是 `forbidden` 403，且不泄露该 session 是否存在；记录没有 `owner` 时不声明身份，仍可重开。
- 新建 interactive session 时，初始化批次除 `session` 记录外同时写入主 conversation 记录与它的 0 号前缀消息（围栏加声明指令），因此第一条输入被接纳时历史已经完整（F4）。interactive/workflow 的首批在 physical append 前调用 session 的纯 `timeline_commit::decorate`，同批建立 root、branch/current；interactive 另有 interactive-start，workflow 创建批无 point。workflow session 的检查点和 workflow-start 随第一条 initial 输入接纳同批写入，因此空 session 重开时没有可收养的检查点（不是损坏）。
- F11 原版本：四种 kind 的首次 session 快照以 `contentVersion` 保存原 `channel.version`，与身份、owner、toolSources 同批提交；热命中和冷开均不追加或用当前部署回填，旧缺字段记录保持缺失。
- F11 原读取来源：首次初始化从已解析 `Binding.tools`、每个 workflow/loop configuration 与每个 delegation target 的有效用户工具提取 `toolSources`（工具名 → 原 sources 数组副本），不收录仅全局注册的未选工具；六个系统保留工具均登记 `[]`。它与原 session/conversation/timeline 初始化共用一次真实 Journal append；拒写不登记活跃 Session，冷开不覆盖也不补写。此最小来源快照不含回调、模型或凭证，不接公开 facts 或执行授权；纯校验读取见 [records/read_sources.rs](../records/read_sources.rs)。
- `AgentServer::recover()` 为宿主显式恢复入口：快照 registry 后逐个 session 收尾未终态输入（`result-unknown`），重复调用幂等；存储失败原样上抛，不静默当作已收尾。
- `AgentServer::close()` 为 async 且**按值消费**服务：先逐个 session 取消并等待在途执行结算（F3），再关闭全部 Journal，最后显式释放卷所有权：关闭不是业务取消，不写停止裁决或终态记录；之后另一进程可取得该卷并按其日志恢复。因为没有可复用的已关闭句柄，"closed 后拒绝 create_session" 由类型系统保证而非运行期标志；结算途中 panic 时服务被 drop 会带走 Journal 与锁句柄，卷同样被释放。

单进程实现：内存 registry（create/restore/close 在同一把锁内可见），冷加载按 `create_session` 逐 ID 惰性进行，无全卷扫描。未实现：open/list/delete 独立入口、全卷扫描式恢复、并发许可、registry 并发屏障（F11）。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`agent_server.rs`](agent_server.rs) | `Binding`（`Channel`+provider+模型条目+有效用户工具+workflow/loop 命名配置绑定）、`AgentServer`（装配、卷锁、server 级工具注册与 channel/配置求交、四类 channel 的目录绑定解析——workflow 与 loop 按 `Channel::flow()` 复用同一套命名配置绑定、`create_session` 惰性冷加载与按 `(channel, sessionId)` 幂等，并在建立 Arc 后 `Session::attach` 交出弱引用（loop 的唤醒据此派生）、`initialize`（`owner`、`limits.maxConcurrentTools` 与 `toolSources` 入同一首批 session 快照，interactive 另写 conversation 与 0 号前缀）、纯 `tool_sources_snapshot` 提取原可派发工具来源、从原快照恢复 `max_concurrent_tools`、`verify_logged`/`principal_key` 归属与 channel 核对、`recover`、按值 async `close` 结算在途执行后关 Journal 并释放卷所有权）。 |
| [`options.rs`](options.rs) | `ServerOptions` 装配结构：数据目录、部署声明、宿主回调、可注入协议与 server 级工具注册。 |
| [`logger.rs`](logger.rs) | 空占位；宿主诊断回调的有限字段交付。参见 [arch_example/server/logger](../../../arch_example/server/logger/README.md)。 |

arch_example 中同属 server 的其他职责（capacity、list、open、recovery scan、implementation identity）当前 Rust 树未设文件，分工见 [arch_example/server/README.md](../../../arch_example/server/README.md)。

[上一级](../README.md)
