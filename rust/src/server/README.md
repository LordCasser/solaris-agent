# server：进程内运行时

`server/` 负责装配部署资源并管理跨 session 的生命周期：创建或打开存储句柄，返回服务级句柄，持有 registry、服务级模型/工具许可和数据卷生命周期。

## 架构位置与职责边界

- 职责参照 [arch_example/server](../../../arch_example/server/README.md)。关键边界来自该文档：
  - 每个 session 的记录状态由 session 句柄及 storage 管理；server 持有 registry、许可和卷所有权，不持有另一份 session 状态副本。
  - server 不替代 session 的输入提交边界，也不因适配层断连关闭活动 session。

`arch_example` 把 server 定位为管理多个 session 的进程内运行时，对外 HTTP 路由、认证中间件、SSE 编码与部署信号由使用方实现。Rust 骨架当前没有适配层或网络依赖。

本目录的父模块声明在 crate 根相邻的 [../server.rs](../server.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 的服务入口、F2 的卷所有权与恢复入口、P0 批的归属与 registry 身份、F5 的 server 级工具注册、F6 的 workflow 配置绑定，加 `close-contract-gaps` B 的会话管理面（create metadata/open/list/delete）：

- `ServerOptions`（`data_dir`、`channels: Vec<Channel>`、`providers`、`authorize`、`resolve_credential`、可选 `protocol`（缺省 Chat Completions）、`registered_tools`、`mcp_sources`）声明一次装配。
  - `mcp_sources` 为空时与未启用 MCP 的装配相同；未 `connect` 的来源以 `invalid-channel`（`mcp-source-not-connected`）拒绝，且不建 session。
  - `Channel` 统一 generation 与 interactive 两种声明；未校验的声明在装配时按 kind 再校验一次。
- `registered_tools`（F5）是 server 级用户工具注册：
  - `define_tool` 冻结的声明按名称唯一登记（重复 `invalid-tool`）；interactive channel 声明的 `tools` 名单在装配时逐名与之求交，未注册名 `invalid-channel`——全局注册本身不授予某个 conversation 调用权，channel 名单才是上限；系统工具（`read_artifact`/`end`）按场景注入，不接受注册。
  - workflow/loop 命名配置与委派目标的 `tools` 是三态：省略继承可继承面（workflow/loop 是整个注册面，interactive 目标以 channel 已解析工具为上限），`[]` 没有用户工具，显式名单与该面求交、未注册名 `invalid-channel`。
  - 求交后的有效用户工具随绑定进入每个 session。
- 绑定解析完成后，每个采纳的 channel 副本按这些有效面重建公开配置面（`effective_faces` + `rebuild_surface`）：
  - `main` 取该 channel 已解析的用户工具，workflow/loop 各命名配置与 `delegate:<target>` 取各自绑定的工具面，generation 没有工具选择器因而不重建。
  - `tools` 选项只留仍在面内且宿主声明过的名字，宿主默认就是该面，因此省略 `tools` 的 conversation 也能开放选择、而 PUT 选中面外的名字仍是 `invalid-configuration`；其余四节与声明期的冻结一致。
  - 重建只改采纳副本：宿主声明原文、其声明期快照，以及只取声明名的 `availableHash` 都不动（见 [definitions](../definitions/README.md) 的配置选择一节）。
  - `create_session` 把重建后的快照写进 session 初始化记录，已有 session 的记录因此不随后续部署或刷新变化。
- workflow channel（F6）没有 channel 级模型：
  - 装配时逐个解析它的命名配置——每个配置各自解析 `provider/model`、模型条目与用户工具声明（三态规则见上；省略该字段的配置继承整个注册面），绑定随 session 进入执行层。
  - channel 级 provider/model 条目对 workflow 为空，`WorkflowContext` 的请求与调查只按配置采样，凭证也按该配置的 provider 解析。
- `AgentServer::create(options)` 校验 provider 声明与 channel
  - →provider/model 目录绑定、创建数据目录，并以 [VolumeLock](../storage/README.md) 取得卷所有权：卷已被其他进程持有时以 `volume-already-open` 409（details `{"constraint":"storage-owner"}`）拒绝，且不读、不写、不修复该卷的 Journal。
- `AgentServer::create_session(channel, session_id, principal, metadata)` 先校验可选 metadata 再做 create 动作授权；registry 以 `(channel, sessionId)` 为键（同 ID 的不同 channel 是两个 session，各自有独立日志）。
  - `metadata` 是可选 JSON object：显式非 object 在任何持久化之前以 `invalid-metadata`/400 拒绝（幂等重试同样先过这一门，零追加），省略与显式 null 保持缺省；命中的初始化批把 `metadata` 与 session 身份、归属原子保存，幂等重试返回首个保存值，重试参数不覆盖。
  - 命中 registry 时先按持久记录核对归属再返回原对象；
  - 否则打开 `data_dir/<channel>/<sessionId>.jsonl`——日志为空（`seq == 0`）则把 `owner`（调用主体）、可选 metadata 与 interactive/workflow/loop 的有效工具批上限（`limits.maxConcurrentTools`，缺省有效值1；generation 不带该项）随 session 初始化记录一起持久化后新建；
  - 已有日志则先核对持久记录的 channel 与归属，再从原 session 快照还原并发上限，不采用当前部署值，然后经 `Session::restore` 冷重放（已收尾输入返回原结果不重跑，未收尾输入等待恢复）。
  - 落在已接受删除且清理被中断的墓碑残件上的重试，先补完清理再在同一 ID 上建立全新对象。
  - channel 声明了公开配置面时，同一批把冻结快照 `{options, values}` 写进 `configuration` 字段；未声明就不写该字段，旧日志与不开放配置的 channel 因此都读成空配置面（见 [session/configuration.rs](../session/configuration.rs)）。
  - channel 捕获了 skills 目录时，初始化批写入之前扫描一次：省略 `ids` 则用发现到的 id 替换本批公开目录，指定列表缺一不可；正文写到 journal 旁的 `<sessionId>.skills`，不进这条记录。
  - 扫描失败不留下 session 记录。
- `AgentServer::open_session(channel, session_id, principal)` 只打开已存在 session：
  - 当前 `read` 裁决先于存在性（拒绝/不明时已知与未知 ID 得到同一拒绝），活句柄按持久记录核对归属后原样返回，冷 session 从重放日志加载并登记，但它留下的工作等宿主显式 `recover()` 才收尾或派发。
  - 缺失、未初始化、撕裂或已被移除的日志以 `session-not-found`/404 拒绝——open 从不创建日志文件、空 session 或初始化记录。
  - 墓碑和 session 记录按键判断，不取整份 `records`；loop/generation 的 hydrate 前缀因此不会在打开时被整份解码。
- `AgentServer::list_sessions(channel, principal)` 是授权的只读列举：
  - channel 级 `read` 把门（授权描述的 `sessionId` 为 null），每个交付项再逐项复核当前 `read`；绑定其他主体的 session 不出现且不发起回调。
  - 列举不恢复、不调度、不创建：冷 session 经 `Session::restore` 只投影视图（`Session::view_projection`），从不进入 registry；结果是排序后的有界全集——合同没有为该入口声明分页。
  - 被移除与未初始化的日志跳过，放错或损坏的日志如实按 `corrupt-session` 报告。
  - 宿主授权回调一律在 server registry 锁外发起。
- `AgentServer::delete_session(channel, session_id)` 仅删除静止 session：
  - 以目标 session 绑定的 principal 检查当前 `delete` 动作三态（对象缺失时不发起回调）；
  - 忙碌拒绝 `session-busy`/409 且**不隐式取消**——
  - 忙时判据复用 [`session/read.rs`](../session/read.rs) 的 `open_work_of`/`has_open_work`（与 `when_idle`/rewind 同源，含已开始的关闭），另加一条「loop 调度仍持未来触发」（等待下一时点的 loop 不可删，停止它们是显式 cancel 决定；`stoppedAt`/`blocked` 的静止 loop 可删）。
  - busy 判据与墓碑提交共享"registry 锁 + session 提交锁"的同一段同步边界，接纳、停止或终态无法插入。
  - 随后在 session 自己的 Journal 上提交 `deleted` 墓碑记录，**先移出 registry（可见集合），再**关闭 Journal、删除日志文件、旁边的 `<sessionId>.index/`、`<sessionId>.skills` 与 `<sessionId>.artifacts/` 目录；unlink/rmtree 失败为 `storage-failed`/503。
  - 墓碑使清理中断的残件不再被任何入口呈现为有效 session：list 跳过、open 与重复 delete 补完清理后报 `session-not-found`/404（open 自身只读不代清理），同 ID create 先补完清理再初始化**全新对象**（旧句柄只影响旧对象）；`recover()` 只遍历 registry，已移除对象天然不会复活。
- 归属核对：持久化记录的 `channel` 与请求不符时是 `corrupt-session` 503（日志放错了位置）；记录的 `owner` 以 `{namespace, id}` 界定一个主体，与请求主体不一致时是 `forbidden` 403，且不泄露该 session 是否存在；记录没有 `owner` 时不声明身份，仍可重开。
- 新建 interactive session 时，初始化批次除 `session` 记录外同时写入主 conversation 记录与它的 0 号前缀消息（围栏加声明指令），因此第一条输入被接纳时历史已经完整（F4）。
  - interactive/workflow 的首批在 physical append 前调用 session 的纯 `timeline_commit::decorate`，同批建立 root、branch/current；interactive 另有 `interactive-start`，workflow 创建批无 point。
  - workflow session 的检查点和 `workflow-start` 随第一条 initial 输入接纳同批写入，因此空 session 重开时没有可收养的检查点（不是损坏）。
- F11 原版本：四种 kind 的首次 session 快照以 `contentVersion` 保存原 `channel.version`，与身份、owner、`toolSources` 同批提交；热命中和冷开均不追加或用当前部署回填，旧缺字段记录保持缺失。
- F11 原读取来源：
  - 首次初始化从已解析 `Binding.tools`、每个 workflow/loop configuration 与每个 delegation target 的有效用户工具提取 `toolSources`（工具名 → 原 sources 数组副本），不收录仅全局注册的未选工具；六个系统保留工具均登记 `[]`。
  - 它与原 session/conversation/timeline 初始化共用一次真实 Journal append；拒写不登记活跃 Session，冷开不覆盖也不补写。
  - 此最小来源快照不含回调、模型或凭证，不接公开 facts 或执行授权；纯校验读取见 [records/read_sources.rs](../records/read_sources.rs)。
- `AgentServer::recover()` 为宿主显式恢复入口：快照 registry 后逐个 session 收尾未终态输入（`result-unknown`），重复调用幂等；存储失败原样上抛，不静默当作已收尾。
- 实现指纹与显式 rebind（`close-contract-gaps` C）：
  - [implementation.rs](implementation.rs) 在装配期为每个 channel 计算**全局实现标识**（`availableHash`,存入 [`Binding`](agent_server.rs)）。
  - 输入集是该 channel 声明冻结面中影响执行与恢复的部分——
  - kind、声明指令、解析后的目录模型身份（provider id + 目录条目）、
  - 排序去重后的声明工具名（interactive 取 `channel.tools`，省略由 channel 自身归一为“没有用户工具”、描述符因此恒为名单；workflow/loop 配置与委派目标取各自 `tools` 声明并保留声明三态——省略为 `null`、显式空集合为 `[]`、名单为排序去重数组，省略继承与显式空是两种部署声明、哈希必须分开；不取注册求交后的解析面，注册面增减与 MCP 刷新都不移动该标识）、
  - 采样声明（输出 token 上限）、影响恢复的上限子集（`maxModelCalls`/`maxToolCalls`——恢复续行的轮次/调查按原事实对新部署上限重查;`timeoutMs` 含 workflow 新声明的输入期限与 loop 的单轮期限,和 `maxQueuedInputs` 一样只在接纳时生效、`maxConcurrentTools` 创建即随 session 快照固化,三者不影响既有 session 的执行与恢复,不入哈希）、
  - workflow/loop 各命名配置的同形声明、delegation 目标与 loop `intervalMs`。
  - provider 传输字段（`baseUrl`/auth）、凭证、回调与其他 channel 的声明不入哈希——无关 channel 或无关装配变化不判不兼容。
  - 序列化取 canonical JSON（`serde_json` 键字典序、紧凑）后 sha256,同声明跨重启逐字节稳定;哈希只在本语言声明面内比较,不承诺与其他语言对同一声明逐字节相同。
- `create_session` 初始批原子首存 `binding` 记录（`{boundHash, availableHash, boundAt}`,bound 即创建时的 `availableHash`;见 [records/binding](../records/README.md)）,创建即绑定。
  - 冷开经 `Session::restore` 读取最新绑定 revision;无 `binding` 记录的旧日志保持原行为（无 `implementation` 视图段、无恢复门,不虚构绑定）。
- `AgentServer::rebind_session(channel, session_id, expected_head, implementation_hash)` 为显式重绑入口:server 层固化「kind→格式→授权→业务」优先级的前两段——非 interactive 直接 `unsupported-capability`/400（零 configure 回调,workflow checkpoint 不隐式迁移）;
  - `{branchId, head}` 必须为恰携两键的非空字符串对象、部署标识非空,否则 400。
  - session 解析与 delete 同形（活句柄直用,冷日志加载不进 registry,缺失/已移除 `session-not-found`/404）;`configure` 三态裁决针对 session 绑定的 principal,回调一律在任何锁外发起（冷路径与并发 create 在同一把 registry 锁下串行,授权在锁外）。
  - 业务复核（分支头 `stale-branch`/409、部署标识 `implementation-mismatch`/409、静止 `session-busy`/409）与绑定追加共享 session 提交锁,见 [session/rebind.rs](../session/rebind.rs)。
  - 全部检查与提交后返回更新后视图（含 `implementation` 三元组）;冷 session 投影视图后关闭句柄。
  - 成功提交同批把非空显式配置层清为 `{}`（`configuration` 与该分支键），因此 rebind 把公开默认选择重置回创建快照而不改写它。
  - rebind 不建 timeline 节点、不推进分支头、不改任何既有 input/历史/冻结 request/结果/检查点——只有其后新接纳的输入用新绑定。
  - 真实入口验证见 [`tests/session_rebind.rs`](../../tests/session_rebind.rs)。
- `AgentServer::refresh_mcp_tools(source)` 重连该来源并重新列出，校验通过后整体替换它的注册面（声明名与新注册求交，缺名不拒绝刷新；省略 `tools` 的配置与委派目标重新继承当前面，新增名字自动进入）。
  - 候选 registry、全部绑定与**按刷新后有效面重建的公开配置面**都在提交前算好：任一失败关闭新连接、保留旧绑定、旧面与旧连接；成功后绑定与新面在同一段无 await 的交换里采纳，其后新建的 session 用新面，已建 session 保持创建记录里的快照。
  - 返回排序后的 `{added, removed}`。
  - 未知来源是 `invalid-channel` / `unknown-mcp-source`。
  - 进行中的轮次使用轮首复制的工具面；下一轮与新建 session 使用新面。
- `AgentServer::close()` 为 async 且**按值消费**服务：
  - 先逐个 session 取消并等待在途执行结算（F3），再关闭全部 Journal，尽力关闭已保存的 MCP 连接，最后显式释放卷所有权：关闭不是业务取消，不写停止裁决或终态记录；之后另一进程可取得该卷并按其日志恢复。
  - 因为没有可复用的已关闭句柄，"closed 后拒绝 refresh/create_session" 由类型系统保证而非运行期标志；结算途中 panic 时服务被 drop 会带走 Journal 与锁句柄，卷同样被释放。

- 单进程实现：
  - 内存 registry（create/open/restore/close 在同一把锁下可见，宿主回调一律在锁外），冷加载按 `create_session`/`open_session` 逐 ID 惰性进行，无全卷扫描。
  - 未实现：全卷扫描式恢复、并发许可（[`agent_server.rs`](agent_server.rs) 模块注释）、registry 并发屏障。
  - 这三项不是 F11；F11 的 `Session::watch` / `Session::response` 已交付。
  - 会话管理面（create metadata/open/list/delete）的真实入口验证见 [`tests/session_management.rs`](../../tests/session_management.rs)。

## 文件

文件 | 当前功能

- [`agent_server.rs`](agent_server.rs)
  - `Binding`（部署实现标识 `available_hash`+`Channel`+provider+模型条目+有效用户工具+workflow/loop 命名配置绑定）、
  - `AgentServer`（装配、卷锁、server 级工具注册与 channel/配置三态解析、
  - 四类 channel 的目录绑定解析——workflow 与 loop 按 `Channel::flow()` 复用同一套命名配置绑定、
  - `effective_faces`/`rebuild_surface` 在绑定解析后与 MCP 刷新候选里按有效面重建公开配置面、
  - `create_session`（可选 metadata 的前置校验与原子首存、`binding` 初始快照同批首存、惰性冷加载、按 `(channel, sessionId)` 幂等、墓碑残件的补完清理）与 `open_session`/`list_sessions`/`delete_session` 会话管理面、
  - `rebind_session` 显式重绑（kind/格式门、live/cold 双路径、registry 锁外 configure 回调）、
  - `delete_busy` 的静止判据、`tombstone`/`clear_session_files` 的墓碑与文件清理、
  - `restore_logged` 冷重开共用段、纯 `tool_sources_snapshot` 提取原可派发工具来源、
  - 从原快照恢复 `max_concurrent_tools`、
  - `verify_logged`/`logged_record`/`principal_key` 归属与 channel 核对、
  - `recover`、按值 async `close` 结算在途执行后关 Journal 并释放卷所有权）。
- [`implementation.rs`](implementation.rs)
  - 每 channel 的全局实现标识:
  - descriptor 只由 `Binding` 的声明冻结面字段派生(kind/instructions/目录身份/采样/恢复上限子集/声明工具名三态——省略 `null`、显式 `[]`、排序去重名单/配置/委派/interval,provider 传输面不入),`hash` 经 canonical JSON(`serde_json` 字典序紧凑输出)后 sha256;纯函数,无 I/O。
- [`options.rs`](options.rs)
  - `ServerOptions` 装配结构：数据目录、部署声明、宿主回调、可注入协议与 server 级工具注册。
- [`logger.rs`](logger.rs)
  - 空占位；宿主诊断回调的有限字段交付。
  - 参见 [arch_example/server/logger](../../../arch_example/server/logger/README.md)。
- [`configuration_tool_intersection_tests.rs`](configuration_tool_intersection_tests.rs)
  - 由 `agent_server`.rs 挂接的 crate 内端到端测试：
  - 公开配置面的 `tools` 选项跟随装配后的有效用户工具面、重建不改 `availableHash`，以及 MCP 刷新增删工具后新 session 用新面（刷新用例要换 crate 私有传输槽，因此与入口同在 crate 内）。

`arch_example` 中同属 server 的其他职责（capacity、recovery scan、implementation identity/rebind）当前 Rust 树未设文件，分工见 [arch_example/server/README.md](../../../arch_example/server/README.md)。

[上一级](../README.md)
