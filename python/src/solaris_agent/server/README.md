# server:进程内运行时

## 用途:

装配部署资源并管理跨 session 生命周期:创建/打开/列出/删除/恢复/关闭 session,持有 registry、数据卷生命周期锁与服务级模型/工具并发许可。

## 架构位置与职责边界:

- 进程内运行时而非网络服务——对外 HTTP、认证、SSE 归使用方。
  - server 装配时取得数据卷单写者锁([storage.VolumeLock](../storage/lock.py))并持有至 `close()`;每个 session 的记录状态由 session 句柄及 storage 管理,server 不持有另一份 session 状态副本,也不替代 session 的输入提交边界。
  - 职责详情见 [arch_example/server](../../../../arch_example/server/README.md)。

## 当前功能:

- 已实现 `create_agent_server(data_dir, channels, providers, authorize, resolve_credential, protocol?, registered_tools?, mcp_sources?)`——校验 provider 声明与 channel→provider/model 目录绑定、
  - mkdir 数据目录、
  - 协议可注入(缺省 ChatCompletions)、
  - 装配即取得卷锁(被他进程持有时 volume-already-open 409 + storage-owner 约束详情)。
  - 装配保持同步:声明了 `mcp_sources` 时要求宿主已 `await source.connect()`(close-contract-gaps A,见下方「MCP 工具源」),未连接的源以 `invalid-channel` 拒绝;本地装配路径零 MCP 依赖。
  - 装配时对 `channels`、`providers`、`registered_tools` 与 `mcp_sources` 容器各做一次快照,并结构复制每个 channel 与每个本地工具定义(嵌套 JSON 深拷贝,回调保留原引用;公开配置面快照一并深拷贝)后才写入 binding 与 registry;
  - 宿主随后改原列表,或改原 channel 的 `limits`/`tools`、原工具的 `parameters`,都不会改变已采用定义。
  - 已连接的 MCP 源对象不复制,仍是 `refresh_mcp_tools` 管理的同一实例。
  - `registered_tools` 为 server 级本地工具注册(list[`ToolDefinition`],名称唯一,非法条目拒绝 invalid-tool);
  - interactive channel 声明的 `tools` 名单在装配时逐名解析为有效用户工具上限(未注册名拒绝 invalid-channel,由 session 持有供执行链使用,见 [core/tool](../core/tool/README.md));
  - generation channel 结构上不获得工具;
  - workflow channel 无 channel 级 model,装配时逐个解析 `execute.configurations`——每个配置独立解析 provider/model 目录条目;
  - 配置或 delegation target 的 `tools` 省略则继承可继承面(workflow/loop 为 server 注册面全部用户工具,interactive target 以该 channel 已解析的 `tools` 为上限),
  - 显式 `[]` 无用户工具,
  - 显式名单与该面求交(未注册名拒绝 invalid-channel,刷新时落出注册面的名字直接退出而不拒绝刷新),
  - 绑定随 session 供调查与直接采样使用(见 [core/execution/workflow](../core/execution/workflow/README.md));
  - loop channel 的 `execute` 与 workflow 同形,按同一路径解析绑定(见 [definitions](../definitions/README.md) 与 [session](../session/README.md) 的 loop 段);
  - 声明了 `delegation` 的 channel(interactive/workflow)在装配时把每个 target 解析为同类运行时绑定(`{targets: {name: (配置, model 条目, provider, 工具名单)}, maxGeneration, maxChildren}`,见 [definitions](../definitions/README.md) 与 [core/conversation/delegation](../core/conversation/delegation/README.md)),
  - 随 session 持有。
  - 绑定解析完成后,每个采纳的 channel 副本按这些有效面重建公开配置面:`main` 取该 channel 已解析的用户工具,workflow/loop 各配置与 `delegate:<target>` 取各自 binding 的工具面,generation 无工具选择器;
  - `tools` 选项不超出有效面、宿主默认就是该面,因此省略 `tools` 的 conversation 也能开放选项,而 PUT 选中有效面外的名字仍 `invalid-configuration`。
  - 只有采纳副本变化:原 channel 声明、其声明期默认值以及只取声明名的 availableHash 都不动(见 [definitions](../definitions/README.md) 的公开配置面一段)。
  - 这次重建在装配时执行一次,并在每次 `refresh_mcp_tools` 提交注册面时按刷新后的面再执行一次(见下方「MCP 工具源」)。
  - 卷锁生命周期:server 自装配起在进程内锚定自身,锁 fd 持有至 `close()` 完成或进程退出——丢弃全部引用不释放锁(不依赖 GC,无 `__del__` 兜底),宿主必须显式 `close()`;
  - `close()` 为 async 收尾:逐 session 先取消并在各自有界期限内等待在途任务结算(期限 + 固定宽限,超时不再等待并记录被放弃 attempt 的 stop-unknown)再关闭 Journal,
  - 随后逐个关闭 MCP 连接(单 session 或单连接清理失败——含非 ServiceError、被取消或中断——不影响其余,try/finally 保证 server 置 closed 并释放卷锁,首个失败最后抛给调用方);
  - closed 后任何 `create_session` 返回 server-closed 503。
  - `AgentServer.create_session(channel, session_id, principal)` 按 `(channel, session_id)` 幂等:内存 registry 命中或打开 `data_dir/<channel>/<sessionId>.jsonl` 后,
  - 先核对持久 session record——channel 与请求不一致(错放日志)拒绝 corrupt-session 503;
  - record 的 owner principal 与请求 principal 的 namespace+id 不一致拒绝 forbidden 403(不泄露存在性;无 owner 的 record 不声明归属,保持可重开)。
  - 新建 session 的初始 record 携带 `owner`(创建者 principal)与 S6 内部 `toolLimits`（只保存显式工具并发声明）；冷开由 Session 复制 channel 并从原快照恢复该值，旧字段缺省仍解释为串行，不采用新部署的上限。
  - 日志为空则持久化初始化新建——interactive session 在同一初始批次创建主 conversation 并写入前缀消息(guard 围栏+声明指令,见 [core/conversation](../core/conversation/README.md)),
  - 已有日志经 `Session.restore` 冷加载重放恢复(已终态/blocked input 返回原视图不重跑,未终态 input 等待恢复;回放记录形状不完整按 corrupt-session 拒绝;尚未接纳任何输入的 workflow/loop session 无检查点也可重开),
  - 被拒绝或初始化失败的日志不进入 registry 并立即释放句柄。
  - `AgentServer.recover()` 为宿主显式恢复入口,
  - 对 registry 内所有 session 收尾未终态 input(workflow session 以检查点为锚续行 advance;loop session 先恢复被打断的轮次,否则按调度状态与当前时间重算下一时点并重装进程内定时器;挂起在已接纳 observe 等待上的对话续等,F7)。
  - 之后另一进程可取得卷所有权并恢复。
  - 未实现:全卷扫描式冷恢复(仍按 create_session/open_session 逐 ID 惰性冷加载)、并发许可、registry 并发屏障。

## MCP 工具源与刷新(close-contract-gaps A):

- 装配:`mcp_sources=[define_mcp_tools(...)]` 声明 MCP 工具源。
  - 宿主在装配前 `await source.connect()`(`core/tool/mcp.connect`:stdio 传输→握手→分页 tools/list,连接与已列工具存在 source 上;已存连接时重复调用幂等返回,失败 `invalid-channel` 且不留半连接)。
  - 同步装配以已列工具名构建注册面:每个 MCP tool 转换为与本地同一形状的 `ToolDefinition`(name=`f"{prefix}{mcp名}"`、parameters 取 0.1.0 JSON schema 子集、parse 恒等缺省、execute=会话上的 call_tool(text 拼接;MCP error→
  - tool-failed、非 text→
  - invalid-tool-result)、sources=`["mcp:<启动命令>:<工具名>"]`、replay=unsafe),
  - 与 `registered_tools` 合并。
  - 未连接的源,或已连接来源里没有名字的工具,都以 `invalid-channel` 拒绝且不建 session。
  - 公开 details 恰好 `{toolSource: 声明的 name_prefix, reason}`,`reason` 分别是 `mcp-source-not-connected` 与 `mcp-tool-without-name`,不回显启动命令、参数或 env;
  - 保留名/重名沿既有 `reserved-tool-name`/`invalid-tool` 拒绝。
  - 装配不打开也不关闭连接。
- `await server.refresh_mcp_tools(source)`:显式刷新入口——重连并重新列出工具后**整体替换该源的注册面**(本地注册与其他源不动),
  - 各 channel/配置/delegation 面按「声明名单 ∩ 新注册面」重解析(源移除的工具从面中消失,对其调用落既有 `tool-not-allowed`;注册面刷新不改部署标识:availableHash 只取声明工具名（省略/显式空/名单三态）,名单在注册面上的增减与 schema 变化都不移动哈希)。
  - 采纳 channel 的公开配置面在同一次提交里按刷新后的有效面重冻(`_rebuilt_surfaces` 先算、`_adopt_surfaces` 与绑定切换同一无 await 同步段),因此**其后的新 `create_session`** 的 `tools` 选项与宿主默认都是刷新后的面;
  - 已存在 session 继续用创建时写进 session 记录的快照,不追溯、不改其输入冻结。
  - 返回 `{"added": [...], "removed": [...]}`(排序的名称 diff)。
  - 候选注册面与绑定完整校验通过才整体切换——失败(断连等 `invalid-channel` 家族;转换失败沿既有保留名/冲突拒绝)沿旧面抛错,不半更新(旧绑定、旧公开面、旧连接都保持),失败时新连接先收尾;切换成功后旧连接才关闭。
  - 刷新不影响已冻结请求:切换后 live session 在**下一模型轮**用新面,正在驱动的 turn 沿其轮首与冻结 specs 一起捕获的工具面执行(`run_batch(tools=...)`),冻结请求不被静默改参。
  - 已知源之外的 `source` 拒绝 `invalid-channel`,非声明对象拒绝 `invalid-tool`,closed server 拒绝 `server-closed`。
- 连接生命周期:每个 MCP 连接由自有任务持有传输与会话(进出都在该任务内,mcp 会话的 anyio 作用域绑定进入任务),工具执行跨任务调用同一会话;`close()` 在 session 收尾后逐个关闭连接,单连接清理失败不阻断其余。

## 会话管理面(close-contract-gaps B):

- `create_session(channel, session_id, principal, metadata=None)` 可携带 JSON object metadata:显式非 object 在持久化前拒绝 `invalid-metadata`/400(零文件、零 session);
  - 合法 metadata 与 session 身份、归属在同一初始批原子保存(session record 的 `metadata` 字段,省略时保持缺省、不写键),幂等重试返回原 session 与**首存** metadata(重试参数不覆盖,已存在 session 上的非法 metadata 同样拒绝且零追加)。
- `open_session(channel, session_id, principal)` 只打开已存在 session:入口先过当前 `read` 三态门(先于存在性解析,拒绝/不明对已知与未知 ID 得到同一拒绝,不泄露存在性);
  - registry 命中核对归属后返回原句柄(幂等),冷 session 经重放恢复并加入 registry,但打开不派发、不恢复——待恢复工作等待宿主显式 `recover()`。
  - 缺失、未初始化(空文件或撕裂的初始批)与已移除(墓碑)的 session 一律 `session-not-found`/404,不新建文件、空 session 或初始化记录。
- `list_sessions(channel, principal)` 为授权只读列举:入口 `read` 三态门(`sessionId=None` 的 channel 级裁决),registry 与磁盘冷日志合并为可见全集、按 sessionId 排序返回(条款未规定分页,给有界全集);
  - 每个交付项再逐项复核调用方当前 `read`(拒绝/不明即停止交付该条,其余照常),record 绑定其他 principal 的 session 不出现且不发生回调。
  - 列举不注册冷 session、不恢复、不调度、不创建;未初始化的孤儿日志跳过,错放/损坏日志如实抛 `corrupt-session`/503,不静默当作不存在。
- `delete_session(channel, session_id)` 仅删除静止 session:以目标 session 绑定的 principal 检查当前 `delete` 动作三态;
  - 忙碌拒绝 `session-busy`/409 且**不隐式取消**——忙时判据复用 `branches.open_work`/`has_open_work`(与 when_idle/rewind 同源:在途调用、排队/待执行输入、活动轮次、未收尾 child、未消费 inbox 投递、closing),
  - 另加一条「loop 调度仍持未来触发」(等待下一时点的 loop 不可删,停止它们是显式 cancel 决定;`stoppedAt`/`blocked` 的静止 loop 可删)。
  - 检查与删除在调用方同步段内完成(无 await,接纳/停止无法插入,授权回调后的忙碌复核先于提交),随后在 session 自己的 Journal 上提交 `deleted` 墓碑记录(串行提交边界内),**先弹出 registry(可见集合),再**关闭 Journal、删除 journal 文件与 `<sessionId>.artifacts/` 目录;
  - unlink/rmtree 失败为 `storage-failed`/503(删除未完成)。
  - 墓碑使清理中断的残件不再被任何入口呈现为有效 session:list 跳过、open 与重复 delete 补完清理后报 `session-not-found`/404(open 自身只读不代清理),同 ID create 先补完清理再初始化**全新对象**(旧句柄只影响旧对象);`recover()` 只遍历 registry,已移除对象天然不会复活。

## 文件

- S3 初建批复用 [session/commit.py](../session/commit.py) 的 timeline 装饰函数:interactive 的 session、conversation、前缀、root/branch/current 与 `interactive-start` 一次追加;
  - workflow 初建批同样建立 root/branch/current,但首个 `workflow-start` 随首次 initial checkpoint 接纳而写入。
  - 初始化成功后才构造/登记 Session,不先写基础记录再补一批 timeline;generation/loop 不建 timeline。
  - Journal 不安装业务 hook 或 branch 状态。

- 原 session birth snapshot 同批保存 `contentVersion: definition.version`，与 `sessionId`、`owner`、`toolSources` 一次提交，四种 channel 均保存创建时的原内容版本。
  - 相同 ID 热命中或换部署后的冷开保留已存值；旧 session 缺失时不补写，也不从当前 channel.version 猜测或回填，F11 InputView 已从该字段读取（[session/inputs.py](../session/inputs.py) 交给 surface `input_view`）。
  - channel 声明了公开配置面时,同一条 session 记录另存 `configuration:{options, values}`(声明投影与创建时的宿主默认,见 [definitions](../definitions/README.md));未声明则不写该键,冷开不按当前 channel 补写。
  - 声明了 knowledge 时,初始化在这批提交之前扫描目录一次,把正文写到 journal 旁边的 `<sessionId>.skills`;session 记录里仍然只有 id。
  - 删除 session 时连同该文件一起去掉。
  - 冷开、recover 和 rebind 不重扫。
  - channel 级实现绑定见下方「实现指纹与显式 rebind」。
  - 显式层的替换是 `Session.configure`(见 [session](../session/README.md));输入级 `selection` 在接纳时由 session 写入（见 session 的 D3），不写在这条创建记录上。

- 原 session record 同批保存内部 `toolSources`（工具名到来源字符串数组）：从已解析的主 channel 用户工具、workflow/loop 各 configuration 与 delegation 各 target 的工具名单复制 sources；仅注册未选择的工具不进入，六个保留系统工具均显式为 []。
  - toolSources 仍是 session 级原绑定，不按输入拆分；输入的模型、工具名与额度选择是另一份 `selection`（session D3）。
  - 仅保存数据，不保存 callbacks、凭证；真实 Journal 拒写时零 session 事实、零 live Session 登记。
  - 冷开不补写缺失字段、不以当前注册表覆盖原来源。
  - 固定 records 的纯解释在 [records/read_sources.py](../records/read_sources.py)；事实公开读取已由 [session/fact_read.py](../session/fact_read.py) 消费 `tool_sources`。
  - 执行派发仍用工具定义上的 sources，不读这条保存。

## 实现指纹与显式 rebind（close-contract-gaps C）：

- `server/implementation.py` 在装配期为每个 channel 计算**全局实现标识**（availableHash）：输入集是该 channel 声明冻结面中影响执行与恢复的部分——instructions、
  - 解析后的目录模型身份（provider id + 目录条目 `{id, wireModelId?, contextTokens?, maxOutputTokens?}`）、
  - 声明工具名（排序去重，
  - 不取注册求交后的解析面；
  - conversation 的 `tools` 在描述符里保留声明三态——省略为 `null`、显式 `[]`、名单为排序名——省略继承与显式空是不同部署声明，哈希不同）、影响恢复的 limits 子集（`maxModelCalls`/`maxToolCalls`——恢复续行的轮次/调查按原事实对新部署上限重查；
  - `timeoutMs`/`maxQueuedInputs` 只在接纳时生效、`maxConcurrentTools` 创建即随 session 快照固化,
  - 三者不影响既有 session 的执行与恢复,
  - 不入哈希）、sampling、workflow/loop 各 configuration（instructions/model/sampling/声明工具名/end schema）、delegation（各 target 同形 + 代数/子数上限）与 loop `intervalMs`。
  - provider 传输字段（baseUrl/auth/outputLimitField）、凭证、回调与其他 channel 的声明不入哈希——无关 channel 或无关装配变化不判不兼容。
  - 序列化取 canonical JSON（sorted keys、无空白、`ensure_ascii=False`）后 sha256,同声明跨重启逐字节稳定;哈希随 binding 元组持有,session 构造时随 `available_hash` 注入。
- `create_session` 初始批原子首存 `binding` 记录（`{boundHash, availableHash, boundAt}`,bound 即创建时的 availableHash;见 [records/binding](../records/README.md)）,创建即绑定。
  - 冷开经 `Session.restore` 读取最新绑定 revision;无 `binding` 记录的旧日志保持原行为（无 `implementation` 视图段、无恢复门,不虚构绑定）。
- `rebind_session(channel, session_id, expected_head, implementation_hash)` 为显式重绑入口:以 session 绑定 principal 检查新 `configure` 动作三态;
  - 解析同 delete（活句柄直用,冷日志加载不进 registry,缺失/已移除 `session-not-found`/404）。
  - 错误优先级固化为「kind→格式→授权→业务」:非 interactive 直接 `unsupported-capability`/400（零 configure 回调,workflow checkpoint 不隐式迁移）;
  - 形状非法 400;
  - 分支头或目标标识不匹配 409（`stale-branch`——整对 `{branchId, head}` 与已提交 current 比对;
  - `implementation-mismatch`——请求标识 ≠ 当前部署标识）,不误接纳并发更新;
  - 静止判据复用 delete 的 open-work 源（在途调用、排队/待执行输入、待提交辅助投递、未收尾 child）,忙碌 `session-busy`/409 且不隐式取消——interactive 的静止即条款的「初始或 turn 已收尾边界」。
  - 全部检查与提交共用一个无 await 同步段。
  - 成功**追加**新绑定快照（初始记录经 `versions()` 保留）、镜像 bound hash 并返回更新后视图（含 `implementation` 三元组）;显式层非空时同一批写成 `{}`(已绑定且层已空则仍零追加)。
  - rebind 不建 timeline 节点、不推进分支头、不改任何既有 input/历史/冻结 request/结果/检查点,也不改创建时的配置快照——只有其后新接纳的输入用新绑定。
  - rebind 本身不写输入 `selection`；其后新接纳才按当时显式层固定选择。
  - 冷 session 可直接 rebind（不经 open,不进 registry,返回视图后关闭句柄）。

- `__init__.py`:包入口,再导出 create_agent_server/AgentServer。
- `agent_server.py`:装配校验与 `AgentServer`(同步装配,要求 MCP 源已连接并以其已列工具合并注册面、按有效工具面重建采纳 channel 的公开配置面(`_rebuilt_surfaces`/
  - `_adopt_surfaces`,
  - 装配与 `refresh_mcp_tools` 共用)、
  - 卷锁持有、
  - 内存 session registry、
  - create_session 同批初始化工具并发快照、
  - 原读取来源、
  - 可选 metadata 与创建时实现绑定、
  - open/list/delete 会话管理面、
  - rebind 重绑入口、
  - `refresh_mcp_tools` 刷新与按声明名单∩新注册面的 binding 重解析、
  - 冷加载、
  - recover、
  - async close 含 MCP 连接收尾、
  - 删除的 `deleted` 墓碑与文件清理);
  - 来源 builder 只从已解析绑定复制数据,装配/刷新共用的解析落点为 `_channel_bindings`/`_refreshed_binding`。
- `implementation.py`:装配期 per-channel 实现标识——声明冻结面的 canonical JSON 描述符与 sha256(输入集与排除项见上方「实现指纹与显式 rebind」)。

## 共同合同:

- [根 openspec](../../../../openspec/) ·
  - [session-service](../../../../openspec/specs/session-service/spec.md)(数据卷单进程独占、创建/打开与恢复各自明确、有限取消与关闭) ·
  - [model-catalog](../../../../openspec/specs/model-catalog/spec.md)
