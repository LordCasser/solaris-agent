# `server/` — 进程内服务宿主与跨会话管理

`server/` 负责在进程内装配通道、模型服务商、本机与可选 MCP 工具定义，获取数据卷独占锁，维护已打开会话的内存注册表，并提供会话创建、打开、列举、删除、显式重绑定（`rebind_session`）、显式恢复（`recover`）、MCP 工具刷新与按值优雅关闭入口。

## 架构位置与职责边界

本目录的父模块声明位于 [../server.rs](../server.rs)。本模块是应用接入 Rust SDK 的顶层入口（`AgentServer::create`）：

- **数据卷单写者与按值关闭**：装配成功时立即通过 [VolumeLock](../storage/README.md) 获取 `<data_dir>/.solaris-agent.lock` 的 OS 级独占文件锁；`AgentServer::close(self)` 按值消费服务实例，在等待全部会话在途工作结算并关闭所有 `Journal` 后释放卷锁，在编译期杜绝“关闭后继续调用服务句柄”的误用。
- **装配期完整性校验与有效工具面重建**：一次性核对所有 `providers`、`registered_tools`、`mcp_sources`（要求传入时已连接）与 `channels` 的引用关系，解析每个通道、命名配置与委派目标的三态工具交集，按有效工具面重建会话公开配置快照（`rebuild_surface`），并为每个通道计算确定性的 SHA-256 实现指纹 `available_hash`。

## 核心能力

1. **每通道实现指纹计算（`implementation.rs`）**：
   - 从通道类型、系统指令、模型身份、采样与恢复限额、声明工具名三态、规范化非空 `deferred_tools`、命名配置、委派目标配置及 `loop.interval_ms` 提取规范化 JSON 并计算 SHA-256 哈希（`available_hash`；省略与空 `deferred_tools` 保持原指纹）。
   - 主模型、命名配置或委派目标使用精确地址、非空 query、非空静态头或自定义鉴权头时，绑定包含 Provider 的地址选择、query、小写头名及头值、协议、输出上限字段、鉴权方案和凭证引用。空映射及显式默认值与省略等价，密钥值在发送时解析。传统 Provider 保留原指纹。
   - `create_session` 在初始化批次写入 `binding` 记录（`boundHash = available_hash`），供后续 `view()`、`list_sessions`、`recover` 与 `rebind_session` 核对实现兼容性。
2. **会话生命周期管理（`agent_server.rs`）**：
   - `create_session`：校验可选 JSON 对象 `metadata` 与 `create` 权限，按 `(channel, session_id)` 复合键幂等初始化或冷加载会话，核对归属主体（`principal`）。
   - `open_session`：先执行 `read` 权限检查再打开已存在的会话日志，缺失或已删除会话返回 `404 session-not-found`，不创建新文件也不触发恢复。
   - `list_sessions`：按 `sessionId` 字典序分页列举通道会话，执行通道级与逐项 `read` 权限过滤（冷会话仅读取投影而不注册进活跃表）。
   - `delete_session`：校验目标会话存在性、`delete` 权限与静止状态（无在途工作且无等待触发的 `loop` 调度）；静止时先写入 `deleted` 墓碑再移出注册表并清理磁盘日志与附件。
   - `rebind_session`：在 `interactive` 会话空闲安全边界校验 `configure` 权限、`expectedHead` 与目标 `implementationHash` 后，原子追加新绑定记录并将显式配置层重置为空。
3. **可选 MCP 工具热刷新（`refresh_mcp_tools`）**：
   - 重连指定 `McpToolSource` 并拉取最新工具列表，在锁外完成新工具定义转换、通道三态工具交集重算与公开配置面重建后，在无 `await` 临界区内原子替换服务绑定，返回 `{added, removed}` 工具名列表。`search_skills` 与 `load_skill` 经前缀映射后仍属全局保留名，通道是否启用技能发现不影响拒绝；装配或刷新命中保留名时在发布任何新注册面之前以 `reserved-tool-name` 拒绝，失败关闭新连接并完整保留刷新前工具面。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../server.rs](../server.rs) | 父模块声明，导出 `AgentServer` 与 `ServerOptions` |
| [options.rs](options.rs) | 定义 `ServerOptions` 装配配置结构体（数据目录、通道列表、Provider 目录、授权与凭证回调、可选注入 `Protocol`、工具注册表与 MCP 源）。省略协议时服务内部保存 `None`，派发走内置 Chat |
| [agent_server.rs](agent_server.rs) | 定义 `Binding` 与 `AgentServer`：实现服务装配、三态工具解析与 `deferred_tools` 注册/上限校验、公开配置面重建、初始化快照（含 `recall: []`、`search_tools: []`、`search_skills: []`、`load_skill: []` 的 `toolSources` 及非 generation 通道的冻结 `recall` 策略）与冷开还原、会话 CRUD、`rebind_session`、`recover`、`refresh_mcp_tools` 与按值 `close` |
| [implementation.rs](implementation.rs) | 实现每通道实现指纹 `hash` 的规范化特征提取与 SHA-256 计算 |
| [logger.rs](logger.rs) | 宿主运行诊断回调扩展位 |
| [configuration_tool_intersection_tests.rs](configuration_tool_intersection_tests.rs) | 挂接在 `agent_server.rs` 下的 crate 内测试：验证公开配置面 `tools` 选项与有效工具交集对齐及 MCP 刷新后的配置面重建 |
