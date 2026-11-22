# `server/` — 进程内服务宿主与跨会话管理

`server/` 负责在进程内装配通道、模型服务商、本机与可选 MCP 工具定义，获取数据卷独占锁，维护已打开会话的内存注册表，并提供会话创建、打开、列举、删除、显式重绑定（`rebind_session`）、显式恢复（`recover`）、MCP 工具刷新与优雅关闭入口。

## 架构位置与职责边界

本模块是应用接入 Python SDK 的顶层入口（`create_agent_server`）：

- **数据卷单写者保护与显式关闭**：装配成功时立即获取 `data_dir` 的 [VolumeLock](../storage/README.md) 并在进程内锚定服务实例（不随垃圾回收自动释放锁），直至显式调用 `await server.close()` 等待全部会话在途工作结算并关闭所有 `Journal` 与 MCP 连接后才释放卷锁。
- **装配期完整性校验与深拷贝**：一次性核对所有 `providers`、`registered_tools`、`mcp_sources`（要求传入时已完成 `await source.connect()`）与 `channels` 的引用关系，解析每个通道、命名配置与委派目标的三态工具交集，按有效工具面重建会话公开配置表面（`ConfigurationSurface`），并为每个通道计算确定性的 SHA-256 实现指纹 `available_hash`。

## 核心能力

1. **每通道实现指纹计算（`implementation.py`）**：
   - 从通道类型、系统指令、模型绑定、采样与恢复限额、声明工具名三态、非空 `deferredTools` 名单、命名配置、委派目标配置及 `loop.interval_ms` 提取规范化 JSON 并计算 SHA-256 哈希（`available_hash`）。省略与空的延迟名单不进入指纹；目录刷新与命中排序不改变这份声明身份。
   - 装配校验各位置的 `deferredTools`：重复、系统保留、未注册或超出该位置静态普通工具上限的名字以 `invalid-channel` 拒绝（`_require_deferred`）；MCP 转换出的保留名（含 `search_tools`、`search_skills`、`load_skill`）沿用既有 `reserved-tool-name` 拒绝，显式刷新重转同样拒绝且失败刷新不发布部分注册面。
   - 主模型、命名配置和委派目标使用精确 URL、非空 query、非空静态头或非默认认证头时，对应模型绑定纳入有效地址及选择方式、query、小写静态头名和头值、协议、输出上限字段、认证方案、有效头名及凭证引用。空映射和显式缺省值等同省略，传统 Provider 保持原指纹，凭证解析值不参与指纹计算。见[自定义网关绑定的恢复](../../../../openspec/specs/model-catalog/spec.md#requirement-自定义网关绑定的恢复)。
   - `create_session` 在初始化批次写入 `binding` 记录（`boundHash = available_hash`），供后续 `view()`、`list_sessions`、`recover` 与 `rebind_session` 核对实现兼容性。
2. **会话管理（`create_session` / `open_session` / `list_sessions` / `delete_session` / `rebind_session`）**：
   - `create_session`：校验可选 JSON 字典 `metadata` 与 `create` 权限，首次创建写入初始化批次（含 `toolSources` 快照与 `binding`），同 `(channel, session_id)` 重复调用核对归属后幂等返回原 `Session` 句柄。
   - `open_session`：先检查 `read` 权限再打开已存在的会话日志，缺失或已删除会话抛出 `404 session-not-found`，不创建新文件也不触发恢复。
   - `list_sessions`：按 `sessionId` 字典序分页扫描通道会话，执行通道级与逐会话 `read` 权限过滤。
   - `delete_session`：校验目标会话存在性、当前主体 `delete` 权限以及会话是否完全静止（无在途工作且无等待触发的 `loop` 调度）；静止时写入 `deleted` 墓碑、失效旧句柄并清理日志文件、附件与派生读索引。
   - `rebind_session`：针对处于空闲安全边界的 `interactive` 会话，校验 `configure` 权限、`expectedHead` 与目标 `implementationHash` 后追加新绑定记录并将显式配置层重置为空。
3. **可选 MCP 工具热刷新（`refresh_mcp_tools`）**：
   - 重连指定 `McpToolSource` 并拉取最新工具列表，在无 `await` 同步段内原子替换服务注册表、更新各通道有效工具交集并重建公开配置面，返回 `{"added": [...], "removed": [...]}`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `create_agent_server` 与 `AgentServer` |
| [agent_server.py](agent_server.py) | 实现 `create_agent_server` 装配校验与 `AgentServer` 类（卷锁持有、三态工具解析、公开配置面重建、会话 CRUD、`rebind_session`、`recover`、`refresh_mcp_tools`、`close`） |
| [implementation.py](implementation.py) | `implementation_descriptor` 提取通道、对话配置、工具、非空 `deferredTools`、委派与对应自定义网关的声明，`implementation_hash` 计算 SHA-256 指纹 |
