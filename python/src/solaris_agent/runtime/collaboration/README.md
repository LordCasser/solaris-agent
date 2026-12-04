# `runtime/collaboration/` 模块

位于 L4（执行内核 / Layer 3 跨对话协作子层），提供持久化对话 `Inbox`、四源唤醒观测与防死锁等待图，以及 `conversation_spawn` / `conversation_configure` / `conversation_observe` / `conversation_ask` / `conversation_send` / `conversation_cancel` / `conversation_close` 内置协作工具。

## 文件说明

- `__init__.py`：聚合导出协作工具声明、执行入口（含 `parse_configure_arguments` / `run_conversation_configure`、`parse_close_arguments` / `run_conversation_close`）、`Inbox` 读写与 `DependencyWaitGraph`。
- `inbox.py`：每对话持久化 `conv:<cid>:inbox:<id>`（含保留原生产者 `callRef` 的 `artifactProducers`）的读取与原子认领物化（`load_queued_inbox`、`claim_inbox_changes_and_exchanges`）。
- `wait_graph.py`：跨对话等待依赖图 `DependencyWaitGraph`，检测 `ask` / `observe(wait=true)` 环路并立即拒绝死锁。
- `spawn.py`：`conversation_spawn` 声明与参数校验（阻断模型伪造 `metadata`，支持 `model`［不做 `.strip()`］与三态 `effort: str | None`、不开放 `maxOutputTokens`、支持可选 `skills`［最多 `MAX_SPAWN_SKILLS = 64` 项合法 `SKILL_ID`，格式非法报 `400 invalid-arguments`］，委派 `Session.spawn_child` 两阶段短锁预占并经 `resolve_spawn` 创建子对话，回执含 `{ model, effort? }`）。
- `configure.py`：`conversation_configure` 严格参数校验（`{ targetId, model?, effort? }`、至少提供一项、拒绝未知键与空白修剪、不开放 `maxOutputTokens`，非法报 `400 invalid-arguments`）与委派 `configure_descendant` 在单写锁内原子校验后代归属（`403 not-descendant`）与关闭状态（`409 target-closed`）后安全边界配置后代模型/推理强度（`applied == "queued"` 时返回投影后的预期 `{ model, effort? }`）。
- `observe.py`：`conversation_observe` 声明与四源唤醒等待实现（目标终态、状态变化、父收件箱、取消信号——唤醒源 3 仅认含消息中断性 `steer` 而不被纯配置 `steer`/`configure()` 提前唤醒，零采样透传受权 `taskBoard` 摘要及 `model` / `effort?` / `acceptsSend` / 可选 `closedAt`）。
- `ask.py`：`conversation_ask` 声明与跨对话同步旁路询问（默认 `tools_mode="inherit"`，回写 `conversation_consulted` 合成对）。
- `send.py`：`conversation_send` 声明与跨对话持久化异步投递（校验 `is_target_closing` 与 `lifecycle == "closed"` 抛纯结构化 `409 target-closed` `{conversationId, retention, canAsk: True, closedAt?}`［零 `details.hint`］；支持 `p1.`/`<sha256>` 跨对话交接、拒绝裸 UUID 报 `400 invalid-input`、多跳转发保留原生产者 `callRef`）及目标安全唤醒。
- `cancel.py`：`conversation_cancel` 声明与委派 `cancel_subtree(target_id, caller_id)` 在锁内原子执行 `include_closed=True` 严格后代校验的子树取消。
- `close.py`：`conversation_close` 严格参数校验（`{ targetId: non-empty str }`、`additionalProperties: false`、禁止 `.strip()`，非法报 `400 invalid-arguments`）与委派 `close_subtree(target_id, caller_id)` 执行收敛式严格后代子树关闭（返回 `{ conversationId, lifecycle: "closed", closedAt, closedSubtreeCount, alreadyClosed }`，满足 `alreadyClosed == (closedSubtreeCount == 0)`）。
