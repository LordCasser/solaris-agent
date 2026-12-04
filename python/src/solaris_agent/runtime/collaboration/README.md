# `runtime/collaboration/` 模块

位于 L4（执行内核 / Layer 3 跨对话协作子层），提供持久化对话 `Inbox`、四源唤醒观测、统一防死锁等待图、委派原子结案内核，以及全部 8 个内置协作工具（`conversation_spawn` / `conversation_configure` / `conversation_cancel` / `conversation_close` / `conversation_observe` / `conversation_ask` / `conversation_delegate` / `conversation_send`）。

## 文件说明

- `__init__.py`：聚合导出 8 个协作工具声明/执行入口、`Inbox` 读写、`DependencyWaitGraph` 与 `settlement.py` 委派原子结案原语。
- `inbox.py`：每对话持久化 `conv:<cid>:inbox:<id>`（含保留原生产者 `callRef` 的 `artifactProducers`）的读取与原子认领物化为单条原生 `role: "event"`（`conversation_inbox_delivery`）。
- `wait_graph.py`：受保护统一跨对话等待依赖图 `DependencyWaitGraph`（固定锁序 `commit_lock -> wait_graph`），追踪 `explicit` 与 `activeDelegation` 两类有向边：`conversation_ask` 仅查 `explicit`、`observe(wait=True)` 与 `conversation_delegate` 在 `explicit ∪ activeDelegation` 上原子检环并拒绝 `409 deadlock-detected`；暂停释放出站镜像边、`restore_delegation_edges_for_turn` 于恢复既有轮次时重登记未结案出站边，并支持 `recover()` / `rewind()` 后按持久化活跃委派确定性重建。
- `settlement.py`：委派全路径原子结案与有界分批关闭原语（`CLOSE_BATCH_CAP_BYTES = 524_288` 与 `commit_bounded_settlement_batches`［预留 `2048 B` 时间线信封开销保证物理行 `<= 524_288 B`、`<= 512 KiB` 单批、`> 512 KiB` 严格维护首批关闭目标根+前景重置+持久意图记录 `subtree-close:<targetId>`（`multi_batch_intent_open`）、消息与 `messageCount` 同批、`safePoint` 与 `multi_batch_intent_close`（清除 `subtree-close:<targetId>`）及经 `final_receipt_builder` 动态回填终批 `commitSeq` 的幂等回执严格仅入末批三条原子不变量］、`build_turn_terminal_delegation_settlements`、`build_pause_delegation_settlements`［POSIX `WUNTRACED`：结算运行中委派、以紧凑取消墓碑选择性回收排队委派 PD 保留普通宿主 `followUp`，并同步释放暂停方出站 `wait_graph` 镜像边而不误结算］、`build_close_delegation_settlements`［OTP `DOWN`］、`build_reclaimed_queued_delegation_settlements`［`reclaimQueuedInputs=True`］）。
- `spawn.py`：`conversation_spawn` 声明与参数校验（收口为可选非空白 `prompt`，移除 `initialMessage` 与未用 `instructions`，阻断模型伪造 `metadata`，支持 `model`/`effort: str | None`/`skills`，带 `prompt` 时经 `Session.spawn_child` 单批原子落盘 `active` + `createdBy` + `delegation:<callRef>` 并返回 `{ turnId, delegationRef }`）。
- `configure.py`：`conversation_configure` 严格参数校验与委派 `configure_descendant` 在单写锁内原子配置后代模型/推理强度。
- `observe.py`：`conversation_observe` 声明与四源唤醒等待实现（暴露 `ObserveItem.lastTurnId`；存在归属当前委派轮、指向任一 `targetIds` 且已结案未见的 `delegation:*` 时立即唤醒；唤醒源 3 仅认含消息中断性 `steer`；经 `wait_graph` 在 `explicit ∪ activeDelegation` 检环）。
- `ask.py`：`conversation_ask` 声明与跨对话同步旁路询问（默认 `tools_mode="inherit"`，剔除 `createdAt` 后经 `SidebandCommit.record_event` 写入单条 `role: "event"` `conversation_consulted`；仅对 `explicit` 边检环）。
- `delegate.py`：第 8 内置协作工具 `conversation_delegate({ targetId, prompt, artifactRefs? })` 声明、严格校验序（`400 self-target-forbidden -> 404 conversation-not-found -> 409 target-closed -> 409 target-paused -> artifactRefs -> 409 deadlock-detected`）与 `1 delegation = 1 dedicated Turn` 原子分派（空闲即开专属轮并落盘 `delegation_assigned` + `delegation:<callRef>`；忙时入 FIFO `pending-directive` 绝不写 `inbox:*`）。
- `send.py`：`conversation_send` 声明与跨对话持久化异步投递（收口为 `{ targetId, content, autoWake?, artifactRefs? }`，移除 `wakeMode`、拒纯空白，持久写入 `wake = "if_active" if autoWake is False else "always"`，绝不创建 `delegation:*`）。
- `cancel.py`：`conversation_cancel` 声明与委派 `cancel_subtree(target_id, caller_id)` 在锁内原子执行后代校验的子树取消。
- `close.py`：`conversation_close` 严格参数校验与委派 `close_subtree(target_id, caller_id)` 执行收敛式严格后代子树关闭。
