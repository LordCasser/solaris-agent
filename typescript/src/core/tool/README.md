# `core/tool/` — 五车道工具调度、内置交互/完成工具与证据管道

`core/tool/` 管理全部工具的注册表与可见性过滤、单一自动重叠五车道 `TurnScheduler`、跨轮协调 `SchedulingTurn`、内置工具（`submit_turn_output`、`ask_user`、`approvalGate`、`read_artifact`、`search_tools`、`search_skills`/`load_skill`、`background_task`）、原始证据与不可变附件存储、有界模型投影以及 stdio MCP 客户端。

## 架构位置与职责边界

本模块位于 [core/execution/turnDriver.ts](../execution/turnDriver.ts) 之下：

- **单一自动重叠五车道调度**：彻底移除旧 `overlap | control` 双档枚举与业务工具 Schema 注入（`schedulingSchema.ts` 恒等零拷贝透传），宿主业务工具可自由拥有 `queue_id`/`force_serial` 参数名；五车道由 `TurnScheduler` 与 `turnDriver.ts` 协同执行：`ImmediateControl`（Lane 1）、零槽位 `SuspendWait`（Lane 2，不阻塞同批并发工具）、`ConcurrentPool`（Lane 3）、`ExclusiveSerial`（Lane 4）与独占批次 `ExclusiveTerminal`（Lane 5，`submit_turn_output`）。
- **ApprovalGate 立即释放槽位**：当 `approvalPolicy` 返回 `require_approval` 时，在写入 `dispatchStarted: true` 之前落盘 `InteractionRecord` 并调用 `TurnScheduler.suspendForApproval(callRef)` 立即归还并发槽位给同批就绪工具，待人类批准后由 `resumeApproved` 优先重新入池派发。
- **结构化错误回执保持 KV 前缀稳定**：`projection.ts` 的 `errorContent(code, message)` 统一产出结构化 JSON `{"error":{"code":...,"message":...}}`，避免触发非结构化错误注释改写 `system[0]`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [registry.ts](registry.ts) | 实现 `ToolRegistry`：汇总并归一化核心静态工具、启动 `mcpSources` 与动态 `toolGroups` 校验规则（`400 invalid-tool` / `400 reserved-tool-name` / `409 tool-name-conflict`），供 `HostSurfaceSnapshot` 与 `selection.ts` 按中性 `toolPool`、三层覆盖与 `activeBinding.tools` 装配 |
| [turnScheduler.ts](turnScheduler.ts) | 实现五车道 `TurnScheduler`：支持 `parallel`/`serial`/`control`/`suspend`/`force` 模式、`suspendForApproval` 即时释放槽位、`resumeApproved` 高优恢复、`finishWithoutSlot` 与取消排空 |
| [schedulingTurn.ts](schedulingTurn.ts) | 实现 `SchedulingTurn`：协调跨轮工具完成唤醒、EMA 模型时延自适应合并窗（`waitForRound`）、`readyToFinish` 完成门、v5 投影冻结与重复通知抑制 |
| [schedulingSchema.ts](schedulingSchema.ts) | 零注入恒等透传工具 Schema 与原始参数字节，仅做 UTF-8 字节上限校验 |
| [submitTurnOutput.ts](submitTurnOutput.ts) | Layer 1 独占完成工具 `submit_turn_output`：Schema 构造、`outputSchema` 与宿主 `validate(candidate, ctx)`（含只读 `conversationMetadata`）校验及原地 `isError: true` 纠偏回执 |
| [taskBoard.ts](taskBoard.ts) | 第 1 车道 `ImmediateControl` 内置 `task_board` 工具（`action: 'update' | 'read'`）Schema、参数解析与跨对话拓扑 `visibility`（`'self' | 'ancestors' | 'tree'`）访问守卫 |
| [askUser.ts](askUser.ts) | Layer 5 内置 `ask_user` 工具定义、参数解析与有界超时降级回执（默认返回结构化非错误超时通知供模型继续收束） |
| [approvalGate.ts](approvalGate.ts) | Layer 5 `evaluateToolApproval` 策略求值（`never | always | predicate`）与拒绝/超时失败回执构造 |
| [records.ts](records.ts) | 定义与校验 `call:<callRef>` 持久记录（含 `conversationId`、`dispatchStarted`、`toolFingerprint`、`schedule`、`evidence`、`continuation`、`interactionId` 等） |
| [arguments.ts](arguments.ts) | 工具参数 1 MiB 上限检查、64 KiB 内联 / `.artifacts/<sha256>.json` 附件落盘与冷恢复还原 |
| [evidence.ts](evidence.ts) | 原始证据内联/内容寻址附件落盘、`p1.` 续读定位与 `read_artifact` UTF-8 码点对齐专用分页编码 |
| [imageArtifact.ts](imageArtifact.ts) | 受检多模态图片（PNG/JPEG/WebP/GIF，`<= 20 MiB`，拒绝外链 URL）魔数与像素尺寸解析、`<= 8 KiB` 内联 / `> 8 KiB` `<artifacts>/<sha256>.bin` 临时文件 `fsync` 原子落盘及跨模型文本占位降级 |
| [projection.ts](projection.ts) | 有界模型回执文本与多模态 `toModelParts` 投影（超 8 KiB 自动附 `read_artifact` 续读标记）及结构化 JSON `errorContent` |
| [schema.ts](schema.ts) | 运行时 JSON Schema 校验器（供工具参数、`submit_turn_output` 与 `sideband` `outputSchema` 共用） |
| [background.ts](background.ts) | Session 内存后台任务管理器：名额控制、`hasActiveForConversation(cid)` 活跃查询（保持 `background_task` 挂载）、前台等待交接、`kind: 'service'` 就绪状态机、独立 TTL 与停止宽限确认 |
| [backgroundSpec.ts](backgroundSpec.ts) | 按需挂载的 `background_task` 控制工具 Schema 与参数解析 |
| [backgroundControl.ts](backgroundControl.ts) | `background_task` 等待事件循环（支持多任务 `all`/`any`/`until-progress`、超时与外部边界唤醒） |
| [discovery.ts](discovery.ts) | 延迟工具发现：`search_tools` 词法匹配、含 `kind`/`group`/可选 `delivery` 的 `toolFingerprint` 计算、结果排序与后续轮次按 Journal `commitSeq` 序准入完整 Schema |
| [skillTools.ts](skillTools.ts) | 内置技能检索（`search_skills`）与正文按需加载（`load_skill`） |
| [mcp.ts](mcp.ts) | 可选 peer 依赖 `@modelcontextprotocol/sdk` 动态加载封装与 stdio MCP 工具列表/调用适配 |
