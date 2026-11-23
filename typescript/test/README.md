# `test/` — TypeScript 测试套件

本目录包含 Solaris Agent TypeScript 实现的单元测试、契约测试、对抗性边界测试与真实子进程 `SIGKILL` 崩溃恢复测试，基于 Node.js 内置测试运行器（`node:test`）构建。

## 运行方式

测试运行在 Node.js >= 24 环境下（`npm test` 会先执行 `npm run build` 将源码与测试编译至 `dist/` 并复制提示词资产，再执行 `node --test`）：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm test
```

若需单独运行某一个测试文件：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm run build
PATH=/opt/homebrew/bin:$PATH node --test dist/test/<name>.test.js
```

测试默认通过 [fakes.ts](fakes.ts) 注入可控的内存模型协议与内存/临时目录夹具，不依赖外部网络或真实 LLM 密钥；涉及跨进程锁竞争与崩溃尾修的测试通过启动 [fixtures/](fixtures/README.md) 下的真实子进程并发送 `SIGKILL` 验证。

[real-provider.test.ts](real-provider.test.ts) 串行验证真实 Chat Completions 模型的工具分页、延迟工具发现、技能加载、手动压缩与召回、流式打断和子对话附件交接。默认跳过六项。完成上述构建后，可用本机网关运行：

```sh
SOLARIS_REAL_PROVIDER=1 SOLARIS_REAL_ENDPOINT=http://127.0.0.1:3425/v1 \
  SOLARIS_REAL_MODEL=opencode-go/glm-5.3-flash PATH=/opt/homebrew/bin:$PATH \
  node --test dist/test/real-provider.test.js
```

`SOLARIS_REAL_KEY` 默认为占位凭证，`SOLARIS_REAL_OUTPUT_FIELD` 默认为 `max_tokens`。每个场景有独立会话和五分钟时限，输出预算为 16,384 token。手动压缩场景声明 32,768 token 窗口以便六轮历史覆盖保留尾部，其余场景使用 1,000,000。失败时日志给出调用序列、转录、用量和保留的数据目录。S6 失败属已知披露缺口（delegation target discoverability），已登记为后续 change 候选，不视为适配缺陷。

## 测试文件分类索引

### 1. 基础支撑与装配边界

| 文件 | 覆盖范围 |
|---|---|
| [fakes.ts](fakes.ts) | 测试共用的可控模型协议（Fake Protocol）、流事件生成器与临时目录辅助函数 |
| [skeleton.test.ts](skeleton.test.ts) | 包根导出面、基础通道声明校验与最小服务装配检查 |
| [public-surface.test.ts](public-surface.test.ts) | 验证公开句柄（`AgentServerHandle`、`SessionHandle`、`SubmissionHandle`、`WorkflowContext`）的类型与运行时边界隔离 |
| [assembly-freeze.test.ts](assembly-freeze.test.ts) | 验证通道、工具、采样与限额配置在装配后深拷贝冻结，外部修改原输入对象不影响运行时 |
| [prompt-assets.test.ts](prompt-assets.test.ts) | 验证内置提示词资产（`baseline.md`、`guard.md`、`summary.md`）加载及缺失时的确定性失败边界 |
| [provider-baseurl.test.ts](provider-baseurl.test.ts)、[provider-baseurl-contract.test.ts](provider-baseurl-contract.test.ts) | 验证 Provider 旧 `baseUrl` 的 URL 校验与拼接规则，以及网关精确地址、静态 query/header 和 `auth.header` 的装配校验、配置副本及 I/O 前结构化拒绝 |

### 2. 存储、卷锁、响应去重与派生读索引

| 文件 | 覆盖范围 |
|---|---|
| [recovery.test.ts](recovery.test.ts)、[recover-failure-replay.test.ts](recover-failure-replay.test.ts)、[cold-open-probe.test.ts](cold-open-probe.test.ts) | 验证 JSONL 冷重放、末尾半行修复、中间损坏拒绝（`corrupt-session`）、卷锁互斥与两阶段显式 `recover` |
| [journal-read-index.test.ts](journal-read-index.test.ts)、[journal-snapshot.test.ts](journal-snapshot.test.ts)、[journal-versions.test.ts](journal-versions.test.ts)、[journal-shared-snapshot.test.ts](journal-shared-snapshot.test.ts) | 验证 Journal 内存批次与记录 ID 读索引在追加、冷重放、`snapshot` 与 `versions` 下的等价性 |
| [journal-publication.test.ts](journal-publication.test.ts)、[journal-hydrate.test.ts](journal-hydrate.test.ts)、[rewind-publication.test.ts](rewind-publication.test.ts) | 验证 `<stem>.index/` 派生读索引发布、`loop`/`generation` 按需前缀物化、失配整体回退及 3 个真实 `SIGKILL` 崩溃窗口 |
| [response-codec.test.ts](response-codec.test.ts)、[response-payload-codec.test.ts](response-payload-codec.test.ts)、[response-message-codec.test.ts](response-message-codec.test.ts)、[response-terminal-codec.test.ts](response-terminal-codec.test.ts)、[response-cache-codec.test.ts](response-cache-codec.test.ts)、[response-cache-producer.test.ts](response-cache-producer.test.ts)、[response-adoption.test.ts](response-adoption.test.ts) | 验证模型响应 `blocks` 内联与 `.artifacts/<sha256>.json` 去重编码、消息/终态/冻结请求/workflow 直接请求缓存的 `responseRef` 引用还原与损坏检测 |

### 3. 会话管理、三态授权、配置选择与重绑定

| 文件 | 覆盖范围 |
|---|---|
| [session-management.test.ts](session-management.test.ts) | 验证 `createSession`（含 `metadata`）、`openSession`、`listSessions` 分页授权过滤与静止会话 `deleteSession` |
| [auth-surface.test.ts](auth-surface.test.ts) | 验证全入口三态授权（`allow`/`deny`/`unknown`）、新输入统一前置 `submit` 门、派发前材料与模型复核及 `recover` 授权门 |
| [session-configuration.test.ts](session-configuration.test.ts)、[admission-configuration.test.ts](admission-configuration.test.ts)、[configuration-tool-intersection.test.ts](configuration-tool-intersection.test.ts)、[skills.test.ts](skills.test.ts)、[knowledge-prefix-sources.test.ts](knowledge-prefix-sources.test.ts) | 验证 `channel.configuration` 候选集声明、`configure` 显式层更新、输入接纳时配置与 `skill:<id>` 冻结 |
| [session-rebind.test.ts](session-rebind.test.ts) | 验证每通道 `implementationHash` 稳定性、实现漂移阻断恢复以及 `interactive` 空闲边界显式 `rebind` |
| [gateway-binding.test.ts](gateway-binding.test.ts) | 验证自定义 Chat 网关指纹、主模型与命名配置及委派目标绑定、旧指纹兼容性、冷恢复拒绝漂移时零发送，以及同一凭证引用轮换值后可恢复派发 |
| [model-binding-hash.test.ts](model-binding-hash.test.ts)、[model-binding-recover.test.ts](model-binding-recover.test.ts) | 验证目录绑定指纹、无指纹记录的原 Provider 限制、交互跨 Provider 的 HTTP 地址和凭证、撤销所选模型权限后的零派发、冷恢复的绑定漂移，以及同引用轮换后的续行 |
| [session-find-input.test.ts](session-find-input.test.ts)、[session-list-inputs.test.ts](session-list-inputs.test.ts)、[request-id-length.test.ts](request-id-length.test.ts) | 验证 `requestId` 长度边界（1..128）、单条与分页输入查询、跨分支可见性及材料读取授权 |

### 4. 四类通道执行、队列控制与停止优先级

| 文件 | 覆盖范围 |
|---|---|
| [skill-context-budget.test.ts](skill-context-budget.test.ts) | 验证主轮、生成与直接请求按会话快照的技能正文冻结和检查预算，以及来源拒绝优先、旧估值冷恢复保留、技能触发压缩时摘要和替换分别估值 |
| [generation.test.ts](generation.test.ts)、[generation-reauthorize.test.ts](generation-reauthorize.test.ts)、[generation-failed-usage.test.ts](generation-failed-usage.test.ts) | 验证 `generation` 单次生成、唯一输入约束、`readOutput` 校验与派发前 `execute` 二次复核 |
| [cancel.test.ts](cancel.test.ts)、[cancel-queue-order.test.ts](cancel-queue-order.test.ts)、[cancel-deferred-messages.test.ts](cancel-deferred-messages.test.ts)、[interrupt-admission.test.ts](interrupt-admission.test.ts)、[parallel-attempt-stop.test.ts](parallel-attempt-stop.test.ts) | 验证取消决定优先、截止时间到期、`interruptAndSend` 原子停止当前轮并入队新输入、队列 `discard`/`preserve` 策略 |
| [interrupt-in-turn.test.ts](interrupt-in-turn.test.ts) | 同轮打断的接纳、观察、认领、并发及故障恢复 |
| [interrupt-milestone.test.ts](interrupt-milestone.test.ts) | 通过公开 SDK 对拍存活子调查、已计量的旧采样、固定消息页与冷恢复；tarball 消费复用此测试 |
| [interactive.test.ts](interactive.test.ts) | 从传输结束到提交成功的打断窗口、缓冲 delta 隔离，以及打断生效批撕裂和六个真实进程退出点的原主轮恢复 |
| [queue-capacity.test.ts](queue-capacity.test.ts)、[turn-keys.test.ts](turn-keys.test.ts)、[stop-explanation.test.ts](stop-explanation.test.ts) | 验证 `interactive` 多轮对话、`maxQueuedInputs` 容量、独立 `turnId` 绑定及取消轮后的停止说明投影 |
| [steer-admission.test.ts](steer-admission.test.ts)、[steer-consumption.test.ts](steer-consumption.test.ts)、[steer-terminal.test.ts](steer-terminal.test.ts) | 验证 `steer` 同轮补充接纳、主步边界认领（收紧 `deadlineAt`）以及未认领即遇 `Turn` 终态时自动退回 `next-turn` 队列 |
| [submitter-admission.test.ts](submitter-admission.test.ts) | 验证 interactive `followUp` 的可信 `submitter` 同批冻结、同 ID 重试冲突、重入读门，以及公开投影与模型请求不携带该字段 |
| [workflow.test.ts](workflow.test.ts)、[workflow-initial-persist.test.ts](workflow-initial-persist.test.ts)、[workflow-request-unique.test.ts](workflow-request-unique.test.ts)、[workflow-request-material.test.ts](workflow-request-material.test.ts)、[workflow-deadline.test.ts](workflow-deadline.test.ts)、[workflow-phase-gate.test.ts](workflow-phase-gate.test.ts)、[workflow-invocation.test.ts](workflow-invocation.test.ts)、[workflow-host-json.test.ts](workflow-host-json.test.ts)、[read-output-state.test.ts](read-output-state.test.ts)、[progress-declaration.test.ts](progress-declaration.test.ts)、[progress-initial.test.ts](progress-initial.test.ts)、[progress-save.test.ts](progress-save.test.ts)、[parallel-investigations.test.ts](parallel-investigations.test.ts) | 验证 `workflow` 检查点持久化、直接请求同 `key` 在途唯一、通道级 `deadlineMs`、阶段 `progress` 投影、同阶段多 `key` 并行调查与 `invocation` 撤销门 |
| [loop.test.ts](loop.test.ts)、[loop-stop-before-first.test.ts](loop-stop-before-first.test.ts)、[loop-admission-reentry.test.ts](loop-admission-reentry.test.ts)、[loop-next-birth.test.ts](loop-next-birth.test.ts)、[loop-fact-path-reuse.test.ts](loop-fact-path-reuse.test.ts) | 验证 `loop` 固定节拍计算、漏点跳过、轮次独立上下文、`session` vs `current-turn` 双粒度取消与首次提交前取消 |

### 5. 工具执行、MCP、受监督委派与同树通信

| 文件 | 覆盖范围 |
|---|---|
| [tools.test.ts](tools.test.ts)、[tool-declaration-layers.test.ts](tool-declaration-layers.test.ts)、[tool-context.test.ts](tool-context.test.ts)、[tool-concurrency-limit.test.ts](tool-concurrency-limit.test.ts)、[parallel-tools.test.ts](parallel-tools.test.ts)、[tool-response-message.test.ts](tool-response-message.test.ts)、[tool-error-details.test.ts](tool-error-details.test.ts)、[stop-with-tool-calls.test.ts](stop-with-tool-calls.test.ts) | 验证工具三级过滤、参数 Schema 校验、串行与按 `maxConcurrentTools` 分组并发执行、原始证据与有界投影、`read_artifact` 及 `end` 独占批次 |
| [mcp-tools.test.ts](mcp-tools.test.ts)、[mcp-submitter-attestation.test.ts](mcp-submitter-attestation.test.ts) | 验证 stdio `McpToolSource` 接入、Schema 转换、未连接源拒绝与 `refreshMcpTools` 刷新；可选提交者断言的真实 `tools/call` wire、缺身份、签发失败、派发门与结果投影 |
| [submitter-mcp-stdio.test.ts](submitter-mcp-stdio.test.ts) | 里程碑：真实 stdio 夹具上的 interactive `followUp` 提交者断言。默认跳过；`SOLARIS_SUBMITTER_STDIO=1` 时验收两笔登记，以及模型请求与回执不含提交者或断言 |
| [hand-off-artifacts.test.ts](hand-off-artifacts.test.ts) | 验证普通与显式交接的具体资源撤权、孙到父的两跳续读、分叉隔离、同批先行产出、字节损坏、单行修复、消费与读页冷恢复及旧消息读取 |
| [delegation.test.ts](delegation.test.ts)、[delegation-birth-tools.test.ts](delegation-birth-tools.test.ts)、[tree-limits.test.ts](tree-limits.test.ts)、[observe-deadlock-order.test.ts](observe-deadlock-order.test.ts)、[observe-message-wake.test.ts](observe-message-wake.test.ts)、[send-source-closure.test.ts](send-source-closure.test.ts)、[ask-material-snapshot.test.ts](ask-material-snapshot.test.ts)、[ask-budget-parity.test.ts](ask-budget-parity.test.ts)、[child-material-snapshot.test.ts](child-material-snapshot.test.ts) | 验证受监督子对话创建（`birthTools` 冻结、代数与容量上限）、输入树共享配额、`observe(wait=true)` 有向图防死锁与消息唤醒、`ask`/`send` 材料来源闭包及 `ask` 技能正文的预算边界 |
| [correction-response-workflow.test.ts](correction-response-workflow.test.ts)、[correction-response-child.test.ts](correction-response-child.test.ts)、[child-correction-qualification.test.ts](child-correction-qualification.test.ts)、[investigation-recovery-budget.test.ts](investigation-recovery-budget.test.ts)、[conversation-model-quota.test.ts](conversation-model-quota.test.ts) | 验证调查对话遗漏 `end` 时的同轮运行时纠正反馈及调查模型/工具调用上限 |

### 6. 上下文压缩、时间线分支、模型协议与表面观测

| 文件 | 覆盖范围 |
|---|---|
| [manual-idle-compaction.test.ts](manual-idle-compaction.test.ts) | 空闲压缩的准入与重入、取消、分支继承、滚动摘要、召回工具注入与用量归属；配合 `summary-resume.test.ts` 验证五个恢复断点 |
| [compaction-rules.test.ts](compaction-rules.test.ts)、[compaction-trigger.test.ts](compaction-trigger.test.ts)、[compaction-triggers.test.ts](compaction-triggers.test.ts)、[step-closure.test.ts](step-closure.test.ts)、[summary-material.test.ts](summary-material.test.ts)、[summary-continuation-main.test.ts](summary-continuation-main.test.ts)、[summary-resume.test.ts](summary-resume.test.ts) | 验证闭合步（Closed Step）识别、阻塞上下文压缩触发、五节摘要结构与引用校验、替换请求采用与恢复续行 |
| [timeline-records.test.ts](timeline-records.test.ts)、[timeline-commands.test.ts](timeline-commands.test.ts)、[timeline-business.test.ts](timeline-business.test.ts)、[safe-point-fields.test.ts](safe-point-fields.test.ts)、[safe-point-pages.test.ts](safe-point-pages.test.ts)、[rewind-id.test.ts](rewind-id.test.ts)、[rewind-settling.test.ts](rewind-settling.test.ts)、[rewind-authority.test.ts](rewind-authority.test.ts)、[branch-admission.test.ts](branch-admission.test.ts)、[branch-cancel.test.ts](branch-cancel.test.ts)、[branch-history.test.ts](branch-history.test.ts)、[branch-view.test.ts](branch-view.test.ts)、[workflow-continuation.test.ts](workflow-continuation.test.ts) | 验证同文件分支节点与前驱链、`safePoints` 分页、`whenIdle` 停稳判据、空闲原子 `rewind` 与 `workflow` 显式续行（`continueWorkflow`） |
| [gateway-chat-wire.test.ts](gateway-chat-wire.test.ts) | 从 `createAgentServer` 向本地 SSE 网关真实发送 POST，验证精确 URL、`baseUrl` 后缀、query 编码、静态头、各认证头与生成终态 |
| [output-stream-limits.test.ts](output-stream-limits.test.ts)、[stream-error-frame.test.ts](stream-error-frame.test.ts)、[stream-delta-shape.test.ts](stream-delta-shape.test.ts)、[non-sse-response.test.ts](non-sse-response.test.ts)、[failure-diagnostics.test.ts](failure-diagnostics.test.ts)、[transport-diagnostics.test.ts](transport-diagnostics.test.ts) | 验证 Chat Completions SSE 解析、语义与流字节双上限、流内 `error` 帧与 2xx 非 SSE 错误分类及上游诊断脱敏过滤 |
| [attempt-final-fields.test.ts](attempt-final-fields.test.ts)、[attempt-failed-usage.test.ts](attempt-failed-usage.test.ts)、[attempt-response-blocks.test.ts](attempt-response-blocks.test.ts)、[stopped-attempt-usage.test.ts](stopped-attempt-usage.test.ts)、[request-attribution.test.ts](request-attribution.test.ts)、[usage-query.test.ts](usage-query.test.ts)、[session-usage.test.ts](session-usage.test.ts)、[usage-null-containers.test.ts](usage-null-containers.test.ts)、[usage-corruption-precedence.test.ts](usage-corruption-precedence.test.ts) | 验证 `(requestRef, attempt)` 身份、五项 Token 计数与 `finalFields` 确认、缓存命中/覆盖率计算及多范围 `usage` 查询 |
| [surface-projections.test.ts](surface-projections.test.ts)、[public-message-fields.test.ts](public-message-fields.test.ts)、[public-history-blocks.test.ts](public-history-blocks.test.ts)、[response-view.test.ts](response-view.test.ts)、[session-response.test.ts](session-response.test.ts)、[request-budget-snapshot.test.ts](request-budget-snapshot.test.ts)、[session-context.test.ts](session-context.test.ts)、[request-material-snapshot.test.ts](request-material-snapshot.test.ts)、[read-sources-snapshot.test.ts](read-sources-snapshot.test.ts)、[source-window-final.test.ts](source-window-final.test.ts)、[history-response-metadata.test.ts](history-response-metadata.test.ts)、[history-source-closure.test.ts](history-source-closure.test.ts) | 验证公开消息历史（含 `blocks`）、`session.response(requestRef)`、`session.context(requestRef)` 预算快照与请求材料来源回溯 |
| [session-activity.test.ts](session-activity.test.ts)、[tool-activity-liveness.test.ts](tool-activity-liveness.test.ts)、[tool-events-projection.test.ts](tool-events-projection.test.ts)、[session-tool-facts.test.ts](session-tool-facts.test.ts)、[session-tool-value.test.ts](session-tool-value.test.ts)、[fact-scope-projection.test.ts](fact-scope-projection.test.ts)、[fact-read-location.test.ts](fact-read-location.test.ts)、[fact-location-cache.test.ts](fact-location-cache.test.ts)、[session-watch-inputs.test.ts](session-watch-inputs.test.ts)、[session-watch-activity.test.ts](session-watch-activity.test.ts)、[session-watch-tools.test.ts](session-watch-tools.test.ts)、[session-watch-tool-owner.test.ts](session-watch-tool-owner.test.ts)、[session-watch-errors.test.ts](session-watch-errors.test.ts)、[session-watch-registration.test.ts](session-watch-registration.test.ts)、[watch-preview.test.ts](watch-preview.test.ts)、[watch-watermark.test.ts](watch-watermark.test.ts) | 验证会话 `activity` 快照、`toolFacts` / `readToolValue` 分页与字节边界、有界 `watch` 观察流（32 条 / 1 MiB 上限、`slow-observer`、流式 `delta` 预览） |
| [p0-regressions.test.ts](p0-regressions.test.ts)、[p1-fixes.test.ts](p1-fixes.test.ts)、[s1.test.ts](s1.test.ts)、[s2.test.ts](s2.test.ts)、[ts-auth-prepared.test.ts](ts-auth-prepared.test.ts)、[ts-end-evidence.test.ts](ts-end-evidence.test.ts)、[ts-fact-delegation-tree.test.ts](ts-fact-delegation-tree.test.ts)、[ts-fact-ownership.test.ts](ts-fact-ownership.test.ts)、[ts-large-arguments.test.ts](ts-large-arguments.test.ts)、[ts-mixed-batch-crash.test.ts](ts-mixed-batch-crash.test.ts)、[ts-plain-batch-crash.test.ts](ts-plain-batch-crash.test.ts)、[ts-read-artifact-ownership.test.ts](ts-read-artifact-ownership.test.ts)、[ts-save-finish-recheck.test.ts](ts-save-finish-recheck.test.ts)、[ts-wire-error-classification.test.ts](ts-wire-error-classification.test.ts) | 历次交叉审计与故障注入回归测试（含大参数附件冷恢复、工具批次崩溃重放与权限边界复核） |
