# `test/` — TypeScript 测试套件

本目录包含 Solaris Agent TypeScript 实现的单元测试、契约测试、对抗性边界测试与真实子进程 `SIGKILL` 崩溃恢复测试，基于 Node.js 内置测试运行器（`node:test`）构建。

## 异步工具调度实验

| 测试文件 | 验收内容 |
|---|---|
| [turn-scheduler.test.ts](turn-scheduler.test.ts)、[async-tool-scheduling.test.ts](async-tool-scheduling.test.ts) | 固定队列 FIFO、八队满载后的即时补位、取消与同步重入 |
| [scheduling-material-authorization.test.ts](scheduling-material-authorization.test.ts) | 排队 ACK 原快照、迟到结果、冻结重发及公开历史、摘要、召回和衍生事实的原生产者读权。拒绝伪造 XML、结果正文、跨分支引用和重放锚点，并验证先配对 ACK 的两个问答各自绑定原采样 |
| [tool-scheduling-declaration.test.ts](tool-scheduling-declaration.test.ts)、[tool-scheduling-schema.test.ts](tool-scheduling-schema.test.ts) | 通道声明的 overlap/control 档位、规范化与实现指纹、会话绑定、MCP 刷新；保留字段检查只约束 control |
| [scheduling-prompt.test.ts](scheduling-prompt.test.ts) | 调度静态提示词资产：`{{limit}}` 逐处替换、轻量档只含并发与迟到结果事实、编排档仅补充队列与屏障要点而不重复控制工具参数，以及渲染确定性与 320/720 字节预算 |
| [transport-confirmation.test.ts](transport-confirmation.test.ts)、[async-tool-send-barrier.test.ts](async-tool-send-barrier.test.ts) | 真实 HTTP 响应头与首个 token 之间的发送确认、独占调用后的放行及迟到结果 |
| [interactive-scheduling.test.ts](interactive-scheduling.test.ts)、[child-scheduling.test.ts](child-scheduling.test.ts)、[scheduling-turn.test.ts](scheduling-turn.test.ts) | 主轮与委派子轮的冻结边界、等待与最终候选、发送期限与后项放行；v5 干净轮零注入、`allSettled` 一次性排空通知与撤权抑制、连续轮 `system`/`tools` 字节一致，以及 `overlap` 档的工具面、迟到结果与 child 档位/`serialTools` 交集。`scheduling-turn.test.ts` 另有四组调度算法用例：`recordModelLatency` 的 EMA 缩放与夹取、滚动补位多波合并（同质第二波聚拢 / Wave-1 慢尾不延迟）、`wastedCandidates` 后悔回退与产出轮重置、差量在途通知抑制（重复省略、集合变化或压缩后重新发出、`allSettled` 仍只发一次） |
| [schedule-projection.test.ts](schedule-projection.test.ts)、[scheduling-material-authorization.test.ts](scheduling-material-authorization.test.ts)、[scheduled-prepared.test.ts](scheduled-prepared.test.ts) | v1–v4 逐字节重放；v5 `control`/`overlap` 通知语法、零变动零注入、`allSettled` 与结果块；任务提示的历史位置、可展示结果预算、冻结实参的还原、重放来源与 v5 `origins` 撤权后的读取判定。`scheduling-material-authorization.test.ts` 另有端到端用例：第三轮重复的在途通知被抑制、第四轮发出 `allSettled`，且撤权后仍由第二轮的历史锚点拦下 |
| [async-tool-wait.test.ts](async-tool-wait.test.ts)、[scheduling-control.test.ts](scheduling-control.test.ts) | 按原调用 ID 等待未分配任务，检查挂起期间的采样次数和队列进展。`scheduling-control.test.ts` 还锁定控制工具 schema 必须保留一条可被自身解析器接受的紧凑 `wait` 示例（`taskIds` 数组 + `{batch_ref, call_id}` 对象），防止再次精简时删掉少样本、让真实模型退回单数 `taskId` |
| [scheduling-receipt-recovery.test.ts](scheduling-receipt-recovery.test.ts) | 冷恢复的配对顺序，以及四组本轮新增用例：初始波次并行派发共用一次 journal 追加并让终态与整批原序回执同批提交（含 `factRead` 冷重放）、`authorize()` 在接纳期阻塞时整波零派发、聚合波次超预算时回退逐项派发、`overlap` 档紧凑 ACK 的冷重放与 `control` 档回执字节不变 |
| [scheduled-service-material.test.ts](scheduled-service-material.test.ts)、[session-scheduling-resources.test.ts](session-scheduling-resources.test.ts) | 服务原始实参的读权、启动槽与实际退出、旧驱动遗留工作和 Session 关闭 |
| [scheduled-inbox-pairing.test.ts](scheduled-inbox-pairing.test.ts) | 子轮发送附件时，父轮在收件唤醒点即可验证唯一发送回执，并以原生产者身份读完整份制品 |
| [async-tool-capacity.test.ts](async-tool-capacity.test.ts) | 超出待处理调用上限时整批拒绝，验证工具进入次数与控制操作余量 |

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

`SOLARIS_REAL_KEY` 默认为占位凭证，`SOLARIS_REAL_OUTPUT_FIELD` 默认为 `max_tokens`。每个场景有独立会话和五分钟时限，输出预算为 16,384 token。手动压缩场景声明 32,768 token 窗口以便六轮历史覆盖保留尾部，其余场景使用 1,000,000。S4 必须实际采用摘要，再答出归档事实与原因。拒绝候选时保存诊断材料并报失败。失败时日志给出调用序列、转录、用量和保留的数据目录。S6 使用默认工具执行模式。通道把 `fetch_report` 列入子目标可用工具上限，并在接纳任务前通过公开配置把 `main.tools` 设为 `[]`。宿主指令提供已配置的目标名 `child`，任务说明经 `material` 传递。验收同时检查父子模型收到的工具面、子对话出生工具、已消费的 `send` 附件、原生产者和最终尾码。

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
| [background-declaration.test.ts](background-declaration.test.ts)、[background-identity.test.ts](background-identity.test.ts)、[background-arguments.test.ts](background-arguments.test.ts) | 验证后台声明与调用参数的范围、装配隔离和已冻结的实现身份 |
| [tool-background-lifecycle.test.ts](tool-background-lifecycle.test.ts)、[background-detach.test.ts](background-detach.test.ts)、[background-target.test.ts](background-target.test.ts)、[session-background.test.ts](session-background.test.ts) | 验证任务配额、绝对期限、所有权转移、分支归属、关停确认及维护准入 |
| [background-control-wait.test.ts](background-control-wait.test.ts)、[background-operations-authorization.test.ts](background-operations-authorization.test.ts)、[background-tool-batch.test.ts](background-tool-batch.test.ts) | 验证事件等待、期限、当前授权、配对及副作用的提交时序 |
| [background-notes.test.ts](background-notes.test.ts)、[backgrounded-call-projection.test.ts](backgrounded-call-projection.test.ts)、[session-backgrounded-call.test.ts](session-backgrounded-call.test.ts) | 验证请求冻结和压缩的提示投影、交接记录格式、提交事实和观察流 |
| [background-tools-wait.test.ts](background-tools-wait.test.ts)、[background-tools-completion.test.ts](background-tools-completion.test.ts)、[child-background.test.ts](child-background.test.ts) | 从 SDK 入口验证独立工具推进、零采样的有界等待和完成门、`steer` 与内部消息释放，以及 child 的任务归属和取消 |
| [background-tools-resource.test.ts](background-tools-resource.test.ts)、[background-tools-capacity.test.ts](background-tools-capacity.test.ts)、[background-tools-recovery.test.ts](background-tools-recovery.test.ts) | 验证本地服务实际退出、跨 Turn 容量拒绝、并发组配对，以及已接纳等待的冷开和显式恢复 |
| [background-material.test.ts](background-material.test.ts)、[background-bare-artifact.test.ts](background-bare-artifact.test.ts) | 验证后台材料的任务归属、跨 Turn 领取、`p1.` 与裸摘要分页、child 交接、冷开后撤权，以及单读词法精读、命中和未命中回执时复核原材料 |
| [async-tool-transport-retry.test.ts](async-tool-transport-retry.test.ts) | 验证 `force_serial` 确认前后传输故障的原请求重发、冻结载荷、后项唯一执行、独立 attempt 用量，以及发送窗口、额度和压缩替换的边界。在 `pending` 登记时撤回原生产者读权，携结果的请求零派发、后项继续扣住 |
| [child-scheduling.test.ts](child-scheduling.test.ts) | 通过公开 SDK 验证 child 异步调度的 opt-in、双队列重叠、串行策略、`end` 独占与零采样等待，以及取消时运行项收到停止信号、排队项零派发 |
| [scheduling-receipt-recovery.test.ts](scheduling-receipt-recovery.test.ts) | 从主对话和 child 的实际 Journal 截点验证早期 ACK 在实时停止和冷恢复后的原始配对、真实工作终态、冷 `blocked` 恢复的首次采样、旧截点、`p1.` 实际读页、原生产者读权及服务就绪记录 |
| [scheduling-closure.test.ts](scheduling-closure.test.ts) | 验证 129 项满额投影和大授权快照在 Journal 上限附近仍可收口、`observe` 外部完成归原批配对、未发送的强制串行屏障关闭及调度召回零续派发 |
| [background-service.test.ts](background-service.test.ts) | 验证显式服务启动状态机：`kind:'service'` 冻结与指纹、一次性 `ready` 的独立快照、公布前退出或抛错的服务保留真实终态、待公布交接沿用名额和回收上限、就绪前退出或抛错即启动失败、取消与就绪或公布竞争、TTL 和 owner deadline 拒收迟到 `ready`、不可暂存就绪值的失败收尾、`abandon`、`detach` 保留原期限、`close` 对忽略停止的 `stop-unconfirmed`，未公布任务忽略停止时 `onStopUnconfirmed` 只通知一次而正常退出不通知、已公布任务只走视图、`close()` 照旧解析且抛错的 hook 不破坏它，以及普通任务不变和仅开 P1 的通道在装配拒绝服务工具 |
| [delegation.test.ts](delegation.test.ts)、[delegation-birth-tools.test.ts](delegation-birth-tools.test.ts)、[tree-limits.test.ts](tree-limits.test.ts)、[observe-deadlock-order.test.ts](observe-deadlock-order.test.ts)、[observe-message-wake.test.ts](observe-message-wake.test.ts)、[send-source-closure.test.ts](send-source-closure.test.ts)、[ask-material-snapshot.test.ts](ask-material-snapshot.test.ts)、[ask-budget-parity.test.ts](ask-budget-parity.test.ts)、[child-material-snapshot.test.ts](child-material-snapshot.test.ts) | 验证受监督子对话创建（`birthTools` 冻结、代数与容量上限）、输入树共享配额、`observe(wait=true)` 有向图防死锁与消息唤醒、`ask`/`send` 材料来源闭包及 `ask` 技能正文的预算边界 |
| [correction-response-workflow.test.ts](correction-response-workflow.test.ts)、[correction-response-child.test.ts](correction-response-child.test.ts)、[child-correction-qualification.test.ts](child-correction-qualification.test.ts)、[investigation-recovery-budget.test.ts](investigation-recovery-budget.test.ts)、[conversation-model-quota.test.ts](conversation-model-quota.test.ts) | 验证调查对话遗漏 `end` 时的同轮运行时纠正反馈及调查模型/工具调用上限 |

### 6. 上下文压缩、时间线分支、模型协议与表面观测

| 文件 | 覆盖范围 |
|---|---|
| [manual-idle-compaction.test.ts](manual-idle-compaction.test.ts) | 空闲压缩的准入与重入、取消、分支继承、滚动摘要、召回工具注入与用量归属；配合 `summary-resume.test.ts` 验证五个恢复断点 |
| [compaction-rules.test.ts](compaction-rules.test.ts)、[compaction-trigger.test.ts](compaction-trigger.test.ts)、[compaction-triggers.test.ts](compaction-triggers.test.ts)、[step-closure.test.ts](step-closure.test.ts)、[summary-material.test.ts](summary-material.test.ts)、[summary-continuation-main.test.ts](summary-continuation-main.test.ts)、[summary-resume.test.ts](summary-resume.test.ts) | 验证闭合步（Closed Step）识别、阻塞上下文压缩触发、五节摘要结构与引用校验、替换请求采用与恢复续行 |
| [timeline-records.test.ts](timeline-records.test.ts)、[timeline-commands.test.ts](timeline-commands.test.ts)、[timeline-business.test.ts](timeline-business.test.ts)、[safe-point-fields.test.ts](safe-point-fields.test.ts)、[safe-point-pages.test.ts](safe-point-pages.test.ts)、[rewind-id.test.ts](rewind-id.test.ts)、[rewind-settling.test.ts](rewind-settling.test.ts)、[rewind-authority.test.ts](rewind-authority.test.ts)、[branch-admission.test.ts](branch-admission.test.ts)、[branch-cancel.test.ts](branch-cancel.test.ts)、[branch-history.test.ts](branch-history.test.ts)、[branch-view.test.ts](branch-view.test.ts)、[workflow-continuation.test.ts](workflow-continuation.test.ts) | 验证同文件分支节点与前驱链、`safePoints` 分页、`whenIdle` 停稳判据、空闲原子 `rewind` 与 `workflow` 显式续行（`continueWorkflow`） |
| [gateway-chat-wire.test.ts](gateway-chat-wire.test.ts) | 从 `createAgentServer` 向本地 SSE 网关真实发送 POST，验证精确 URL、`baseUrl` 后缀、query 编码、静态头、各认证头与生成终态 |
| [output-stream-limits.test.ts](output-stream-limits.test.ts)、[stream-error-frame.test.ts](stream-error-frame.test.ts)、[stream-delta-shape.test.ts](stream-delta-shape.test.ts)、[non-sse-response.test.ts](non-sse-response.test.ts)、[failure-diagnostics.test.ts](failure-diagnostics.test.ts)、[transport-diagnostics.test.ts](transport-diagnostics.test.ts)、[transport-confirmation.test.ts](transport-confirmation.test.ts) | 验证 Chat Completions SSE 解析、语义与流字节双上限、流内 `error` 帧与 2xx 非 SSE 错误分类及上游诊断脱敏过滤；传输确认只在合格 SSE 本体上、首 token 之前发生一次，冒充的 media type、失败、取消和截止都不确认 |
| [attempt-final-fields.test.ts](attempt-final-fields.test.ts)、[attempt-failed-usage.test.ts](attempt-failed-usage.test.ts)、[attempt-response-blocks.test.ts](attempt-response-blocks.test.ts)、[stopped-attempt-usage.test.ts](stopped-attempt-usage.test.ts)、[request-attribution.test.ts](request-attribution.test.ts)、[usage-query.test.ts](usage-query.test.ts)、[session-usage.test.ts](session-usage.test.ts)、[usage-null-containers.test.ts](usage-null-containers.test.ts)、[usage-corruption-precedence.test.ts](usage-corruption-precedence.test.ts) | 验证 `(requestRef, attempt)` 身份、五项 Token 计数与 `finalFields` 确认、缓存命中/覆盖率计算及多范围 `usage` 查询 |
| [surface-projections.test.ts](surface-projections.test.ts)、[public-message-fields.test.ts](public-message-fields.test.ts)、[public-history-blocks.test.ts](public-history-blocks.test.ts)、[response-view.test.ts](response-view.test.ts)、[session-response.test.ts](session-response.test.ts)、[request-budget-snapshot.test.ts](request-budget-snapshot.test.ts)、[session-context.test.ts](session-context.test.ts)、[request-material-snapshot.test.ts](request-material-snapshot.test.ts)、[read-sources-snapshot.test.ts](read-sources-snapshot.test.ts)、[source-window-final.test.ts](source-window-final.test.ts)、[history-response-metadata.test.ts](history-response-metadata.test.ts)、[history-source-closure.test.ts](history-source-closure.test.ts) | 验证公开消息历史（含 `blocks`）、`session.response(requestRef)`、`session.context(requestRef)` 预算快照与请求材料来源回溯 |
| [session-activity.test.ts](session-activity.test.ts)、[tool-activity-liveness.test.ts](tool-activity-liveness.test.ts)、[tool-events-projection.test.ts](tool-events-projection.test.ts)、[session-tool-facts.test.ts](session-tool-facts.test.ts)、[session-tool-value.test.ts](session-tool-value.test.ts)、[fact-scope-projection.test.ts](fact-scope-projection.test.ts)、[fact-read-location.test.ts](fact-read-location.test.ts)、[fact-location-cache.test.ts](fact-location-cache.test.ts)、[session-watch-inputs.test.ts](session-watch-inputs.test.ts)、[session-watch-activity.test.ts](session-watch-activity.test.ts)、[session-watch-tools.test.ts](session-watch-tools.test.ts)、[session-watch-tool-owner.test.ts](session-watch-tool-owner.test.ts)、[session-watch-errors.test.ts](session-watch-errors.test.ts)、[session-watch-registration.test.ts](session-watch-registration.test.ts)、[watch-preview.test.ts](watch-preview.test.ts)、[watch-watermark.test.ts](watch-watermark.test.ts) | 验证会话 `activity` 快照、`toolFacts` / `readToolValue` 分页与字节边界、有界 `watch` 观察流（32 条 / 1 MiB 上限、`slow-observer`、流式 `delta` 预览） |
| [p0-regressions.test.ts](p0-regressions.test.ts)、[p1-fixes.test.ts](p1-fixes.test.ts)、[s1.test.ts](s1.test.ts)、[s2.test.ts](s2.test.ts)、[ts-auth-prepared.test.ts](ts-auth-prepared.test.ts)、[ts-end-evidence.test.ts](ts-end-evidence.test.ts)、[ts-fact-delegation-tree.test.ts](ts-fact-delegation-tree.test.ts)、[ts-fact-ownership.test.ts](ts-fact-ownership.test.ts)、[ts-large-arguments.test.ts](ts-large-arguments.test.ts)、[ts-mixed-batch-crash.test.ts](ts-mixed-batch-crash.test.ts)、[ts-plain-batch-crash.test.ts](ts-plain-batch-crash.test.ts)、[ts-read-artifact-ownership.test.ts](ts-read-artifact-ownership.test.ts)、[ts-save-finish-recheck.test.ts](ts-save-finish-recheck.test.ts)、[ts-wire-error-classification.test.ts](ts-wire-error-classification.test.ts) | 历次交叉审计与故障注入回归测试（含大参数附件冷恢复、工具批次崩溃重放与权限边界复核） |
