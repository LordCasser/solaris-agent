# TypeScript 开发与验证

本文记录 Node.js / TypeScript 的当前装配接口、部署步骤及验证证据。共同功能与 HTTP 合同见根目录 [OpenSpec](../../openspec/README.md)，三语言宏观架构见[根设计文档](../../docs/design/README.md)，本实现的模块与异步机制见[架构细节](architecture.md)。带日期的验收记录保留当时的测试数量、API 名称与联调观测；其中已删除的旧字段仅作历史描述，不是当前用法。

当前实现包括 generation、workflow、interactive 和 loop。workflow 由程序推进阶段，必要时创建单轮调查 conversation，在固定工具范围内调用 native/MCP，再校验结论并生成报告。四类 channel 共用 SDK、HTTP、JSONL、取消和权限检查；interactive 另提供正文 SSE 与消息历史。

P0 [build-durable-generation](../../openspec/changes/archive/2026-10-23-build-durable-generation/tasks.md) 和 P1 [add-tool-workflows](../../openspec/changes/archive/2026-10-23-add-tool-workflows/tasks.md) 均已验收归档；P2 同样已验收归档，明细见 [add-interactive-channel](../../openspec/changes/archive/2026-10-23-add-interactive-channel/tasks.md)。[loop](../../openspec/changes/archive/2026-10-24-add-loop-channel/proposal.md) 已实现固定间隔调度与每轮独立执行；[W-05](../../openspec/changes/archive/2026-10-26-add-blocking-compaction/proposal.md) 已实现通过无工具辅助采样进行阻塞压缩。父子委派及 ask/send 见下节。动态计划、手动及提前压缩、其他 sideband 用途和外部 feedback 尚未实施。完整目标仍见[架构文档](../../docs/design/README.md)，不能把那里列出的能力当成当前实现。

## 父子 conversation 委派

workflow、interactive 以及复用 workflow 的 loop 使用同一 `DelegationConfig`；generation 不提供工具。工具定义先通过 `registeredTools` 注册，channel 的 `tools` 再列出允许此 channel 使用的用户工具。配置中的 target 是已有 `ConversationConfig`，必须提供 object 根节点的 end schema，例如：

```ts
delegation: {
  targets: {
    researcher: {
      model: 'primary/configured-model',
      instructions: '根据任务材料调查，并用 end 提交结果。',
      sampling: { maxOutputTokens: 512 },
      tools: ['search'],
      end: {
        type: 'object',
        properties: { conclusion: { type: 'string' } },
        required: ['conclusion'],
        additionalProperties: false,
      },
    },
  },
  maxGeneration: 2,
  maxChildren: 4,
}
```

工具定义通过 server options 的 `registeredTools` 注册；`channel.tools` 声明此 channel 可用的用户工具上限。target 的 `tools` 省略时继承 channel 上限，显式列表只选择其中与 channel 上限相交的工具，`[]` 表示不给 child 用户工具。child 根据自己的 target 配置与当前授权确定执行工具，不继承父 conversation 的工具选择。传入 child 的证据另按当前 `read` 授权检查；读材料权限不授予工具执行权。后续授权放宽不会提高 child 的出生上限。根为第 0 代，达到 maxGeneration 后创建工具从实际 schema 和提示中移除；运行时仍拒绝伪造创建。maxChildren 限制整个 session 的活动子项。

模型调用 `conversation_create({key,target,material})` 后可继续创建、协调；创建回执包含可直接复用的 `wait:{conversationIds:[conversationId],wait:true}`。`conversation_observe({conversationIds,wait:true})` 可等待同一输入/有效归属树内的显式目标；省略 IDs 仍等待直属 child。等待挂起当前 ToolCall，等任一目标终结或 caller 收到消息，不负责启动目标工作。运行时在提交边界拒绝等待环，等待期间不占模型或外部工具许可。观察返回活动概要，不含正文。用 `conversation_message({mode:'ask',conversationId,content})` 问询目标闭合上下文，包括已完成 child；用 `mode:'send'` 向活动目标补材料。ask 占发送方模型额度；send 与等待不采样。`conversation_cancel({conversationId})` 只停止直属 child 的子树。消息与问答保留原工具来源，不能扩大接收方权限。

受控验证位于 [delegation.test.ts](../test/delegation.test.ts)：双模式并行、单模型/工具许可下 IDLE、消息与结束竞争、代数双检查、子树取消、局部失败、恢复、嵌套 ask/send 来源和 ask 额度。公共入口共享场景见 [delegation-contract-runner.ts](../test/delegation-contract-runner.ts)，实际 tarball 消费在源码目录外复跑双模式。具体测试数量和三语言结果见[根实现矩阵](../../docs/implementation-matrix.md)。

## 结构化服务错误

`ServiceError` 的 `code` 和 `status` 保持错误身份及 HTTP 状态；可选第三个参数 `details` 是 JSON object，表示该错误已确定且可公开的定位事实：

```ts
throw new ServiceError('conversation-forbidden', 403, {
  constraint: 'material-read',
  conversationId,
  sourceTool: 'search',
  sourceCallRef,
});
```

没有 details 的错误继续省略该字段。HTTP 错误体在有 details 时透传该 JSON object。已接纳输入的 details 随首个 stop 记录，并由 `Submission.wait()`、`findInput()` 和 SSE result 使用同一结构返回；恢复读取不重新计算。工具拒绝的 details 保存在原工具调用及 `toolFacts()` 中，有 details 时工具回执为 `{error:{code,message,details}}` JSON。错误 details 仅使用明确的约束定位字段，不能放入工具参数/结果、凭证、私有路径或异常 message。

## 数据卷所有权

`createAgentServer` 在任何 Journal 打开或尾部修复前，以 Node 自带 `node:sqlite` 在 realpath 后的数据目录取得 OS 级独占锁。该锁从 Runtime 构造成功起一直持有到所有 session 和 Journal 关闭。锁数据库文件仅承载 SQLite 的文件锁状态，不含业务表；正常 close 后保留该文件，避免删除后产生 inode 替换竞态。第二个进程打开同卷（包括目录符号链接别名）会收到 `ServiceError('volume-already-open', 409, {constraint:'storage-owner'})`，不会等待或触碰 session 日志。进程被 OS 终止后文件锁自动释放，恢复仍须由新 Runtime 显式执行。该机制只协调本机 SQLite 文件锁，不提供 NFS 等分布式文件系统上的跨机锁。
非 busy/locked 的 SQLite 操作错误通过 `ServiceError('storage-failed', 503)` 报告，不暴露 SQLite message 或卷路径；数据卷目录创建和路径解析沿用文件系统错误语义。

## 运行

需要 Node.js 24 或更新版本。持久化、HTTP 和调度使用 Node 标准库；JSON Schema 校验使用 Ajv。MCP 仅由独立子路径使用官方 `@modelcontextprotocol/client`；它是 optional peer，应用按需安装。仓库的 `npm ci` 会安装该开发依赖供构建和测试使用。TypeScript 和 Node 类型是开发依赖，版本由 package-lock.json 固定。默认包没有各业务系统的产品客户端。

以下命令在 `typescript/` 目录执行：

```sh
npm ci
npm test
npm run check
npm run build
node dist/examples/main.js
```

2026-10-26 的[官方模型 SDK 评估](model-sdk-evaluation.md)用 33 组本地对照决定保留当前 fetch/SSE，没有新增生产依赖。`npm test` 182/182、`npm run check` 通过；`npm run test:package` 1/1，包含不安装 MCP 的根包消费以及显式安装后的 MCP 子路径运行与类型检查。候选 SDK 的临时安装及手动实验命令见评估页；它不进入 `npm test`，也不使用真实模型凭证。

运行 `node dist/examples/main.js` 前通过部署环境设置以下变量。密钥不写进源码、URL、session 或命令示例。

| 变量 | 用途 |
|---|---|
| SOLARIS_API_TOKEN | 调用本服务的 Bearer 凭证，至少 24 字符 |
| SOLARIS_ENDPOINT | Chat Completions API 根地址，例如包含 `/v1` 的根；协议追加 `/chat/completions` |
| SOLARIS_MODEL | provider 的模型 ID |
| SOLARIS_CONTEXT_TOKENS | 模型上下文上限，正整数 |
| SOLARIS_MAX_OUTPUT_TOKENS | 输出预留及模型输出上限，正整数 |
| SOLARIS_LLM_KEY | 调用模型的 BYOK 密钥；派发时才解析 |
| SOLARIS_DATA_DIR | 可写数据卷目录，默认 `data`；镜像中为 `/data` |
| HOST / PORT | 默认 `0.0.0.0:3000` |

[examples/main.ts](../examples/main.ts) 是最小部署入口（演示装配，不属于 SDK 包产物）：装配 `text` channel，将受控 API 凭证映射到固定演示主体，启动时调用 `core.recover()`，收到退出信号后关闭本地调用。该凭证只代表一个主体；多用户部署应替换认证与授权函数，不能给所有终端用户共用演示身份。真实 IAM 映射仍待业务确认。

Docker 镜像内使用非 root 用户，构建时运行全部测试。以下命令在仓库根目录执行：

```sh
docker build -f typescript/Dockerfile -t solaris-agent:p2 typescript
docker run --rm --env-file .env -p 127.0.0.1:3000:3000 \
  --mount type=volume,src=solaris-data,dst=/data solaris-agent:p2
```

一个可写数据卷只交给一个服务进程；不要为同一卷启动多副本。进程内会拒绝第二个 owner，跨进程独占由部署保证。默认测试文件和临时目录自行清理，不连接真实模型服务；手动联调单独执行。

## 装配与调用

[index.ts](../src/index.ts) 导出普通函数与类型；当前没有独立网络客户端包。channel 定义输入输出函数、固定材料和模型选择，不定义执行循环：

```ts
const channel = defineGenerationChannel({
  name: 'text',
  version: '1',
  generate: {
    model: 'primary/configured-model',
    instructions: '根据提供的材料回答问题。',
    sampling: { maxOutputTokens: 256 },
  },
  readOutput(text) {
    if (!text.trim()) throw new Error('Empty answer');
    return { text };
  },
});
```

generation 默认输入为非空字符串。自定义 JSON 输入须同时配置 `parseInput` 和 `renderInput`；`readOutput` 返回 JSON。三个函数均为同步、无外部副作用的部署代码。接纳前完成输入解析，恢复使用已保存的解析结果；已保存模型回答但未完成校验时，可重新执行输出校验。generation 仍拒绝 tools、skills 和交互输入 mode。

`createAgentServer` 接受 channel、provider、全局用户工具定义 `registeredTools`、数据目录、实现摘要、`authorize` 和 `resolveCredential`。注册工具不会自动授予 channel 或 conversation 调用权。`authorize` 分别处理 create/read/execute/cancel/tool/rewind，并检查传入的主体、channel、材料来源及模型范围；执行与正文读取都必须检查材料权限。返回 `unknown` 或抛错代表权限暂不可确认。取消检查不依赖材料正文读取权。BYOK 解析函数只返回当前密钥，不将密钥保存到快照。

宿主完成认证后使用所得 principal 调用 SDK，不从业务正文取得身份：

```ts
const session = await core.createSession({ channel: 'text', sessionId, principal });
const receipt = await session.submit({ requestId: 'question-1', content: '说明这段材料' });
const result = await receipt.wait();

// 断连后仍使用原 ID；这些操作不会重新执行模型请求。
const reopened = await core.openSession({ channel: 'text', sessionId, principal });
const current = await reopened.findInput('question-1');
for await (const event of reopened.watch({ requestId: 'question-1', signal })) {
  // snapshot / progress / result，只交付状态和校验后的结果。
}
```

`sessionId` 是调用方生成的标准小写 UUID，`requestId` 在 session 内唯一。相同 requestId 返回原输入，不采用重试正文；generation 的新业务输入使用新 session；workflow 的首次业务输入按分支接纳，分叉后用新 requestId 显式 continuation；interactive 在同一 session 用新 requestId 继续对话；loop 只接受一个外部启动输入，后续由服务生成独立输入。`wait({signal})` 和 `watch({signal})` 的 signal 只停止观察。generation/loop 业务取消调用 `session.cancel()`；interactive/workflow 必须传 `session.cancel({branchId})`，interactive 可用 `session.cancel({branchId,turnId})` 只取消指定 turn。宿主的 `session.close()` / `core.close()` 只关闭本地调用，保留恢复检查点，丢弃旧观察尚未交付的缓冲。

session.close 后仍可显式 resume，新恢复不采用关闭前尚未结束的检查。未提交输入不能沿旧调用继续接纳；已经保存的输入保留接纳回执和原期限，旧调用不能重新挂上计时器。core.close 后原服务及其句柄失效，包括读取、原 ID 重试和观察；并发 close 等待同一清理结果，单个 session 清理出错不跳过其他 session。全部清理结束后再释放卷占用，由新的服务实例打开，旧 Journal 不能重新开启写入。

HTTP 路径和状态码见[接口表](../../docs/design/service/02-api.md#22-http-资源和状态)。四类 channel 共用 session、inputs 和 cancellations 路由；interactive 另外提供 `GET .../messages`。创建正文为 `{}`，generation/loop 输入正文为 `{requestId, content}`；interactive/workflow 增加必需 branchId，分叉 workflow 续行使用 `{requestId,branchId,continuation:true}`。interactive 可附 `mode: "followUp"`，取消正文可带 `turnId`；首次创建 201，首次接纳 202，原 ID 重试 200。没有独立 workflow 或 HTTP resume 接口。

## 交互式对话

interactive 为一个 session 创建唯一主 conversation。输入是非空字符串；每次提交接受一个输入，缺省模式为 `followUp`，也可显式传入该模式。忙时按接纳顺序进入有界队列，当前 turn 成功收尾后逐项启动；P2 不支持 steer 或 interrupt。配置没有 `readOutput`：turn 的模型回答作为文本保存并通过输入结果与消息历史读取。

```ts
const channel = defineInteractiveChannel({
  name: 'chat', version: '1',
  tools: ['case_lookup'],
  conversation: {
    model: 'primary/configured-model',
    instructions: '只根据获准材料回答。',
    sampling: { maxOutputTokens: 512 },
    tools: ['case_lookup'],
  },
  limits: { maxQueuedInputs: 16 },
});

const chat = await core.createSession({ channel: 'chat', sessionId, principal });
const branchId = (await chat.view()).branch!.branchId;
const first = await chat.submit({ branchId, requestId: 'q1', content: '调查这个账号' });
const second = await chat.submit({ branchId, requestId: 'q2', content: '再检查关联账号', mode: 'followUp' });
const result = await second.wait();
```

server 的 `registeredTools` 保存用户工具定义，`channel.tools` 是该 channel 的用户工具上限。`conversation.tools` 省略时继承 channel 上限，显式列表与上限求交，`[]` 不启用用户工具；最终普通工具列表同时决定模型 schema 和执行检查。系统工具由 SDK 按 channel、target 和 generation 场景注入，不能由 conversation 配置扩权。公开消息只说明工具响应已保存，不包含工具参数或证据正文；已保存证据仍按 session 的来源权限整体检查。interactive 的每个输入视图包括 `delivery`、服务计算的 `deadlineAt` 和绑定后的 `turnId`；queued 尚未绑定 turn。每个输入和 turn 均沿用原期限，入队、刷新或重连不会延长它。

刷新后用原 `sessionId` 打开 session，并用 `requestId` 查输入或恢复观察。服务启动时由可信宿主调用 `core.recover()`；实现或权限暂不可用时，修复后由宿主显式调用 `session.resume()`。HTTP 查询和重新登录只读取状态，不恢复执行。`session.cancel({branchId,turnId})` 作用于指定 interactive turn；旧 turn 已终结时重试返回原状态，不会停止后续 turn。

`session.watch({requestId, signal})` 对 interactive 返回包含 `type`、`input` 的事件。snapshot 明确带 `partial`：当前临时正文或 `null`；`delta` 是临时片段，`message` 是已提交正文，`result` 是输入处理终态。输入视图和正文分别合并：输入按 `requestId`、对话按 `turnId`，持久消息按 `messageId` 与 `position`。消息写入后会清空对应 partial；断连或进程重启后只以新 snapshot 的 partial 为准，不把旧临时正文恢复成消息。HTTP SSE 的 `data` 对四类 channel 都发送与 SDK 相同的事件对象；共同字段为 `type`、`input`，interactive 按事件附带 `partial`、`delta` 或 `message`。

`session.activity({conversationId?})` 返回当前分支的只读活动投影；conversation scope 只收窄 conversation 和归属请求。`session.watch({signal})` 观察 session 活动并先发 `snapshot`，提交后发 `activity`；`session.watch({conversationId, signal})` 可缩小范围，不能与 requestId 同时使用。HTTP 对应 `GET .../activity` 和 `GET .../events`，也支持可选 `conversationId`。快照含 `sessionId`、原 Journal `commitSeq`、`conversations` 和 `requests`，不包含角色标签。无 conversation 的 generation request 会以 `conversationId: null` 表示。工具增量只包含调用身份、状态、首次派发时间、结束时间和原始参数字符串的 SHA-256 摘要，不包含参数或结果正文。首次工具派发时间与 attempt 一起提交，重试沿用该值；旧记录没有时间时保持 `null`，不从当前读取时刻推测。已提交但缺少结果的旧调用在冷打开后是 `unknown`，而不是仍在运行。conversation 的 `lastEventAt` 包括关联输入接纳/终结与请求或工具的已有事件时间。Loop 只投影活动轮，空闲时投影最近完成轮，不累计历轮活动。交互式工具事实通过 `{requestId, conversationId}` 读取，workflow 仍通过 `{requestId, investigationRef}`；值读取沿同一 scope、callRef 和固定 input 边界，并在每次读取时检查当前 read 权限。

Chat Completions adapter 会把真实 `reasoning_content` 与普通正文变成按接收顺序排列的 `{type:'reasoning'|'text', text}` blocks；相邻同类型片段合并。`ModelResult.text` 和业务输出只包含正文。后续模型请求会把历史 assistant reasoning blocks 作为 `reasoning_content` 发送；摘要、签名或 opaque provider 字段不被当作正文或 reasoning。自定义 protocol 若只提供普通 text，可得到 text block，不会合成 reasoning。

每个实际 requestRef/attempt 的临时内容可通过输入 `watch` 的 partial/delta 和 session `watch` 的 typed delta 观察。session delta 带 `requestRef`、`attempt`、`kind`、`blockIndex`、`sequence` 及原 conversation/turn；直接请求使用 null conversation/turn。preview 只存在内存，retry、失败、取消及 close 后清除；正文与 reasoning 共用既有模型输出字节限制。完整响应只在原 request result 接纳提交时持久化。`session.response(requestRef)` 与 `GET .../responses/:requestRef` 返回完整 blocks；请求尚未保存完整结果返回 `response-not-found`/404。读取按原 input 绑定检查当前 read 授权，不调用 provider、工具、业务回调或恢复流程。

`session.context(requestRef)` 与 `GET .../context?requestRef=...` 返回该冻结请求的 `{sessionId, requestRef, commitSeq, model, contextTokens, estimatedInputTokens, reservedOutputTokens, headroomTokens, remainingInputTokens}`。请求冻结后即可读取，不需要等完整 response；未冻结或未知的 requestRef 返回 `request-not-found`/404，HTTP query 缺失、空值、重复或多余参数返回 `invalid-context-scope`/400。预算沿该 request 的原 input/binding 读取已保存估值、实际模型窗口、冻结 payload 的输出预留及模型/channel headroom；余量为 `max(0, 窗口 - 估值 - 输出预留 - headroom)`，任一组成未知时为 `null`。它是启发式预算估值，不是 provider usage；读取只检查当前 read 权限，不重新估算、不累计历史 usage、不调用模型或压缩，也不写入 Journal。

`createSession({channel,sessionId,principal,metadata?})` 可在首次 init 中原子保存 JSON object metadata。view 和获准 list 返回保存值的 JSON 副本；同 ID 幂等重试不覆盖初值，省略时不返回 `metadata` 字段。metadata 内业务 ID 只是普通值，不建立唯一约束。HTTP `PUT /channels/:channel/sessions/:sessionId` 接受同一可选字段；非 object 返回 `invalid-metadata`/400。

`AgentServer.deleteSession({channel,sessionId,principal})` 与 `DELETE /channels/:channel/sessions/:sessionId` 删除 session，HTTP 成功返回空 `204`，缺失返回 `session-not-found`/404。删除按 init owner 和当前 `action: 'delete'` 授权；不要求旧业务实现或历史材料可读。只有无模型/工具调用、无未终结 input/队列、无 child 或待提交工作才可删除。未启动 loop 与停止并完成收尾的 loop 可删除；等待下一轮的 loop 仍返回 `session-busy`/409。观察者不阻止删除，删除后旧 handle 返回 `session-closed`，同 ID 创建得到新 session。目录先 rename 到 channel 下 `sessions/` 外，再清理；清理失败或中断不让 list/open/recover 复活旧对象。Server close 等待删除 I/O 完成后再释放卷锁。

历史通过 `session.messages({branchId, head, untilCommit, limit, cursor})` 或 `GET .../messages?untilCommit=...&limit=...&cursor=...` 分页读取。第一页省略 `untilCommit` 时采用当前完整提交边界；返回的 cursor 固定该边界和位置，后续页继续使用同一 `untilCommit`。重连或切换正文观察时，先接收新 snapshot，以其 `input.branchId`、`input.historyHead` 和 `input.commitSeq` 固定分支、head 和 untilCommit 补齐历史；按 message ID 合并并按原 position 排序。`commitSeq` 表示状态读取边界，不代表此前消息已经全部收到。

失败或取消决定与当时 queued 输入的 discarded 同批保存；这些输入没有回答，也不自动恢复。单项排队到期只丢弃该项。停止收尾后可按当前权限接纳新输入，原已纳入消息和配对停止回执仍进入下一 turn；服务从已保存 turn 状态补充停止说明，不采用旧候选或 partial，不把旧目标自动续作待办。取消回执归属停止提交时的目标，即使返回前已有新输入也不改用新输入的状态。

## 固定 workflow

下面只演示 SDK 接线，不定义告警业务字段。将 `case_lookup` 工具与该 channel 一起传给 `createAgentServer`，即可使用上一节的 session 接口。

```ts
type Checkpoint = { phase: 'investigate' } | { phase: 'report'; conclusion: string };
const model = {
  model: 'primary/configured-model',
  instructions: '只根据已取得的证据回答，说明缺失信息。',
  sampling: { maxOutputTokens: 512 },
};
const channel = defineWorkflowChannel<string, string, Checkpoint>({
  name: 'investigation', version: '1', tools: ['case_lookup'],
  readOutput(text) {
    if (!text.trim()) throw new Error('Empty report');
    return text;
  },
  execute: {
    configurations: { investigator: { ...model, tools: ['case_lookup'], end: {
      type: 'object', properties: { conclusion: { type: 'string' } },
      required: ['conclusion'], additionalProperties: false,
    } }, reporter: model },
    initial: () => ({ phase: 'investigate' }),
    progress: checkpoint => ({ phase: checkpoint.phase }),
    async advance(checkpoint, ctx) {
      if (checkpoint.phase === 'investigate') {
        const answer = await ctx.investigate('evidence', 'investigator', ctx.input);
        if (answer.status === 'working') return;
        if (!('value' in answer.candidate)) throw new Error('Read the candidate reference before adoption');
        const candidate = answer.candidate.value as { conclusion: string };
        const facts = await ctx.toolFacts({ investigationRef: answer.ref });
        if (!facts.items.some(fact => fact.name === 'case_lookup' && fact.outcome === 'succeeded')) {
          throw new Error('Missing successful case evidence');
        }
        await ctx.save({ phase: 'report', conclusion: candidate.conclusion });
      } else {
        const answer = await ctx.request('report', 'reporter', checkpoint.conclusion);
        if (answer.status === 'working') return;
        await ctx.finish(answer.text);
      }
    },
  },
});
```

只有 investigate 创建 conversation，并与唯一 included 输入、turn 同批保存。`request` 是直接无工具请求，不创建 conversation，也不使用 conversation 的 `tools` 选择；`execute.configurations` 保存具名普通配置。workflow 可配置 `parseInput` 返回业务 JSON，材料由 advance 显式传给 request/investigate，不使用 generation 的 renderInput。

两种调用进行中都返回 `{status: 'working', ref}`；request 完成返回 `{status: 'completed', ref, text}`，investigate 完成返回 `{status: 'completed', ref, callRef, candidate}`。调查必须配置角色的 `end` schema；SDK 自动追加 system 完成义务并装配同名本机工具，模型必须独立调用它。candidate 的 inline 值或引用来自原工具 evidence，父流程自行校验业务条件。上例只读取第一页；多次取证的业务应按 cursor 继续读取以覆盖全部事实。working 表示本次 advance 应退出；运行时处理调用后重新进入原检查点。ref 供内部追溯，不是新增公开资源或读取凭证。key 最长 64 字符，允许字母、数字、下划线、连字符和点；同一 key 不能跨请求/调查、阶段、角色、材料或有效期限复用。冲突报 workflow-key-conflict，不悄悄创建新工作。调查可传入较早的绝对 deadlineAt，不能延长原 submission 期限；应从已保存检查点取得这个值，不在每次进入时重新计算。

每个检查点至多处理一个调用。save/finish 要求程序先取得已收尾的结果；ctx 在 advance 退出、取消、阻塞或关闭后失效。阶段验证在 advance 中完成，外部 I/O 只走受控 request/investigate。initial、progress、readOutput 均为同步纯函数；progress 与检查点同批保存，观察直接读取 `progress.details`。finish 保存候选后，由运行时执行 readOutput 并提交终态；等待最终结果用 receipt.wait，不把 finish 返回当作已公开成功。最终状态与最后保存的阶段投影分别表达，不自动改写业务进度字段。

默认每个 workflow 最多推进 32 次检查点；每个调查最多 12 个模型请求、24 个工具调用名额。模型请求各自仍受 maxAttempts 限制；安全工具再次执行也消耗工具名额，每个 call 最多 2 次尝试。工具期限在批次保存时固定为不超过调查期限的 30 秒，排队也消耗这个时间。服务默认最多 4 个工具在途、64 个等待；单个调查的工具批次始终串行。所有限制随 session 保存，恢复不重置。更短的调查期限到期会停止整个 workflow。

## 固定间隔 loop

`defineLoopChannel` 接受 workflow 的同一套字段，增加 `intervalMs`；`ctx.scheduledAt` 是本轮固定时间点。下面用周期复核示意每小时独立执行一轮；数据源、应用工具和归档合同由接入该 core 的应用提供：

```ts
const periodicReview = defineLoopChannel<string, string, null>({
  name: 'periodic-review', version: '1', intervalMs: 60 * 60 * 1000,
  limits: { timeoutMs: 120_000 },
  readOutput: text => text,
  execute: {
    configurations: { analyst: model },
    initial: () => null,
    async advance(_, ctx) {
      const answer = await ctx.request('review', 'analyst',
        `${ctx.input}\n本轮时间点：${new Date(ctx.scheduledAt).toISOString()}`);
      if (answer.status === 'completed') await ctx.finish(answer.text);
    },
  },
});
```

创建 session 不启动定时工作，首次外部提交立即执行第一轮；之后按首次接纳时间加整数倍 intervalMs 触发。轮内限制沿用 workflow 的请求、调查和阶段限额；每轮都有新的 deadlineAt，不延用前轮历史、证据或额度。相同流程 key 在不同轮各自生效。需要历史时通过获准工具显式读取。

定时器只负责唤醒。长轮次错过的点跳过，结束后等待下一个未来点；正常运行唤醒迟到取最近已到点，空闲重启则跳过全部离线时间点。不会堆积补跑或并行开启下一轮。普通单轮失败继续未来触发；授权不明、撤权、初始化失败或缺少原实现阻塞调度，只有宿主显式 resume 重新检查。已结束轮不复活。

`session.view().loop` 返回 idle/waiting/working/blocked/stopping/stopped、intervalMs，以及 waiting 时的 nextAt；各轮 input 返回 source、scheduledAt、deadlineAt、持久进度和结果。`listInputs` 按接纳顺序分页，`wait/watch` 只观察指定 requestId。历史读取及 SSE 重新认证按所观察轮检查材料权限；无权的轮不进入列表或 latestInput。定时输入 ID 使用保留的 `loop-` 前缀，外部只能重试已经存在的 ID，不能以新 ID 再次启动。

`cancel()` 持久停止未来触发，并收尾当前轮，返回 `{sessionId, status: 'stopped', cancelRequested: true}`；空闲时取消同样生效。成功先提交则保留原结果，仍停止后续调度。close 只关闭本地活动；恢复已接纳轮沿原请求、证据和期限继续。取消后的 session 不能重新启用，变更间隔、输入或版本使用新 session。

JSONL 顶层 `loop` 保存首次输入引用、anchorAt、nextAt、活动引用和停止/阻塞事实；各轮普通流程记录使用 `l:<submissionId>:` 前缀，仍共用一个提交序号。接纳同批保存输入、流程初始化和调度；终态与清除活动引用、推进 nextAt 同批提交。未新增轮次类、持久队列或单独调度文件。记录持续增长，尚未做长期日志分段或性能容量承诺；也未提供 cron、补跑、热更新、暂停或仅取消一轮的接口。

## 工具与 MCP

native 工具使用 `defineTool({name, description, parameters, parseArguments, execute, ...})`。parameters 是 object 根节点的 JSON Schema；默认按 draft 2020-12 校验，也接受显式 draft-07。先校验模型参数，再运行同步 parseArguments，再校验其 JSON 结果；不通过则返回工具错误，不执行动作。execute 返回 `{data, isError?}`，data 必须可序列化。可选 toModel 是同步纯格式化函数。`parallel: true` 拒绝装配。

MCP 工具使用同一个执行门。应用先执行 `npm install @modelcontextprotocol/client@2.3.1`，再从专用子路径导入；根入口不加载 MCP，也不重导出 MCP 接口。部署侧显式绑定远端工具：

```ts
import { defineMcpTool } from 'solaris-agent/mcp';

const lookup = defineMcpTool({
  name: 'case_lookup', description: '读取指定事件的证据。',
  parameters: {
    type: 'object', properties: { caseId: { type: 'string' } },
    required: ['caseId'], additionalProperties: false,
  },
  sources: ['cases'], replay: 'safe',
  mcp: { url: configuredMcpUrl, tool: 'lookup_case', credentialRef: 'case-reader' },
  resolveCredential: (principal, reference, signal) =>
    credentials.resolve(principal, reference, signal),
});
```

这里的 safe 以该工具确为可重复的只读查询为前提。缺省 replay 为 never；safe 仅允许中断后结果未知的原调用再次执行，不开启普通错误自动重试。native 上下文提供 principal、channel、sessionId、conversationId、turnId、callRef、configurationKey、generation、parentConversationId、deadlineAt 和 signal。若依据是远端幂等写入，由工具作者从稳定 callRef 派生幂等键，不能在每次调用中重新生成。MCP 不自动注入幂等参数；无法证明重复安全的远端工具保持 never。

P1 使用 Streamable HTTP，每次实际调用前建立连接并核对远端工具名和 input schema，schema 对象键顺序不影响比较。连接关闭或 tools/list_changed 使本次绑定失效；重建连接也必须重新核对。实际 tools/call 单发，不隐式重连重发、不协商 OAuth、不跟随重定向，不接管远端后台任务。只接收文本块和 structuredContent，非文本内容报工具错误。凭证按当前主体临时解析，快照只保存 credentialRef。

`registeredTools` 注册可复用的工具实现；`channel.tools` 定义单个 channel 的用户工具上限；conversation 配置通过 `tools` 选择有效集合，省略继承上限、显式列表求交、空列表关闭用户工具。模型 schema 与执行入口使用同一有效集合。系统工具按场景注入，不由用户配置授予。调查创建时用 `action: 'tool', tool: {name}` 检查初始可用性；未给 arguments 表示能力检查，不表示允许任何资源。实际执行使用已校验完整参数再次授权，权限未知时阻塞。工具的 sources 声明须覆盖其可能返回的来源，资源级限制由 authorize 检查 arguments。

证据保存后，继续执行、采用结果和读取 session 均使用 `action: 'read', tool: {name, arguments}` 复查原调用对应的资源；读取历史不要求继续持有该工具的执行权。generation、workflow 和 interactive 把其已保存材料纳入 session 检查，即使证据尚未被业务采用；loop 则按每轮独立检查，调度元数据读取不授予历次结果的读取权。权限恢复不复活已经失败的输入。view/findInput/列表返回鉴权前捕获的快照，防止异步鉴权期间新增证据后，带出未检查的新结果；随后读取可取得更新的 commitSeq。

先保存参数，再保存“可能已执行”标记，然后调用工具；证据与模型回执分开提交。恢复若已有证据，只重新格式化；已有回执则直接继续；存在标记而没有证据时，按原 replay、权限、次数和期限处理。格式化失败保存工具错误，不重新查询。取消给尚未配对的调用补停止回执，有限收尾后结束；迟到结果不写证据、不推进阶段。JSONL 恢复检查回执与上下文中的原工具调用配对。

模型工具正文默认上限 8192 UTF-8 字节，工具可以通过 maxModelOutputBytes 收紧。超过正文上限的原始证据保存到 session 的 `artifacts/`，JSONL 记录随机引用、字节数与 SHA-256。证据默认上限 8 MiB，超出则工具失败；孤立附件不证明提交成功。附件按 session 一起保留，当前没有单独清理服务。格式化即使只返回短摘要，也保留完整证据引用。

需要分页时，在 channel 和角色中显式加入保留名称 read_artifact，无须另注册函数。P1 仅允许读取**当前 conversation 自己已终结工具的附件**；同 session、知道引用或正文提到引用都不能扩权。参数为 artifactRef、offset、maxBytes，按 UTF-8 字节分页并校验原附件摘要；输出预留引用和 nextOffset 的空间，拒绝非法字符边界，失败不回源补查。固定材料附件和跨 conversation 交付尚未实施。不存在公开附件读取接口。

## 恢复与记录

session 保存在 `data/<channel>/sessions/<sessionId>/main.jsonl`。每行是一个有序批次，记录初始化、输入、冻结请求和各 attempt 的更新；workflow 的检查点、interactive 的主 conversation，以及 loop 调度和各轮记录也在同一文件。只有大证据另存不可变附件。完整写入后才发布内存视图、派发调用和确认接纳。这里只保证约定的进程恢复，不承诺主机断电零丢失。

消息正文只写入不可变的 `message:<historyId>:<index>` 记录。conversation 保存消息数量，冻结 payload 用 `history.id/count` 指向准备时的前缀，并保存该次停止说明的插入位置。发送与恢复解析原前缀，不将后续输入纳入旧请求；更新结果、调用计数和取消状态不再复制历史正文。消息与关联检查点仍按原边界同批提交。新结构不提供旧消息内嵌格式的迁移。

只读打开忽略但不截除末尾半行；显式恢复或取消时才检查并修复尾部。完整行损坏则报错，不跳过。写入结果不明后，该 session 停止派发并拒绝沿旧内存返回正文；关闭后重新打开，以磁盘记录判断事实。

恢复先处理已有终态、停止和到期，再检查原实现、provider 和当前执行权限。运行中确认撤权保存失败；恢复时条件不足或权限不明保持 blocked。条件修复后，可信宿主显式调用 `session.resume()`；GET、重新登录、重复提交都不解除 blocked。恢复不重置期限、次数或原输入，不复活失败或取消的处理。

演示入口以编译后的服务代码及锁文件计算 `implementationHashes.text`。自定义宿主按 channel 提供实现标识，并覆盖该 channel 的业务函数、共享运行代码和依赖产物；无关 channel 的变化不影响本 session。配置内容随 session 保存；未完成工作只能在原实现及 provider 仍可用时继续。已完成结果不再依赖旧模型凭证或旧业务实现，但每次读取仍检查当前权限。

`createSession` 对同 channel/sessionId 幂等；`openSession` 只打开既有 session，缺失时返回 `session-not-found`/404，不创建 Journal。创建/open 不替宿主恢复未完成工作，服务启动仍需显式 `recover()`。interactive session 可通过 `session.rebind({expectedHead, implementationHash})` 在初始或已收尾 turn 的安全点接受当前 channel 实现。重绑定需要当前 configure 授权，expectedHead 不匹配返回 409；有活动输入、排队输入、子任务或未终结调用时返回 `session-busy`/409。新 binding 会重置未来输入的默认配置并重新计算主 conversation 工具授权范围；旧输入、冻结 request、历史工具事实保持原 binding，读取仍按当前 read 授权。首版不迁移 workflow、generation 或 loop，也不借重绑定隐式恢复工作。Session view 的 `implementation` 字段报告绑定 hash、当前 channel hash 和 provider/tool 依赖可用性。

模型请求由 core 管理有限 attempt，协议每次只发送一次。attempt 写入完成后、实际发送前重新检查当前执行与材料权限；登记不证明已经发送。默认总期限 120 秒、单次请求最多 60 秒、最多 2 次 attempt；全局最多 4 个请求在途、64 个请求等待。原请求已登记但远端结果未知时，恢复可能重新请求并重复计费，不承诺远端恰好调用一次。

预算按协议转换后的 messages、工具 schema 及包装的 UTF-8 字节数除以 3 向上取整，加输出预留和安全余量检查。generation 默认余量为 1024 与上下文上限 5% 中的较大值，workflow 默认 1024；模型配置的 `context.headroomTokens` 可覆盖 channel 的余量，`context.keepRecentTokens` 缺省为可用输入预算的四分之一，并在装配时验证大于零且小于输入预算。这仍是启发式估值，未做 tokenizer 校正或缓存收益验证。

conversation 请求达到硬预算或收到 provider 的 context-overflow 时，会在原请求仍有剩余 attempt 和期限的条件下尝试一次阻塞压缩。摘要仅接收最老闭合前缀、无工具，使用相同模型及期限，独立最多两次 attempt。五节摘要通过结构、来源引用、完整替换块缩短和严格预算检查后，与替代请求及剩余额度同批采用。历史输入原文由程序从原日志保留，固定内容、当前输入、最近完整交互及近期原文不丢弃；无合法范围或摘要仍超限时明确失败，不递归摘要。取消先提交不采用迟到候选，候选保存后重启不重新采样。手动与提前压缩未实现。

已知 usage 更新原 attempt，重发另记 attempt；缺失字段保持未知，不填零。input/output 为总量，缓存和 reasoning 字段为其中明细，不额外加到总量。接纳、attempt 登记及终态保存原时间。运行 log 仅输出脱敏故障代码和归属；跨 session `/report` 未实现；session usage 聚合已按逐字段确认与缓存覆盖合同交付，见本页本轮记录。

输入原始 JSON 上限 64 KiB，HTTP 正文上限 128 KiB，单条持久批次上限 1 MiB，模型 SSE 响应上限 512 KiB。SSE 使用有界缓冲，慢观察者断开后重新读取快照；断连不会取消工作。HTTP 每 15 秒尝试发送注释心跳，心跳与业务事件串行重新认证并检查当前读取权；前次心跳未结束时跳过本次。空闲时失权也关流，心跳不写 JSONL，连接结束清理定时器。interactive 支持正文 delta，但 SSE 没有事件 ID 或逐条补发游标，重连通过快照和固定提交边界的历史分页补齐。

## 验证入口与证据边界

本节之后的带日期条目按当时接口记录验收，不代表当前用法。它们可能提及后来移除的 `roles` 或 `modelTools`；当前接口使用 `execute.configurations`、`configurationKey` 和单一有效 `tools` 集合。

`npm test` 先编译，再由 Node 内置 test runner 运行 `dist/test/*.test.js`；`npm run check` 只做类型检查。测试使用本地 fixture、临时真实文件与受控 HTTP，不需要真实模型凭证。修改共享行为时同时更新根 change 的三语言任务；仅 TypeScript 内部结构变更在本层记录影响和验证，不要求其他语言采用相同模块或日志编码。

按改动选择已有对抗性测试：Journal 的部分写入、损坏行和尾部修复见 [journal.test.ts](../test/journal.test.ts)；冻结历史见 [history.test.ts](../test/history.test.ts) 与 [context-persistence.test.ts](../test/context-persistence.test.ts)；压缩取消和候选恢复见 [compaction-recovery.test.ts](../test/compaction-recovery.test.ts)；SIGKILL 与恢复分别在各 channel 的 recovery 测试；完成后旧 context 继续调用和摘要失败归类见 [native-parity-audit.test.ts](../test/native-parity-audit.test.ts)。这些文件说明验证入口，不代表本轮重新运行。

文档和实现规格变更在 `typescript/` 执行 `openspec validate --specs --strict`，另检查 Markdown 本地链接和代码围栏。格式校验不代替上述运行时验证；真实 BYOK 手动联调与受控测试分别记录。

包边界用 `npm run test:package` 单独验证；它实际打包 tarball，在仓库外的临时消费者中执行 `npm install --omit=dev`，编译消费者公共类型并运行 generation、workflow/native tool、关闭重开与原 ID 去重 fixture，再显式安装 MCP 验证子路径。该测试需要 npm registry/cache 的包源，临时目录自动清理；它不连接真实模型或 MCP 服务。Docker 的最小演示构建在测试后 prune 开发依赖，再验证根 SDK 能加载；需要 MCP 的应用应显式安装 peer。

## 本地验证记录

2026-10-26：初始 `0.1.0` 的公共包边界收敛后，`npm test` **182/182**、`npm run check`、`npm run test:package` **1/1** 通过。包消费者验证服务只暴露五个操作、内部 runtime 与构造类不在根类型入口中、原选项及普通工具定义突变不替换已采用的定义。generation 和 workflow/native tool 在关闭重开后以原 ID 重试，只读取原结果，模型及工具调用次数不增加。默认无 MCP 和显式安装 MCP 两条路径均通过；本地 tarball 不构成正式发布。

2026-10-26：[core 职责拆分](../openspec/changes/archive/2026-10-26-separate-core-runtime-concerns/design.md#2026-10-26-执行证据)已实现并归档，提取内部持久记录类型、只读投影与唯一校验。提取前后 `npm test` 均为 182/182、0 失败，`npm run check` 通过，`npm run test:package` 1/1。损坏重放、冻结历史、工具配对、取消/成功、close/resume 与观察授权沿用既有对抗回归；独立源码审查与编译后 import 闭包确认没有运行分支变化或 core 反向依赖。共同 HTTP/SSE 与 SIGKILL 验证已通过，详见[根实现矩阵](../../docs/implementation-matrix.md)。未增加协议或真实外部服务联调。

2026-10-26：可选 MCP 子路径变更通过 `npm test` 182 项与独立 `npm run test:package` 1 项，均为 0 失败，`npm run check` 通过。包测试实际创建临时消费者、以 `--omit=dev` 安装 tarball：未装 MCP 时根 SDK 能执行 generation fixture、HTTP/协议可导入、公共类型可严格编译；MCP 子路径明确报告缺依赖，显式安装 peer 后运行与类型通过。运行时回归保留 schema 变化、取消不重发、safe/never 未知动作恢复及工具配对验证。未构建 Docker 镜像、未做真实 provider/MCP/IAM 联调。

2026-10-26：W-05 阻塞压缩全量回归通过 179 项测试。新增预算触发及等于预算边界、滚动摘要与输入原文、工具配对、overflow 共用机会、主请求剩余额度、摘要独立重试、无效引用和超限拒绝、撤权、原 deadline、取消与采用竞争、候选与在途恢复、采用批次部分写入的对抗性场景。均为通用 core fixture，未访问金融分支，也未将本地结果记为真实 BYOK 摘要验证。

2026-10-26：main 上的历史持久化修复通过 161 项测试。新增通用多轮长消息累积、关闭后冻结请求与排队输入隔离、消息与终态批次部分写入故障、历史与请求前缀改写拒绝的回归；原有 SIGKILL、取消与恢复测试继续通过。未引入领域应用或摘要压缩。

2026-10-24：Node.js 26.12.0 本地和 Node.js 24 Docker 构建均为 155 项测试通过、0 项失败，类型检查通过。测试覆盖 P0、P1、P2 交互 MVP 和 loop；测试使用真实临时文件、可控模型协议和本地 HTTP 服务，不把 mock 结果记为真实 BYOK 联调。测试数以下一次 `npm test` 输出为准。

| PRD | 已验证的边界 | 证据 |
|---|---|---|
| C-01、C-07、G-01 | 普通配置、无工具限制、输入名额、硬预算、正常结束与输出校验 | [core.test.ts](../test/core.test.ts) |
| C-02 | 两个主体隔离、当前授权、撤权失败、授权未知、读取与取消分开、列表过滤 | core 与 [HTTP 测试](../test/http.test.ts) |
| C-03 | 原 ID 去重、并发创建、完整写入但回执丢失后找回 | core 与 [journal 测试](../test/journal.test.ts) |
| C-04、G-03 | REST 状态码、SSE 快照、断连重连、凭证失效、GET 不执行 | HTTP 测试 |
| C-05、C-06 | SIGKILL 后恢复、原期限和请求、缺实现或旧 provider、恢复检查中取消、迟到结果 | core 测试 |
| C-08 | 累计 usage 更新、未知字段、原时间、不保存密钥、log 失败不重试 | core 与 [协议测试](../test/protocol.test.ts) |
| G-02 | 请求封装、Bearer/X-API-Key、UTF-8 SSE、结束标志、协议错误脱敏 | 协议测试与下述 BigModel 真实联调 |
| W-01、W-02 | 固定 workflow 的请求、调查、采用、报告；唯一输入、key 冲突、原配置和无主 conversation | [workflow.test.ts](../test/workflow.test.ts) 与 [workflow-mcp.test.ts](../test/workflow-mcp.test.ts) |
| W-03 | 程序阶段进度、HTTP/SSE 重连、内部正文不公开、未采用子结论不公开、缺旧实现读取进度 | [workflow-http.test.ts](../test/workflow-http.test.ts) 与 workflow 测试 |
| W-04 | 串行参数校验、工具权限、证据与回执、取消及迟到结果、次数和完整预算、附件边界 | workflow 测试与 [mcp.test.ts](../test/mcp.test.ts) |
| I-01、I-02 | 多 turn 锁定历史、FIFO、期限、失败/取消与 discarded 原子提交、指定取消竞争、partial 交接、固定边界分页、权限和慢连接 | [interactive.test.ts](../test/interactive.test.ts)、[interactive-http.test.ts](../test/interactive-http.test.ts)、[客户端验证](../test/interactive-client.test.ts) |
| I-01、I-02、C-05 | 正文流中及成功提交后的 SIGKILL；原 conversation、turn、requestRef、期限和次数，完成不重做、queued 仅纳入一次 | [interactive-recovery.test.ts](../test/interactive-recovery.test.ts) |
| W-04、C-05、C-06 | 工具派发后、证据保存后、阶段采用前后 SIGKILL；safe/never 分别恢复，原 callRef、turn 和期限保留，安全重发继续扣额度 | [workflow-recovery.test.ts](../test/workflow-recovery.test.ts) |

| L-01 至 L-05 | 固定节拍、长轮次跳过、时钟调整、每轮上下文与 usage 隔离、权限恢复、取消竞争、历史 SSE 重新认证；接纳/证据/终态附近 SIGKILL、半行和写入不明恢复 | [loop.test.ts](../test/loop.test.ts)、[loop-http.test.ts](../test/loop-http.test.ts)、[loop-recovery.test.ts](../test/loop-recovery.test.ts) |

JSONL 测试另覆盖部分写入、半行、完整损坏行、无效 UTF-8、提交失败和只读打开不修改磁盘。P0 Docker 启动检查已验证创建 session、缺凭证 blocked 及获准取消；P1 镜像曾以 UID 1000 在禁用网络的容器内完成纯程序 workflow；本次 P2 镜像在相同限制下完成两轮对话、验证 4 条持久消息并重新打开历史，容器随后自动删除。loop 镜像在禁用网络、非 root 的容器内完成首次输入与后续定时输入、整体停止及重开验证。未向外部模型发请求。

上述 TypeScript 历史记录中，P0、P1、P2 交互 MVP、loop 和 W-05 阻塞压缩均已完成技术验收并归档；任务与合并规格见对应归档 change 和 `openspec/specs/`。该记录不等同于三语言重新验收；当前交付进度以[实现矩阵](../../docs/implementation-matrix.md)为准。真实业务数据源、工具、输入输出及判定规则由独立应用确认和联调，不影响受控 fixture 对 core 机制的技术验收。

原验收记录中的 OpenSpec 6 项已合并规格严格校验通过；文档本地链接和代码围栏检查通过。格式检查不代替运行或业务验收。

P0 的关闭句柄、恢复竞争、SSE 重新认证与心跳回归继续通过。P1 测试还修正了短摘要丢失附件引用、工具超时后迟到权限检查写执行标记、JSONL 完成调用缺少配对历史，以及仅检查来源名称而漏查具体证据资源的边界。取消先提交仍按原停止原因收尾，成功先提交仍保留结果。

协议字段依据 [Chat Completions 官方参考](https://developers.openai.com/api/reference/resources/chat)，测试使用 [Node 内置 test runner](https://nodejs.org/api/test.html)。兼容协议不是所有 provider 行为一致的保证。

## BigModel 联调

2026-10-23 按用户指示，从本机 Grow 的 bigmodel provider 配置在进程内读取密钥，模型选择已配置的 `glm-5.3-flash`。请求仅包含合成的 `Reply with only OK.`，没有发送项目代码或业务材料。每种原始协议调用一次，输出上限 512，不带工具；三次均为 HTTP 200、正常结束并观察到正文。

| 协议 | 实际请求 URL | 认证与输出上限字段 | 结束与 usage |
|---|---|---|---|
| Chat Completions | https://open.bigmodel.cn/api/coding/paas/v4/chat/completions | Bearer；max_tokens | stop 和 [DONE]；input 17、output 56，其中 reasoning 51 |
| Messages | https://open.bigmodel.cn/api/anthropic/v1/messages | x-api-key、anthropic-version；max_tokens | end_turn 和 message_stop；input 17、output 62 |
| Responses | https://open.bigmodel.cn/api/v1/responses | Bearer；max_output_tokens、store=false | response.completed；input 17、output 57，其中 reasoning 53 |

三个响应的缓存读取均报告 0；未知字段不补零，reasoning 不另加到 output。Messages 与 Responses 不发送 [DONE]。以上是本次响应的观测值，不是吞吐、账单或全量协议兼容性评测。入口来自[官方快速开始](https://docs.bigmodel.cn/cn/coding-plan/quick-start)，完整路径及差异参见 [Messages 说明](https://docs.bigmodel.cn/cn/guide/develop/claude/introduction)和 [Responses 说明](https://docs.bigmodel.cn/cn/guide/develop/responses/introduction)。

另用实际 P0 core 和 Chat Completions 实现做了两次独立验证，每次严格校验结果为 OK。最新构建的这次保存 usage 为 input 66、output 40、cacheRead 64、reasoning 37，usageFinal=true；缓存读取已包含在 input 中。每次验证中，重复提交不发新请求；关闭服务再打开后，watch 取得 snapshot/result，各自仍只有一次模型请求。JSONL 未包含密钥，临时数据已清理。中断请求的恢复与取消竞争由本地故障测试验证，没有把保存结果的真实恢复冒充远端中断重试验证。

[手动脚本](../scripts/check-bigmodel.mjs) 从 BIGMODEL_API_KEY 环境变量读取凭证；不自行读取 Grow 配置，也不加入 npm test 或 Docker 构建。脚本先做三种原始协议探测，再测试 P0；`--service-only` 只测试 P0。运行前先在 `typescript/` 执行 `npm run build`，凭证由受控环境提供，输出仅含脱敏状态、结束标志和用量。P0 的 endpoint 使用 `outputLimitField: 'max_tokens'`；本次未验证默认 max_completion_tokens 在该 endpoint 上的行为。

Messages 和 Responses 此次仅验证入口与流式格式，没有新增产品协议、配置类型或重试层；C-09 仍按后续独立增量实施。模型额度依据[官方模型说明](https://docs.bigmodel.cn/cn/guide/models/vlm/glm-5.3-flash)配置，测试未触及上下文上限。

## 2026-10-26 调查 end 与公开事实验收

本次 `add-committed-tool-facts`、`add-workflow-end-tool` 的 TypeScript 实现通过 `npm test` 205/205、`npm run check` 和 `npm run test:package` 1/1。包、整体和共同 schema 保持初始 `0.1.0`。这是首次正式发布前的破坏性收敛：宿主需为 investigate 角色增加 `end` schema，改为读取 candidate/callRef；旧内部调查收尾记录不提供兼容解释或自动迁移。request、generation 与 interactive 保持各自原结果类型和行为。

[tool-facts-end.test.ts](../test/tool-facts-end.test.ts) 覆盖首响应 end 仅一次采样、冻结提示/schema、modelTools 自动保留 end、缺少/非法 schema、保留名、无效参数、混合/多个 end 的全批未执行回执、纯文本 stop、明确失败与未知外部结果、固定提交分页、完整页字节上限、参数/证据 UTF-8 引用读取、跨 request/调查与 boundary 拒绝、单工具来源隔离、授权等待期间关闭服务拒绝空页/正文、撤权、权限未知阻塞后显式恢复、取消时保留证据及父流程采纳前停止。调用已登记但结果因格式或大小不能持久保存时，事实保留具体 code 并表示 unknown，不声称已取得可信结果或成功。

end 的 evidence、配对回执、batch 清理、调查终态、父流程 candidate 五个提交边界分别用已提交日志前缀模拟重开。每次显式恢复均读取原候选，原模型采样次数保持一次；evidence 尚未配对时事实页为空。原有 [workflow-recovery.test.ts](../test/workflow-recovery.test.ts) 继续以真实子进程 SIGKILL 验证 native 工具执行登记、证据及父检查点边界，safe/never 的再次执行策略、身份、次数与原期限保持。

[workflow-mcp.test.ts](../test/workflow-mcp.test.ts) 在受控 HTTP MCP 服务上完成取证、end 和公开事实读取；MCP 调用一次，调查两次模型响应后直接交付父流程，下一次采样仅来自显式 request 的报告角色。[compaction.test.ts](../test/compaction.test.ts) 的调查压缩样例也使用 end，保留完成约束及工具预算。loop 的调查 fixtures 使用同一候选路径，原历史、调度和停止验证继续通过。

[package.test.ts](../test/package/package.test.ts) 使用真实 `npm pack` tarball，在源码目录外的临时 consumer 安装并运行。未安装 MCP 时完成 generation、native 取证、end、事实/值读取与重启，并检查公开声明；确认没有自动安装 MCP。显式安装 optional peer 后，另启动本地 HTTP MCP fixture，经 `solaris-agent/mcp` 完成一次取证、end 候选及重开只读验证，模型调用两次、MCP 动作一次。consumer 在自身依赖目录严格编译新结果与事实类型，临时包、数据和服务均清理。

跨语言相同模型脚本由根 [workflow-contract-cases.json](../../scripts/workflow-contract-cases.json) 驱动，TypeScript 适配器 [workflow-contract-runner.ts](../test/workflow-contract-runner.ts) 只使用公开 SDK。构建后在根运行 `python scripts/check-workflow-contract.py typescript`，10/10 个场景通过：直接 end、本机取证、明确工具失败、未知结果、参数纠正、混合批次、多个 end、文本停止、缺少 schema 和拒绝 end。适配器核对实际 schema/system 义务、候选 callRef、模型/工具次数、重开边界稳定与读取不采样；三语言比较由根验收记录汇总。本轮均为受控模型/native/MCP 测试，未新增真实模型 provider 或业务 MCP 联调记录。


## 2026-10-26 缺少 end 的有限纠正

[correct-missing-workflow-end](../../openspec/changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md) 的 TypeScript 实现以原调查循环与 Journal active commit 继续普通文本 stop；非空正文与固定 system 反馈、原请求消费同批提交，不增加纠正计数或新输入。模型/工具预算、原期限及每个冻结请求已有 attempt 与压缩事实均沿原机制处理。已有 missing-end-call 终态保持只读，成功 end 仍直接收尾。

[missing-end.test.ts](../test/missing-end.test.ts) 新增 22 个受控场景：取证前后文本纠正、复用证据、多次及空正文、最后模型名额、stop 夹工具、原结果/纠正历史/下一冻结请求三个重开边界、授权未知与撤权、取消和关闭期间的异步授权、调查提前到期、保存结果返回和采用两个授权位置的到期与拒绝/未知组合、已完成子调查到期后的父恢复、实际历史压缩、完整预算失败、loop 继承及旧终态不复活。重开测试使用真实已提交 JSONL 前缀，沿用现有故障注入方式，不将其记为新的 SIGKILL 验证。

本轮 `npm test` 227/227、`npm run check` 和 `npm run test:package` 1/1 通过；包消费者增加 native 工具成功后普通文本 stop、反馈及 end 场景，确认取证只执行一次，后续直接报告请求及重开结果保持原行为。共同 runner 从实际 payload 投影纠正历史，并接受原 channel limits，供根共同 fixture 比较；`python scripts/check-workflow-contract.py typescript` 15/15 场景通过。以上为受控模型、本地文件与真实 tarball 消费验证，未新增真实 provider 或业务 MCP 联调。


## 2026-10-27 Timeline 分支与历史索引

interactive/workflow 提供 `safePoints({branchId?,limit?,cursor?})` 和 `rewind({operationId,pointId,expectedHead:{branchId,head}})`。安全点保留原出生分支；页面与消息游标固定读取分支/head/物理上界。rewind 只创建等待输入的新分支，不调用模型或 workflow initial/advance；忙时先通过原取消入口完成本地收尾。workflow 新分支通过 `submit({requestId,branchId,continuation:true})` 从种子 checkpoint 继续，解析值、原事实 owner 与原终态不改，新期限和预算独立。

本地受控验证：`npm test` **242/242**，`npm run check` 通过。新增 timeline 测试覆盖两次分叉、冻结 A3/A4/B4 与原输入/游标、workflow 种子事实和 parse/initial 恰一次、CAS/授权等待/旧取消、外来点和完整行伪造安全点、部分行及完整行丢回执、摘要内分叉与再次压缩、notes 的 from/内部/to/count、兄弟分支复用 provider ID 和冷重建。

索引计数使用 8192 条原消息：追加分配少于 30 个序列节点，固定末页读取 4 条正文且访问少于 25 个索引节点；覆盖区间只有一条外部输入时，稀疏读取只访问该正文。64 次空分叉不分配消息块，固定空页不读取正文；重开取得相同 current 与安全点。这些是消息索引的计数，不是整 session 提交或冷启动性能保证。Journal 整 Map 候选与全量校验仍是 D-J01。

`npm run test:package` 在源码目录之外实际安装 npm pack 产物和独立 TypeScript/Node types；不安装 MCP 时核心执行和严格消费者类型通过，显式安装 MCP 后集成通过。消费者同时执行 workflow rewind/continuation、继承原事实、新请求计量与旧回执幂等；包版本仍为 0.1.0。

共同真实 HTTP/SSE 与本地假 provider 的驱动入口为 `dist/test/timeline-contract-server.js`，由根 `scripts/check-timeline-contract.py` 执行，跨语言结果以根验收记录为准。受控故障不代表真实 provider/MCP 或主机断电验收。既有旧线性日志卷应离线保留；本版本不静默迁移或继续旧卷。


### Timeline 根任务证据映射

| 根任务 | 已执行的 TypeScript 证据 |
|---|---|
| 2.1 不可变路径与原子 rewind | `immutable branches retain original inputs...` 比较 A3/A4/B4、冻结分支、二次分叉、旧游标/输入与重开；`CAS checks branch identity...` 在同一 head 上竞争两次切换。原生 change `implement-timeline-branches` strict 通过。 |
| 2.2 分支接纳、续行及 HTTP/观察 | `workflow publishes a parent checkpoint...` 验证父保存后安全点、忙时拒绝、新 parsed/initial 各一次、原事实 owner 和新 submission；`old input, SSE and duplicate admission...` 固定旧输入 head；`real HTTP opens a base-authorized handle...` 验证 SDK handle 定位与 messages/rewinds 路由不先按 current 授权，旧 input/head/SSE/重试可读而 suffix/current 仍拒绝；共同 HTTP adapter fixture 已提供，根驱动结果由根记录。 |
| 2.3 失败/恢复 | `rewind authorization is revalidated...`、`CAS checks...` 覆盖授权等待与取消/CAS；两个 `rewind ... write` 覆盖半行与完整行丢回执且不发布 candidate；`cancelled non-cooperative tool callback...` 在切换后释放旧工具 Promise，确认 A/B 都不新增提交；`foreign safe points...` 与 `cold rewind batches...` 拒绝外来点、伪造安全点和控制字段损坏。 |
| 2.4 回归/分发 | `npm test` 242/242、`npm run check`；`npm run test:package` 1/1 实际源码外 npm tarball 安装，独立严格消费者 tsc、无 MCP 默认依赖及按需 MCP 通过；消费者实测 workflow rewind/continuation 与原事实。 |
| 2.5 原始范围与摘要 | `forking inside an older summary range...` 覆盖截点未来摘要排除、B 再次滚动压缩、输入恰一次、原 frozen payload 和重开；同一 history.ref 的 source/replacement 产生不同 payload，消息 root 不替换历史前驱。`summary source uses original gaps...` 覆盖 notes 四边界与 A4/B4 相同 provider ID 的原 callRef；既有 compaction/recovery 测试覆盖工具组与采用边界故障。 |
| 2.6 / 5.5 索引与 oracle | 8192 消息的 `shared message chunks...` 以访问/正文/分配计数验证共享末块、固定末页与稀疏输入。`empty fork depth...` 验证 64 个空分叉无消息块分配、固定页无正文访问且重开等价。第一项分支测试另从原始 JSONL parent 路径独立展开并直接读取原 message key，作为索引公开历史的 oracle。 |

上述计数没有测量宿主授权等待或总写入时间，也没有宣称全量 Journal 校验已经消失。无消息提交的 root 共享由正常 request/attempt/usage 与采用提交及 frozen payload 回归覆盖；没有另做大规模控制提交的端到端墙钟基准。实际输出很大或外部输入/权限来源很多时，成本仍随必要内容增长。


`openSession` 只完成 session 主体与锁定基础来源/model 的读取授权，具体资源在 `view`、`findInput`、`messages`、facts 等实际固定范围中重查。HTTP messages 和 rewinds 不先读取 current view；首次 rewind 的 201/同参重试的 200 直接读取回执的 `created` 字段（与 Rust 同形），journal 只保存持久选择事实，不存调用范围的 created。


## 2026-10-27 Journal 候选与校验

D-J01 的实际改动、反向约束边界与计数/独立墙钟命令见 [Journal 验证记录](journal-candidate-validation.md)。热候选、timeline 索引和 validation plan 共享现有 RecordTree；cold 仍逐行完整校验。原生回归 **249/249**、类型检查、真实 tarball 源码外消费者 **1/1** 与 native change/current spec strict 通过。新增逐批合法/损坏差分、旧快照、校验失败与完整行丢回执、派生分组移出/移回，原 Promise/授权/取消/迟到回调与半行恢复测试继续通过。共同 runners 由 npm build 产生，根验收和归档由父任务统一记录。

64 轮/321 批/386 记录 fixture：旧 attempt 更新 3 个 unit、16 次读取、3 项分类记录、0 正文，正常 result/terminal 更新只检查实际反向闭包；完整 validator 单次仍展开约 2.86 万条记录。具体墙钟和分配不能由这些计数替代，详见专页。没有新的 provider/MCP/IAM 或断电联调结论。


## 2026-10-27 D-J02 head 出生版本核对

新增 [frozen-head.test.ts](../test/frozen-head.test.ts) 使用真实 Journal、压缩日志及确定性 UUID 碰撞，核对旧 head 重用在热/冷路径均拒绝，旧快照/请求、失败候选、新 head 后续提交与 rewind 保持一致。相关测试 **53/53**、完整 `npm test` **251/251**、`npm run check` 通过，运行时和 0.1.0 包版本未变。本轮不重新执行未变包的消费者测试，也不宣称已解决所有冻结引用债务；节点身份的具体证据和范围见 [timeline 说明](timeline-branches.md)。

## 2026-10-27 Provider/model 与逐字段 usage 验证

按依赖先完成[模型身份增量](../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)，身份阶段 `npm test` 253/253、`npm run check` 通过；然后完成[统计增量](../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。最终受控回归 `npm test` 270/270、`npm run check`、本语言 `openspec validate --all --strict` 3/3 与 `git diff --check -- typescript` 通过。版本保持首次正式发布前 0.1.0。

[model-usage.test.ts](../test/model-usage.test.ts) 的 15 项覆盖同 provider/跨 provider 同 wire、含斜线模型 key、裸名/大小写/编码错误、重复目录、所选 key 撤权、wire 映射漂移阻塞恢复；另验证临时更正、逐字段最终与重复声明、冲突整次拒绝、最终输入后断流、无值确认、未知/零、最终子项关系、安全整数及公开 503。HTTP 覆盖相同 SDK 数值、显式 null、未知 query/缺 requestId 的 400、范围 404。完整及增量候选都拒绝身份/attempt 引用缺失与旧观测删除。

固定快照测试在授权 await 期间提交更晚计量，旧响应保留旧值与 commitSeq，下一次查询见新值；交付前撤权、session 关闭都拒绝旧结果。基础 read 的 sources 为空且没有 model，来源/model 读取被拒绝时仍能 openSession 取数字，view 继续拒绝正文。缺旧目录/实现/凭证仍可只读，半行尾部不截除。loop 测试统计两轮同名 `conversation:scan` 并按 requestId 隔离，缓存覆盖按共同样本计算；compaction 测试验证摘要在原输入/turn 的用途分组，父范围没有重复相加。rewind 测试保留原分支真实调用，冷重建后总量与 scope 不变。

Journal 候选测试额外核对失败校验及整行写完丢回执都不发布 usage 索引；新进程冷打开恢复磁盘已提交的一次事实。现有部分写入、恢复、SIGKILL、deadline、attempt 登记期间撤权及关闭竞争仍在上述完整回归中通过。热 attempt 更新继续通过 D-J01 的局部闭包与旧 root 保持断言。

`npm run test:package` 1/1 通过：在源码树之外从实际 npm tarball 安装，`--omit=dev` 后 MCP 包不存在，根 ESM、严格消费者声明、wire 映射与 Session.usage 实际执行通过；随后显式安装 MCP peer，运行本地受控 HTTP MCP 工具、end/事实、重启、rewind/continuation 和子路径类型消费。消费者和 tarball 临时目录由测试清理，没有用源码路径或 workspace 导入代替分发产物。

这些是本地受控验证；本次没有真实 provider 或远端 MCP 联调，没有修改或迁移用户旧卷，也没有执行跨 session report、计费或 KV 显存测量。共同 fixture 与独立交叉审查由根验收单独记账后统一归档。

根[共同计量脚本](../../scripts/check-model-usage-contract.py)的 TypeScript 分支 23/23 case 通过，runner 为 [model-usage-contract-runner.ts](../test/model-usage-contract-runner.ts)：公共 workflow/SDK/HTTP、同 wire 多 key、逐字段更新与非法事件、UTF-8 排序、去掉旧目录的冷开、范围错误和查询前后日志字节一致均按共同数据比较；跨语言最终结果与归档由根验收维护。Rust 代理独立审查了 TypeScript 的索引发布、冻结映射、逐字段校验和范围/基础权限边界，未发现阻断，并实际执行 15 项 model-usage 专项全部通过。

隔离工作树复验：从干净基线仅重建本轮 provider/model 与 usage 改动，排除另一项 delegation 工作后，`npm test` 270/270、`npm run check`、实际 tarball `npm run test:package` 1/1、native OpenSpec strict 3/3、共同计量 23/23、workflow 15/15 和 timeline HTTP 四组再次通过。对抗核对确认物理 attempt 索引仍随原 Journal 批次发布，冻结请求保留原 key/wire 映射，范围与基础读取授权不依赖 delegation。

## 2026-10-27 委派与计量合并验收

合并保留 provider/model、逐字段 finalFields、基础数值读取授权及 Journal 物理 attempt 索引的最终实现，并加入受监督 child、IDLE 观测和 ask/send。完整 `npm test` **284/284**、`npm run check`、native OpenSpec strict **1/1**、`git diff --check` 通过；旧共同计量 **23/23**、workflow **15/15**、timeline HTTP **4 组**继续通过。

[delegation.test.ts](../test/delegation.test.ts) 的 14 项同时验证双模式并行与停止/恢复边界。交互反例让父/子/ask 真实报告已确认 token：同 wire 的两个目录 key 分组保持独立，外部输入包含所有实际调用，workflow 根调查包含后代及 child 发起的 ask，内部 child key/CID 不成为统计别名。重开、后续输入和 rewind 新分支执行保留原物理调用；缺当前目录时以基础 read 冷开可读，撤权拒绝交付。

共同 [delegation runner](../test/delegation-contract-runner.ts) 的 TypeScript 双模式输出按新增 usage 合同通过：worker 为两次 child 和一次 ask，ask 单列 10 token，缓存共同样本命中率 2/7、覆盖率均为 1；输入/session/根调查投影一致。关闭后移除全部当前 channel/provider 冷开，完整统计与原快照相等，查询前后 JSONL 字节不变，凭证和协议回调均不执行。跨语言整体结果由根验收记录。

最终 `npm run test:package` **1/1** 通过：实际 npm tarball 在源码树之外默认不安装 MCP，严格消费者类型与核心执行通过，并通过公开包入口复跑 workflow/interactive 委派及完整 usage 合同；随后显式安装 MCP 并验证本地受控 HTTP 工具、事实和子路径声明。以上均为本地受控验证，未新增真实 provider 或远端 MCP 联调。

## 委派权限与恢复复审（2026-10-27）

根 `harden-conversation-delegation` 审查先复现四个失败：创建 material 丢失来源、send 在异步来源检查撤权后仍接纳、ask 的回答被目标后来新增证据拒绝、受限子项向父级汇报时被要求读取父级历史。现沿 conversation 保存不可变 materialSources，从原历史最近闭合批次提取来源；ask 的 payload/source 同步冻结，创建、投递和问答冻结之前重验工具授权。模型采用时的逐来源授权保留 selected model。observe/cancel 使用归属与工具权限，协调及 end 使用原 turn 期限。

`test/delegation-audit.test.ts` 12 项覆盖上述问题、监听登记前后完成、出生上限在授权放宽后的恢复、材料来源冷重开及撤权、父取消优先于已保存子结果、真实兄弟/上轮 submission ID 的控制拒绝，以及父子不同模型时未读历史的权限隔离。已有 delegation 回归继续验证单模型/工具许可、局部取消、迟到非合作工具、ask 已保存结果恢复和递归限额。原 nested ask 用例改为先创建受限 child 再取得私有证据，以继续验证转述来源而不先触发新的创建拒绝。

最终 `npm test` **296/296**；`npm run test:package` **1/1** 实际源码外 tarball 消费通过，包括默认无 MCP、显式 MCP 和委派/usage 公开入口。根共同 runner 结果另见实现矩阵。以上为受控时序、权限回调及本地包消费，不代表真实 provider 或远端 IAM 联调；包及 schema 保持首次正式发布前 **0.1.0**。
