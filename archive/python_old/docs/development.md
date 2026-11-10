# Python 开发与验证

Python SDK 的运行前提与模块职责见[架构](architecture.md)。修改功能前先读[根共享规格](../../openspec/specs/)和 [Python 实现规格](../openspec/specs/native-runtime/spec.md)，再查相应源码与失败路径测试。共享 change 在根维护，不能用 Python 局部验证替代其他语言验收。

## 安装与运行

从 `python/` 执行，要求 Python 3.11+：

```sh
python -m venv .venv
.venv/bin/python -m pip install -e '.[test]'
.venv/bin/python -m pytest -q tests
.venv/bin/python examples/generation.py
```

默认运行依赖仅 `aiohttp` 和 `jsonschema`，测试 extra 为 pytest。`uv.lock` 保存可选依赖解析；使用 uv 时运行 `uv sync --locked --extra test`。MCP 需要额外安装与测试：

```sh
.venv/bin/python -m pip install -e '.[test,mcp]'
.venv/bin/python -m pytest -q tests/test_mcp.py
```

也可用 `uv sync --locked --extra test --extra mcp`。未安装 MCP 时该测试模块会 skip，因此“默认测试通过”不等于 MCP 已验证。

独立 wheel consumer 验证会构建 wheel、在临时干净虚拟环境中非 editable 安装，并从源码目录之外运行 generation 重开去重、workflow 和 native tool 流程：

```sh
python -m pip install build
python scripts/check-package.py
```

默认不安装 MCP；额外运行 `python scripts/check-package.py --mcp` 会安装 MCP extra 并检查其公开导入，无需连接远端 MCP 服务。

[generation 示例](../examples/generation.py) 完整演示无网络模型注入、临时数据卷、session 提交和关闭。自定义模型对象实现 `async def stream(self, request)`，逐项 yield `delta`、`usage` 或最终 `result` 事件；模型对象不保存业务状态，也不安排重试。

## SDK 接线与生命周期

定义 generation 时使用 Python callable；模型配置与共享协议保持原字段名：

```python
from solaris_agent import define_generation_channel

channel = define_generation_channel(
    name="text",
    version="1",
    generate={
        "model": "primary/configured-model",
        "instructions": "根据提供的材料回答。",
        "sampling": {"maxOutputTokens": 256},
    },
    read_output=lambda text, parsed: {"text": text},
)
```

按业务要求在 `read_output(text, parsed)` 中校验结果；示例的返回仅展示接线。默认输入为非空字符串，自定义 JSON 输入通过 `parse_input` 接纳，generation 再用 `render_input` 转成模型文本。同步回调不做外部 I/O。

`await create_agent_server(...)` 接收 `data_dir`、`channels`、`providers`、按 channel 命名的 `implementation_hashes`、`authorize`、`resolve_credential`，可注入 `protocol` 和 `registered_tools`。全局单个 `implementation_hash` 参数已移除；实现 hash 映射须覆盖当前装配的每个 channel。此 0.1.0 初始版本内的参数变化是明确的破坏性更新，不提供旧参数兼容入口。`registered_tools` 是 server 可用的用户工具表；MCP 工具由可选适配器转换成普通 Tool 后注册。`channel.tools` 定义该 channel 的工具上限，省略时为空集合；配置中的 `tools` 只能从此上限及已注册工具中选择。interactive `conversation` 或 workflow/loop `configurations` 省略 `tools` 时继承 channel 上限，显式列表（包括 `[]`）则取交集；配置输入的 `tools` 只能进一步收紧。直接 `request()` 不创建 conversation，也不携带工具。宿主认证后生成包含 `namespace`、`id`、`scope` 的 principal，再传入 SDK。`authorize(access)` 返回 `True`、`False` 或 `"unknown"`；异常和无法确定的检查按授权未知处理。凭证函数 `resolve_credential(owner, ref)` 在调用时提供当前密钥，不将密钥放入 endpoint JSON。

完成装配后，普通调用形态如下：

```python
from uuid import uuid4

session = await core.create_session(
    channel="text", session_id=str(uuid4()), principal=principal,
)
receipt = await session.submit(request_id="q1", content="说明这段材料")
result = await receipt.wait()

activity = await session.activity()
async for event in session.watch(conversation_id=activity["conversations"][0]["conversationId"]):
    consume(event)

async for event in session.watch(request_id="q1"):
    consume(event)
```

`session_id` 为标准小写 UUID；`request_id` 在 session 内唯一。HTTP 仍发送 `sessionId`、`requestId`、`turnId` 等共享字段，不把 SDK 方法拼写直接转换成 wire schema。原 ID 重试查询原输入，不采用新正文；各 channel 的输入次数及排队规则见共同规格。

`session.activity(conversation_id=None)` 从 Journal 当前 timeline 分支生成 `{sessionId, commitSeq, conversations, requests}`；`session.watch()` 或 `session.watch(conversation_id=...)` 以 `snapshot` 和完整 `activity` 投影观察 session，`session.watch(request_id=...)` 保持输入观察。两个 scope 不能同时指定。HTTP 提供 `/activity` 与 `/events`，可用 `conversationId` 收窄；查询、观察与重连不恢复执行。loop activity 仅包含正在执行的轮次；两轮之间保留最近完成轮，首轮开始前为空。模型 request 状态为 `pending/running/completed/failed/cancelled/unknown`，压缩替换时按实际 request 归属投影状态。工具 SSE 事件只提供身份、状态、已保存时间和原始参数字符串的 SHA-256；`startedAt` 是首次派发 attempt 的持久时间，重试不改写；`endedAt` 使用终止时间。旧记录和未派发调用无相应时间事实时为 `null`，工具 `isError=true` 映射为 `failed`；事件不携带参数/结果正文。`find_input(request_id).progress` 返回已提交进度，输入完成后仍保留最后值。

Chat Completions 的 `reasoning_content` 会作为 `reasoning` block 流出；普通 `content` 为 `text` block。观察 delta 的 `delta` 包含 `requestRef`、`attempt`、`kind`、`blockIndex`、`text`、`sequence`，外层提供 session、conversation 和 turn 身份。初始 `snapshot` / `activity` 可包含当前输入或会话范围的 `partials`，它们只在内存中，不是已接纳响应。正文与推理合计最多 1 MiB；失败、重试和停止后的预览会清除。普通自定义协议只需返回 `text`，SDK 会保存为 text block；其他 provider 私有 reasoning 元数据不会被猜作正文。

`await session.response(request_ref)` 和 `GET /channels/:channel/sessions/:sid/responses/:requestRef` 返回完整已接纳结果 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`。结果未接纳时返回 `response-not-found`，预览不会从此资源读取。历史结果读取会重检原 input/binding/source 对应的当前 read 授权；rewind 后仍使用原 request 历史，不派发新请求。

`await session.context(request_ref)` 与 `GET /channels/:channel/sessions/:sid/context?requestRef=...` 返回该冻结 request 的上下文预算，即使模型结果仍在运行也可读取。预算使用 request 保存的 `estimatedInputTokens`、payload 的 `maxOutputTokens`、原 input binding 的模型窗口与 headroom；estimate 是序列化 wire 输入的 UTF-8 大小估值，不等于 `session.usage()` 的 provider usage。余量按窗口减 estimate、输出预留和 headroom 计算并截为非负；未知计算项使余量为 `null`。未冻结的排队 input 不会生成预算，未知 ref 为 `request-not-found`，HTTP 缺失/重复/空 query 为 `invalid-context-scope`。

`data_dir` 是一个服务进程独占的可写卷。SDK 规范化目录后，在打开任何 session Journal 前持有 `.solaris-agent.lock` 生命周期锁；本机另一进程已持有时，`create_agent_server()` 返回 `ServiceError("volume-already-open", 409)`，details 为 `{"constraint": "storage-owner"}`。正常关闭完成后释放锁；进程强退时由操作系统回收，锁文件保留。该文件锁不提供跨主机/NFS 分布式协调。

`create_session()` 首次持久化初始化后返回新 session；相同 ID 重试返回已有对象，不覆盖 metadata 或自动恢复执行。`open_session()` 按指定权限打开已存在 session，不隐式新建 Journal、修复尾部或恢复；不存在时为 `session-not-found`。宿主在启动后显式调用 `await core.recover()`，按扫描时固定的原对象恢复；它不会把已删除旧对象的 ID 重新绑定到同 ID 新对象。缺少旧实现或授权未知时保留 blocked；条件修复后用 `await session.resume()` 显式恢复，GET 和重新观察不接管执行。

首次创建可以传普通业务 metadata：`await core.create_session(channel="chat", session_id=sid, principal=principal, metadata={"businessId": "case-17"})`。它是 JSON object，和 session 初始化同批保存；相同 ID 的重试仍返回首次值。省略 metadata 时，`session.view()` 和 `core.list_sessions(...)` 不含该字段；提供时，两种视图都返回副本。业务 ID 不作唯一键。HTTP 在 `PUT /channels/:channel/sessions/:sessionId` 的 JSON body 中接受 `metadata`，session collection GET 会列出获准读取的公开视图。

静止 session 可通过 `await core.delete_session(channel="chat", session_id=sid, principal=principal)` 删除，HTTP 对应 `DELETE /channels/:channel/sessions/:sessionId`，成功返回空的 204。删除要求当前 `delete` 权限，并拒绝仍有非终态输入、排队、在途调用/子工作或等待中的 loop 调度的 session，返回 `session-busy`/409；它不会隐式停止工作。未启动或已明确停止并收尾的 loop 可删除。删除后旧句柄失效，同 ID 的显式 create 创建新对象；清理失败时旧对象仍不再出现在 list/open/recover 中。

实现 hash 按 channel 提供，变化其他 channel 的 hash 不影响当前 session。interactive session 可在初始状态或 turn 收尾后显式重绑：

```python
view = await session.view()
view = await session.rebind(
    expected_head=view["branch"],
    implementation_hash=implementation_hashes["chat"],
)
```

HTTP 调用 `POST /channels/chat/sessions/{sessionId}/rebind`，JSON 为 `{"expectedHead":{"branchId":"...","head":"..."},"implementationHash":"..."}`。重绑要求当前 configure 授权、匹配目标 hash 和原分支头，并且没有活动/排队工作；workflow、generation、loop 返回 `unsupported-capability`。它追加当前部署配置和 hash 的绑定快照，重置新输入的默认 configuration 选择，不改 `init`、旧 input、历史 request 或工具事实。之后 open/view 仍不恢复执行，恢复必须由宿主显式调用。

`hash_artifacts()` 可为部署源、应用回调和锁文件计算实现摘要；生产部署需覆盖该 channel 执行实际依赖的代码，不能用演示常量代替。

`await session.cancel()` 是业务取消；interactive 可传 `turn_id` 取消指定 turn。`await session.close()` 停止本地执行与观察，保留恢复检查点；`await core.close()` 关闭 server 并等待全部本地清理，旧 server 句柄失效。宿主用 `try/finally` 确保关闭。`watch()` 的消费者提前退出时应关闭异步生成器，可用 `contextlib.aclosing`；取消观察任务只结束观察。

默认 `ChatCompletions` 连接池由 core 创建并在关闭时释放。显式传入 `protocol=...` 时，宿主拥有该对象；若注入 `ChatCompletions()`，先 `await core.close()` 停止消费，再由宿主 `await protocol.close()`。直接使用其 `stream()` 的调用方同样先结束或取消消费再关闭客户端。协议关闭幂等且关闭后不能重开；它复用传输连接，每请求单独携带当前凭证，不保存模型 cookie。

workflow / loop 的 `advance(checkpoint, context)` 调用 `context.request()` 或 `context.investigate()`；收到 `status="working"` 时退出，运行时处理调用后重新进入原检查点，拿到完成结果后再 `save()` 或 `finish()`。`initial`、`progress` 与 `read_output` 是同步部署函数。`context.deadline_at`、loop 的 `context.scheduled_at` 与停止 `context.signal` 为 Python 参数形式；稳定 key、额度和采用条件仍由共同规格定义。

每个被 `investigate()` 使用的 configuration 必须配置 `end` object schema。SDK 会按原场景注入 `end` 工具和必须单独调用它的 system 约束；不需要在用户工具列表中登记 end。例如：

```python
analyst = {
    "model": "primary/configured-model",
    "instructions": "调查材料并提交候选。",
    "sampling": {"maxOutputTokens": 512},
    "tools": ["lookup"],
    "end": {
        "type": "object",
        "properties": {"report": {"type": "string"}},
        "required": ["report"],
        "additionalProperties": False,
    },
}

async def advance(checkpoint, context):
    result = await context.investigate("analysis", "analyst", context.input)
    if result["status"] != "completed":
        return
    page = await context.tool_facts(result["ref"])
    facts = list(page["items"])
    while page.get("cursor"):
        page = await context.tool_facts(result["ref"], cursor=page["cursor"])
        facts.extend(page["items"])
    if not any(f["name"] == "lookup" and f["outcome"] == "succeeded" for f in facts):
        raise ValueError("missing required evidence")
    candidate = result["candidate"]
    if "value" in candidate:
        value = candidate["value"]
    else:
        import json
        offset, parts = 0, []
        while True:
            part = await context.read_tool_value(
                result["ref"], result["callRef"], "evidence", offset=offset,
            )
            parts.append(part["text"])
            offset = part["nextOffset"]
            if part["done"]:
                break
        value = json.loads("".join(parts))
    await context.finish(value["report"])
```

上例的 `lookup` 是宿主通过 `define_tool(..., execute=...)` 注册的本机工具；换成 `define_mcp_tool` 时事实语义不变。业务需要更严格的材料检查时，检查实际工具身份、验证参数、`isError`、调用所属调查以及业务候选。模型自述不证明工具已执行。失败、取消或外部结果未知的事实不能计作成功。调查以普通文本正常停止且没有工具调用时，SDK 保存原结果，追加非空 assistant 正文和固定 system 反馈，要求沿现有证据独立调用 end，然后继续原循环。反馈不是新 submission 或用户授权；模型、工具、期限及压缩额度保持原值。无效 end 参数及非独占批次同样在原预算内纠正；持续遗漏 end 最终按原模型调用上限、期限或上下文预算结束。`stop=stop` 同时携带工具调用仍报 `invalid-output`。

调查完成结果只暴露候选；最终业务结果仍由 `finish()` 提交字符串并经过 channel 的 `read_output`。`request()` 不启用工具循环，仍返回 `text`。终态重启后的宿主只读操作用 workflow/loop 的 `session.tool_facts(ref, request_id="原 ID", until_commit=...)` 和 `session.read_tool_value(...)`，或 interactive 的 `conversation_id` scope，无需 resume；引用必须属于原 input、turn 和 conversation。

## HTTP 与容器

[http_server 参考](../examples/http_server.py) 的 `create_http_app` 是包外参考交付层（非 SDK 合同，使用方可复制修改）；[server 示例](../examples/server.py) 用它装配 `aiohttp.web.AppRunner` / `TCPSite`，由 `asyncio.run(main())` 拥有事件循环，启动后 recover，收到退出信号时关闭 HTTP 与 core。

| 环境变量 | 示例用途 |
|---|---|
| `SOLARIS_API_TOKEN` | 至少 24 字符的服务 Bearer token |
| `SOLARIS_ENDPOINT` / `SOLARIS_MODEL` | Chat Completions API 根地址和模型 ID；适配器追加 `/chat/completions` |
| `SOLARIS_LLM_KEY` | 当前 BYOK 模型密钥 |
| `SOLARIS_CONTEXT_TOKENS` / `SOLARIS_MAX_OUTPUT_TOKENS` | 模型上下文和输出上限 |
| `SOLARIS_DATA_DIR` | 数据目录，默认 `data`；容器为 `/app/data` |
| `HOST` / `PORT` | 默认 `0.0.0.0` / `3000` |

由部署环境提供这些变量，再运行 `.venv/bin/python examples/server.py`。示例认证把 token 映射到固定主体 `local/demo-user/demo`，只用于演示；接入方自行装配真实认证与当前授权。

从 `python/` 构建：

```sh
docker build -t solaris-agent-python .
docker run --rm --env-file .env -p 127.0.0.1:3000:3000 \
  --mount type=volume,src=solaris-python-data,dst=/app/data solaris-agent-python
```

[Dockerfile](../Dockerfile) 使用 Python 3.13 slim、非 root 用户，只安装默认包，启动 server 示例；构建过程不运行 pytest。一个可写数据卷只分配给一个进程；SDK 用 `.solaris-agent.lock` OS 锁阻止同一主机的另一个 Python server 同时取得该卷。锁不提供跨主机/NFS 分布式协调，也不承诺与其他语言共用卷。无缓冲日志和断电保证的区别见[架构](architecture.md#异步文件操作与日志发布)。

## 失败路径验证

测试主体使用 pytest、`unittest.IsolatedAsyncioTestCase`、真实临时文件、可控事件等待和本地 HTTP。开发时先运行与变更相关的文件，功能交付再完成 AGENTS 指定的 Python 入口和根 change 中本语言的验收项。

| 边界 | 证据入口 |
|---|---|
| dataclass 配置、支持项和工具投影 | [test_audit_definition.py](../tests/test_audit_definition.py) |
| 门控慢文件、同 session 顺序/去重、重复取消、关闭接管、迟到写、工厂卷所有权与大附件配对 | [test_async_storage.py](../tests/test_async_storage.py) |
| 跨进程卷锁、路径别名、异常退出、修尾及 owner 清理错误 | [test_storage_ownership.py](../tests/test_storage_ownership.py) |
| JSONL 半行、批次、写失败及优化模式不变量 | [test_journal.py](../tests/test_journal.py)、[test_optimized_replay_audit.py](../tests/test_optimized_replay_audit.py) |
| 接纳/结果/大附件及工具消息确认后未 close 即真实 SIGKILL，重开保留原事实 | [test_process_durability.py](../tests/test_process_durability.py) |
| 四类 channel 基础流程、原 ID、关闭重开、取消和授权 | [test_runtime.py](../tests/test_runtime.py)、[test_boundaries.py](../tests/test_boundaries.py) |
| 挂起授权、epoch、过期恢复、loop 节拍及并发 workflow 调用 | [test_runtime_audit.py](../tests/test_runtime_audit.py)、[test_lifecycle_audit.py](../tests/test_lifecycle_audit.py)、[test_workflow_audit.py](../tests/test_workflow_audit.py) |
| 读取快照、提交消息及慢读取授权 | [test_read_snapshot.py](../tests/test_read_snapshot.py)、[test_events_audit.py](../tests/test_events_audit.py) |
| 冻结历史、闭合工具前缀、摘要在途/候选恢复与迟到取消 | [test_history_audit.py](../tests/test_history_audit.py)、[test_compaction_recovery.py](../tests/test_compaction_recovery.py) |
| session metadata、删除、旧句柄及 recover 固定原对象快照；同 ID 重建后旧 recover 不得越过新对象 close | [test_session_metadata_delete.py](../tests/test_session_metadata_delete.py) |
| HTTP 状态、SSE 认证、断连、路径及请求解析 | [test_http.py](../tests/test_http.py)、[test_http_audit.py](../tests/test_http_audit.py) |
| 模型 SSE 与 usage；可选 MCP schema、连接和凭证 | [test_protocol.py](../tests/test_protocol.py)、[test_mcp.py](../tests/test_mcp.py) |
| end 结构化候选、工具事实、分页及独立当前读取权；四个提交边界和真实 SIGKILL 恢复；本机/受控 MCP | [test_tool_facts_end.py](../tests/test_tool_facts_end.py) |
| 模型连接复用、BYOK/cookie 隔离、失败/取消释放、关闭所有权和清理失败 | [test_protocol_lifecycle.py](../tests/test_protocol_lifecycle.py) |

新增失败场景时主动控制挂起点，验证取消、关闭或新提交先赢后旧调用如何退出；同时检查日志事实和外部调用次数，不仅断言返回错误。模型响应已保存后恢复不能重新采样，证据已保存后不能为生成模型文本再次执行工具。

文档及规格修改可从 `python/` 执行 `openspec validate --all --strict --no-interactive`，并检查本地 Markdown 链接；根共享规格从仓库根校验。文档校验不代替运行测试。

2026-10-26 的[原生审查记录](../../docs/native-sdk-audit.md)记录此前 Python 76 项受控测试通过；日志和连接生命周期修复后全量 91 项通过；后续异步存储验证另见最新记录，详见[验证记录](validation.md)。当前 Python 真实 BYOK、真实 IAM 与容器运行验收没有完成；MCP 测试使用可控客户端，不是远端联调。后续记录按实际执行时间、命令和受控/真实边界更新[实施矩阵](../../docs/implementation-matrix.md)，不改写历史 TypeScript 验收记录。

## 配置委派

在 `define_workflow_channel`、`define_interactive_channel` 或 `define_loop_channel` 上配置 `delegation`；未配置时不提供系统委派工具。目标使用普通 configuration 数据且必须提供 `end` object schema，interactive 主 conversation 仍以正文完成：

```python
channel = define_interactive_channel(
    name="assistant", version="1", conversation=main_role,
    tools=["lookup"],
    delegation={
        "targets": {"research": analyst},
        "maxGeneration": 2,
        "maxChildren": 4,
    },
)
```

`analyst` 的普通工具选择在 channel 工具上限内装配；子项按目标配置、输入选择和当前授权单独计算工具，不继承父项当前可执行工具。材料来源仍逐工具检查当前 read 权限。根为第 0 代，`maxGeneration=0` 不允许创建。内建名称 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 不可注册成普通工具或手工加入 tools。

父模型调用 `conversation_create({key,target,material})` 后立即取得 child 身份、generation、状态及可直接传给 observe 的 `wait:{conversationIds:[id],wait:true}`；同一父 turn 的 key 固定目标和材料。完成独立工作后再等待下一步依赖，不创建 sleep/task 占位或反复快照。`conversation_observe({conversationIds,wait:true})` 可观测同 session、同 input、同有效归属树中的 conversation 状态摘要；显式 ID 可选兄弟及其他同树项，省略 ID 仍选直接 child。wait-any 在首次目标终结或内部消息到达时返回，继续等待时传尚未终结的原 ID。SDK 在原 storage 提交边界派生 parent-child 隐式 join 和未完成 observe 等待边，拒绝能到达 caller 的候选边并返回 `wait-deadlock`；失败是普通工具回执，不停止目标。等待只记录在首次派发的原 ToolCall 上，不占模型或工具许可，恢复不增加 attempt。`conversation_message({mode:"ask",conversationId,content})` 独立询问固定上下文，`mode:"send"` 接纳补充给目标下一安全边界。`conversation_cancel` 仍只控制直接子项及其后代；这些操作都不能扩大工具权限。

`tests/test_delegation.py` 覆盖并发、深度双检查、权限收紧、IDLE 单许可、局部失败、内部消息、冻结问答恢复和公开历史隔离。公开 SDK 共同验收入口从 stdin 接收 `{"kind":"workflow"}` 或 `{"kind":"interactive"}`：

```sh
.venv/bin/python scripts/delegation-contract-runner.py <<<'{"kind":"workflow"}'
.venv/bin/python scripts/delegation-contract-runner.py <<<'{"kind":"interactive"}'
```

`check-package.py` 同时将这两种场景放入源码目录之外的实际 wheel consumer 执行。runner 还比较原 requestId 与 session 的真实 usage、workflow 根调查子树统计，以及空目录冷开的计量和日志只读性；ask 使用 worker 的 selected key，计入发送方原输入。

## 结构化服务错误

`ServiceError(code, status=400, details=None)` 可携带公开 JSON object `details`。接纳前 HTTP 错误、已接纳输入的 SSE/查询错误与冷读使用同一投影；省略 details 保留旧结构。工具执行失败有 details 时，模型收到 `{ "error": { "code": ..., "message": ..., "details": ... } }`，原工具事实也可经 `tool_facts()` 读取 details。SDK 在授权拒绝点只生成有限约束字段；宿主异常宜用 code 表达类别，避免将异常正文、工具参数或结果放进 details。

`tests/test_structured_service_errors.py` 覆盖缺省字段、HTTP/SSE/查询/冷读、工具回执与事实、首次取消优先和错误写入失败。`scripts/check-package.py` 的源码外 wheel consumer 也从公开入口导入并读取 `ServiceError.details`。
