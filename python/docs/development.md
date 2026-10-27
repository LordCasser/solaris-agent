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

`await create_agent_server(...)` 接收 `data_dir`、`channels`、`endpoints`、`implementation_hash`、`authorize`、`resolve_credential`，可注入 `protocol` 和 `tools`。宿主认证后生成包含 `namespace`、`id`、`scope` 的 principal，再传入 SDK。`authorize(access)` 返回 `True`、`False` 或 `"unknown"`；异常和无法确定的检查按授权未知处理。凭证函数 `resolve_credential(owner, ref)` 在调用时提供当前密钥，不将密钥放入 endpoint JSON。

完成装配后，普通调用形态如下：

```python
from uuid import uuid4

session = await core.create_session(
    channel="text", session_id=str(uuid4()), principal=principal,
)
receipt = await session.submit(request_id="q1", content="说明这段材料")
result = await receipt.wait()

async for event in session.watch(request_id="q1"):
    consume(event)
```

`session_id` 为标准小写 UUID；`request_id` 在 session 内唯一。HTTP 仍发送 `sessionId`、`requestId`、`turnId` 等共享字段，不把 SDK 方法拼写直接转换成 wire schema。原 ID 重试查询原输入，不采用新正文；各 channel 的输入次数及排队规则见共同规格。

宿主在启动后调用 `await core.recover()`，按原记录恢复。缺少旧实现或授权未知时保留 blocked；条件修复后用 `await session.resume()` 显式恢复，GET 和重新观察不接管执行。`hash_artifacts()` 可为部署源、应用回调和锁文件计算实现摘要；生产部署需覆盖全部影响执行的代码，不能用演示常量代替。

`await session.abort()` 是业务取消；interactive 可传 `turn_id` 取消指定 turn。`await session.close()` 停止本地执行与观察，保留恢复检查点；`await core.close()` 关闭 server 并等待全部本地清理，旧 server 句柄失效。宿主用 `try/finally` 确保关闭。`watch()` 的消费者提前退出时应关闭异步生成器，可用 `contextlib.aclosing`；取消观察任务只结束观察。

默认 `ChatCompletions` 连接池由 core 创建并在关闭时释放。显式传入 `protocol=...` 时，宿主拥有该对象；若注入 `ChatCompletions()`，先 `await core.close()` 停止消费，再由宿主 `await protocol.close()`。直接使用其 `stream()` 的调用方同样先结束或取消消费再关闭客户端。协议关闭幂等且关闭后不能重开；它复用传输连接，每请求单独携带当前凭证，不保存模型 cookie。

workflow / loop 的 `advance(checkpoint, context)` 调用 `context.request()` 或 `context.investigate()`；收到 `status="working"` 时退出，运行时处理调用后重新进入原检查点，拿到完成结果后再 `save()` 或 `finish()`。`initial`、`progress` 与 `read_output` 是同步部署函数。`context.deadline_at`、loop 的 `context.scheduled_at` 与停止 `context.signal` 为 Python 参数形式；稳定 key、额度和采用条件仍由共同规格定义。

每个被 `investigate()` 使用的 role 必须配置 `end` object schema。SDK 会声明 `end` 工具和必须单独调用它的 system 约束；不需要在 `tools` 或 `modelTools` 手工登记 end。例如：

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

调查完成结果只暴露候选；最终业务结果仍由 `finish()` 提交字符串并经过 channel 的 `read_output`。`request()` 不启用工具循环，仍返回 `text`。终态重启后的宿主只读操作用 `session.tool_facts(ref, request_id="原 ID", until_commit=...)` 和 `session.read_tool_value(...)`，无需 resume；引用必须由原调查返回并由宿主保存，不能用另一次调查替代。

## HTTP 与容器

[server 示例](../examples/server.py) 使用 `create_http_app`、`aiohttp.web.AppRunner` / `TCPSite`，由 `asyncio.run(main())` 拥有事件循环，启动后 recover，收到退出信号时关闭 HTTP 与 core。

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

[Dockerfile](../Dockerfile) 使用 Python 3.13 slim、非 root 用户，只安装默认包，启动 server 示例；构建过程不运行 pytest。一个可写数据卷只分配给一个进程，当前没有跨进程锁，也不承诺与其他语言共用卷。无缓冲日志和断电保证的区别见[架构](architecture.md#异步文件操作与日志发布)。

## 失败路径验证

测试主体使用 pytest、`unittest.IsolatedAsyncioTestCase`、真实临时文件、可控事件等待和本地 HTTP。开发时先运行与变更相关的文件，功能交付再完成 AGENTS 指定的 Python 入口和根 change 中本语言的验收项。

| 边界 | 证据入口 |
|---|---|
| dataclass 配置、支持项和工具投影 | [test_audit_definition.py](../tests/test_audit_definition.py) |
| 门控慢文件、同 session 顺序/去重、重复取消、关闭接管、迟到写、工厂卷所有权与大附件配对 | [test_async_storage.py](../tests/test_async_storage.py) |
| JSONL 半行、批次、写失败及优化模式不变量 | [test_journal.py](../tests/test_journal.py)、[test_optimized_replay_audit.py](../tests/test_optimized_replay_audit.py) |
| 接纳/结果/大附件及工具消息确认后未 close 即真实 SIGKILL，重开保留原事实 | [test_process_durability.py](../tests/test_process_durability.py) |
| 四类 channel 基础流程、原 ID、关闭重开、取消和授权 | [test_runtime.py](../tests/test_runtime.py)、[test_boundaries.py](../tests/test_boundaries.py) |
| 挂起授权、epoch、过期恢复、loop 节拍及并发 workflow 调用 | [test_runtime_audit.py](../tests/test_runtime_audit.py)、[test_lifecycle_audit.py](../tests/test_lifecycle_audit.py)、[test_workflow_audit.py](../tests/test_workflow_audit.py) |
| 读取快照、提交消息及慢读取授权 | [test_read_snapshot.py](../tests/test_read_snapshot.py)、[test_events_audit.py](../tests/test_events_audit.py) |
| 冻结历史、闭合工具前缀、摘要在途/候选恢复与迟到取消 | [test_history_audit.py](../tests/test_history_audit.py)、[test_compaction_recovery.py](../tests/test_compaction_recovery.py) |
| HTTP 状态、SSE 认证、断连、路径及请求解析 | [test_http.py](../tests/test_http.py)、[test_http_audit.py](../tests/test_http_audit.py) |
| 模型 SSE 与 usage；可选 MCP schema、连接和凭证 | [test_protocol.py](../tests/test_protocol.py)、[test_mcp.py](../tests/test_mcp.py) |
| end 结构化候选、工具事实、分页及独立当前读取权；四个提交边界和真实 SIGKILL 恢复；本机/受控 MCP | [test_tool_facts_end.py](../tests/test_tool_facts_end.py) |
| 模型连接复用、BYOK/cookie 隔离、失败/取消释放、关闭所有权和清理失败 | [test_protocol_lifecycle.py](../tests/test_protocol_lifecycle.py) |

新增失败场景时主动控制挂起点，验证取消、关闭或新提交先赢后旧调用如何退出；同时检查日志事实和外部调用次数，不仅断言返回错误。模型响应已保存后恢复不能重新采样，证据已保存后不能为生成模型文本再次执行工具。

文档及规格修改可从 `python/` 执行 `openspec validate --all --strict --no-interactive`，并检查本地 Markdown 链接；根共享规格从仓库根校验。文档校验不代替运行测试。

2026-10-26 的[原生审查记录](../../docs/native-sdk-audit.md)记录此前 Python 76 项受控测试通过；日志和连接生命周期修复后全量 91 项通过；后续异步存储验证另见最新记录，详见[验证记录](validation.md)。当前 Python 真实 BYOK、真实 IAM 与容器运行验收没有完成；MCP 测试使用可控客户端，不是远端联调。后续记录按实际执行时间、命令和受控/真实边界更新[实施矩阵](../../docs/implementation-matrix.md)，不改写历史 TypeScript 验收记录。

## 配置委派

在 `define_workflow_channel`、`define_interactive_channel` 或 `define_loop_channel` 上配置 `delegation`；未配置时不提供系统委派工具。目标使用普通 role 配置且必须提供 `end` object schema，interactive 主 conversation 仍以正文完成：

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

`analyst` 的普通工具也必须在 channel 工具集中；子项只能继承父级实际可授予的部分。根为第 0 代，`maxGeneration=0` 不允许创建。内建名称 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 不可注册成普通工具或手工加入 tools。

父模型调用 `conversation_create({key,target,material})` 后立即取得 child 身份；同一父 turn 的 key 固定目标和材料。`conversation_observe({conversationIds,wait:true})` 在首次目标终结或内部消息到达时返回；继续等待时只传尚未终结的 ID。`conversation_message({mode:"ask",conversationId,content})` 独立询问固定上下文，`mode:"send"` 接纳补充给目标下一安全边界。`conversation_cancel` 只控制直接子项及其后代；这些操作都不能扩大工具权限。

`tests/test_delegation.py` 覆盖并发、深度双检查、权限收紧、IDLE 单许可、局部失败、内部消息、冻结问答恢复和公开历史隔离。公开 SDK 共同验收入口从 stdin 接收 `{"kind":"workflow"}` 或 `{"kind":"interactive"}`：

```sh
.venv/bin/python scripts/delegation-contract-runner.py <<<'{"kind":"workflow"}'
.venv/bin/python scripts/delegation-contract-runner.py <<<'{"kind":"interactive"}'
```

`check-package.py` 同时将这两种场景放入源码目录之外的实际 wheel consumer 执行。runner 还比较原 requestId 与 session 的真实 usage、workflow 根调查子树统计，以及空目录冷开的计量和日志只读性；ask 使用 worker 的 selected key，计入发送方原输入。
