# Python 模型身份与 session usage

本轮先实现 [provider/model 身份](../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)，再实现 [usage](../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。共同数值与 HTTP 合同分别引用根 [model-catalog](../../openspec/changes/archive/2026-10-27-use-provider-model-identity/specs/model-catalog/spec.md) 和 [usage-statistics](../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/specs/usage-statistics/spec.md)，不复制根验收账本。版本保持 `0.1.0`；当前 specs 由父级统一合并。

## 配置与冻结请求

```python
providers = [{"id": "gateway", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
              "auth": {"scheme": "bearer", "credentialRef": "key"},
              "models": [{"id": "org/analysis", "wireModelId": "wire-name", "contextTokens": 8192, "maxOutputTokens": 512}]}]
configuration = {"model": "gateway/org/analysis", "instructions": "Answer.", "sampling": {"maxOutputTokens": 128}}
# create_agent_server(..., providers=providers)
```

按第一个 `/` 精确拆分，不 lower/strip/unquote。provider 是唯一接入目录，没有旧入口或裸名回退；wireModelId 缺省为目录 id。授权 model 与 request.model 为完整 key，payload.model 为 wire。摘要与重试仍在原 requestRef/attempt 下保存身份，响应别名不改归属；恢复比较原完整 provider 配置，只读不解析当前目录。共享示例的 `SOLARIS_ENDPOINT` 仅是 base URL 环境变量。

## 逐字段计量与读取

```python
# 自定义 protocol 的明确最终事件；省略 finalFields 只报告临时观测。
event = {"type": "usage", "usage": {"input": 100, "output": 20, "cacheRead": 90},
         "finalFields": ["input", "output", "cacheRead"]}
result = await session.usage()  # 整个 session
result = await session.usage(request_id="input")
result = await session.usage(request_id="input", investigation_ref=child["ref"])
```

合并复用原 attempt，同字段省略保留、临时可修正、最终不可冲突；Python 排除 bool 并把有限 integral float 规范为安全 int。总量只加 input/output，缓存和 reasoning 不重复相加。Chat Completions 的 choices=[] usage 块只确认该帧实际字段，并读取明确 cache_write_tokens；成功 result 不替早先临时值补确认。

返回 `{scope,snapshot,totals,byModel,byPurpose}`，Metric/cache 的 null/零/覆盖率直接沿根合同。查询在 lock 内只捕获完整 root/seq，之后两次基础 owner/read 授权，sources=[] 且无 model；不借正文授权，不要求旧业务可运行。HTTP `/usage` 复用公开 open_session 基础预检与同一方法，未知参数或缺调查 requestId 为 400，范围不存在为 404，计量求和溢出为 503。查询不读附件、不修尾、不 resume。

当前完整表保留所有物理分支及 loop 各轮；输入/调查/摘要从原 request owner/summaryFor 定位，不按当前对话别名猜。临时 requestRef 表只用于一次投影，热提交通过已有 treap 的 `@request` 引用定位，不存计量或 scope 副本。相关失败、包消费及受控范围见 [validation](validation.md)。原模型配置和 usageFinal 日志离线保留，不默认迁移或推断缺失身份/确认。

## 单次 request 上下文预算

`await session.context(request_ref)` 与 HTTP `GET /channels/:channel/sessions/:sid/context?requestRef=...` 查询某个已冻结 request 的预算，不要求模型结果已完成。返回 `contextTokens`、保存的 `estimatedInputTokens`、冻结 payload 的 `reservedOutputTokens`、该 request 原 binding 的 `headroomTokens`，以及 `max(0, contextTokens - estimatedInputTokens - reservedOutputTokens - headroomTokens)`。任何计算项未知时 `remainingInputTokens` 为 `null`。estimate 是冻结 wire JSON 的 UTF-8 字节数除以 3 向上取整得到的预算估值，不是 provider usage；查询不调用模型、不压缩、不写 Journal。旧 branch、rebind 前的 request、summary 和 replacement request 均按各自 requestRef/input/binding 读取。未知 ref 返回 `request-not-found`，HTTP 缺失、重复或空 `requestRef` 返回 `invalid-context-scope`。


## 父子 conversation 计量

委派仍使用同一 provider 目录和原 request/attempt。ask 使用目标角色的 selected key 和 wire，却把 purpose=ask、owner 与额度固定在发送方；summaryFor 继续指向实际被摘要的请求。输入范围匹配原 submission 或原主 turn，因而 child 的独立 turn 不漏计，原共享主 turn 语义也保留；未纳入的 queued/discarded 输入仍为空。

workflow/loop 的公共 investigationRef 覆盖根调查及其监督后代；ask 按发送方所在树归属。投影一次建立原 conversationId/turnId 的临时祖先关系并缓存判定，不依赖当前活动父 turn，不新增持久账本。rewind 后旧物理分支仍计入 session，旧输入及调查仍可查询；interactive 不开放调查 scope，猜测 child 内部 key 也不成为新的统计入口。
