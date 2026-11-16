# errors：错误合同

errors 区分 SDK 内部可处理的服务错误与对调用方稳定的公开错误投影。执行组件决定失败原因和是否可恢复;[session](../session/README.md) 在原调用/输入事实中保存需要恢复的失败,公开句柄再按本模块定义的稳定类别与字段交付。

## 架构位置与职责边界

本模块只承载错误类别与稳定 code/message/details 的边界,不拥有 attempt、ToolCall、授权状态或重试逻辑,也不负责 HTTP 状态码与 SSE 编码——这些由使用方的包装层实现。同一个失败在不同入口(等待、读取、恢复投影)必须保留同一稳定 code 与 details,且不泄漏工具参数正文或凭证;可恢复的失败与明确拒绝不能被折叠成相同的成功或重试结果。

扩展阅读:[arch_example/errors/README.md](../../../arch_example/errors/README.md);共同合同:[session-service](../../../openspec/specs/session-service/spec.md)。

## 当前能力

两类错误已实现并对外导出:
- `ServiceError`(稳定 code + HTTP 中立 status,缺省 400;可选 `details` JSON object 定位字段,F2 卷锁用它携带 `{"constraint":"storage-owner"}`,工具失败另由抛出点携带 `arguments`/`material-read`/`conversation-tools`/`target`/`generation`/
- `capacity`/`wait-cycle`)与 `ModelError`(code/retryable/retryAfterMs,可选 `details`,重试裁决在 core/model)。
- `ModelError` 的 `details` 目前只有一处写入:流内 `error` 帧未命中词表时的 `{"upstream":{type?,message?,truncated?}}`——`type` 须像 code(`^[A-Za-z0-9_.:-]{1,64}$`),`message` 按 UTF-8 截到 512 字节不拆码点,只有真截断才带 `truncated`;
- 它不复制原始帧、不写 `status`。
- 2xx 非 SSE 响应体的诊断分类只改变 `ModelError` 的 code/retryable、不写 `details`:Python 在异常上保留的内部 `details={status,code?}` 不进入 TypeScript 的 `ModelError`,attempt 记录照旧只有 `{code}`(分类表见 [llm/README](../llm/README.md))。
- 授权决策三态由 [session](../session/README.md) 的 `authorityDecision` 判定:`false` → `forbidden`/403,非布尔(含 `undefined`/`null`)→ `authorization-unavailable`/503;
- 执行时授权不明不判失败,而由 session 落 blocked 检查点。
- 公开错误投影的独立形态未实现——details 目前仅由错误构造方直接携带,空对象不写。
- `ServiceError` 是普通 `Error` 子类,构造方可以把原始异常挂在标准 `cause` 上:公开错误面只约定 code/message/details,不受 SDK 控制的原始文本(长度、路径、凭证)留在 `cause` 供宿主接入自有诊断,不进 details。

**错误码状态提示**

- 授权与停止:`forbidden`(403)、`authorization-unavailable`(503)、`nothing-to-cancel`(409)、`loop-stopped`(409,loop 在会话级停止后再 submit;含首次接纳前已停止)
- 状态与并发:`input-limit`(409)、`session-closed`(503)、`volume-already-open`(409,`details={constraint:'storage-owner'}`)
- 分支操作(F9-2;TS 没有独立的 code 注册表,status 由抛出处的 `ServiceError` 携带,与既有 `invalid-limit`/`invalid-cursor` 同形态):`rewind-busy`(409,忙时拒绝且不隐式取消)、
  - `rewind-id-conflict`(409,同 operationId 不同参)、
  - `stale-branch`(409,`expectedHead` 整对已不匹配)、
  - `rewind-point-not-found`(404)、
  - `invalid-branch-id`/
  - `invalid-head`(400)——加上既有的 `unsupported-capability`(400,按 channel kind)与 `invalid-request-id`(400,坏 operationId)
- 会话管理面(close-contract-gaps B;同上形态):`invalid-metadata`(400,create 的显式非 object metadata,持久化前拒绝)、`session-not-found`(404,open/delete 只作用于已存在对象)、`session-busy`(409,delete 忙时拒绝且不隐式取消)
- 实现绑定(close-contract-gaps C):
  - `implementation-incompatible`(409,恢复入口在绑定指纹与部署标识漂移时拒绝续行——settle 段照常收尾,门只拦续行;rebind 接受新部署后解除)、`implementation-mismatch`(409,rebind 请求的 `implementationHash` 与当前部署标识不符,不误接纳并发更新);
  - `configure` 动作(仅 rebind,以 session 绑定 principal 裁决)的拒绝/不明沿既有 forbidden/authorization-unavailable 形态
- 存储:`corrupt-session`(503)、`storage-failed`(503)、`invalid-credential`(503)、`record-too-large`(413)
- 声明与装配(400):`invalid-*` 系列(含 F3 新增的 `invalid-limits`)、`unknown-provider`、`unknown-channel`(404)

**终态原因 code**(持久化在 input 记录上,不作为 ServiceError 抛出):`deadline`(期限到达,failed)、`internal-error`(驱动任务未预期异常,failed);模型错误码经 `ModelError` 归类后同样落为 failed 终态。`cancelled` 与 `blocked` 是 input 记录状态,不是错误码。

## 文件

- `serviceError.ts`:`ServiceError`,稳定 code 与 HTTP 中立状态提示。
- `modelError.ts`:`ModelError`,模型协议失败分类,重试提示由 core/model 裁决;可选 `details.upstream` 承载流内 `error` 帧的 token 与有界 message。

上一级:[TypeScript README](../../README.md)