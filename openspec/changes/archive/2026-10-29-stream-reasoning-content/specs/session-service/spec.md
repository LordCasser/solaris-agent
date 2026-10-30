# session-service Specification

## Purpose
让所有 channel 都能读取原请求已提交的模型响应，并保留 reasoning 与正文的真实类型。

## ADDED Requirements

### Requirement: 已提交模型响应的受控读取

服务 SHALL 按原 requestRef 提供只读 response 读取；HTTP 使用 `GET /channels/:channel/sessions/:sessionId/responses/:requestRef`，返回 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`。它是原 request.result 的投影，不创建新的响应执行实体。尚未接纳完整响应时返回 response-not-found/404，不把临时 preview 当作已提交结果。读取 SHALL 检查该请求原输入绑定、来源材料与当前 read 权限；不需要旧执行实现仍可用，不调用 provider、工具、宿主业务函数或触发恢复。正常 text 与 reasoning blocks SHALL 保持 adapter 接收顺序，text 仅为普通正文。

#### Scenario: generation 完成后读取 reasoning
- **WHEN** generation 的完整响应已接纳且含真实 reasoning_content，调用方按该 requestRef 读取 response
- **THEN** 返回原已提交 text/reasoning blocks，不要求该 channel 存在 conversation

#### Scenario: attempt 预览尚未接纳
- **WHEN** provider 正在流式返回 reasoning，但完整响应尚未持久接纳
- **THEN** response 读取返回 response-not-found，不能将未完成内容确认为历史结果

#### Scenario: 旧响应在 rebind 后读取
- **WHEN** 新绑定已经生效，调用方读取旧 requestRef 的完整 response
- **THEN** 返回原响应和原模型身份，经原材料的当前 read 授权检查，不用新实现重算旧内容

### Requirement: 会话范围的模型内容预览

已有 session/conversation 观察 SHALL 交付对应范围内真实请求的内容 delta，包括并行 child 和直接请求。事件 SHALL 携带 requestRef、attempt、kind、blockIndex、sequence 与原 conversationId/turnId；无 conversation 的请求使用 null，不创建占位会话。session snapshot/activity 的 partials SHALL 反映当前进程实际持有的预览，retry/取消/失败/close 后移除；input watch 沿原 partial 清除语义，仅提供 interactive 主 conversation 正文。session activity 读取与事件可含当前 partials，每项 SHALL 为 {requestRef,attempt,conversationId,turnId,blocks}，身份缺省为 null，不重复正文或 chunk 序号。读取 SHALL 先固定原 records 和投影，再授权该边界。预览 SHALL 不构成已接纳业务结果，不维护永久 token 事件日志。

#### Scenario: 并行子会话流交错
- **WHEN** 两个子会话的 reasoning/text chunks 交错到达
- **THEN** 客户端可按原 conversationId、requestRef、attempt 分别归并 blocks，不把不同请求内容拼接

#### Scenario: 无 conversation 的 generation 预览
- **WHEN** generation 的真实模型请求流出 reasoning/text
- **THEN** session SSE 提供 conversationId:null 的临时 delta，业务 output 仍在完整校验提交后确认

#### Scenario: 预览失败后重新观察
- **WHEN** 含预览的 attempt 已取消、失败或因 retry 被替换后观察者重连
- **THEN** snapshot 不保留该 attempt 的预览，也不将其放入已提交 response 或历史
