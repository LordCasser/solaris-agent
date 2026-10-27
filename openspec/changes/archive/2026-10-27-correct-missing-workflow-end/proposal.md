# 在原调查内纠正遗漏 end

## Why

Sentinel 的接入记录显示，模型已经完成多次取证，仍可能以普通文本停止，漏掉业务交接和 end；当时期限和模型调用额度尚有余量。当前 `add-workflow-end-tool` 将这种响应立即记为 missing-end-call 失败，随后 session 恢复入口只能读取该终态，无法继续纠正。

本 change 对应 W-01 至 W-04，前置为已归档的 [add-workflow-end-tool](../2026-10-26-add-workflow-end-tool/proposal.md) 与 [add-committed-tool-facts](../2026-10-26-add-committed-tool-facts/proposal.md)。改变的是调查完成协议的纠正路径，不新增 conversation resume。

## What Changes

- workflow／loop 调查收到正常停止且没有工具调用的响应时，保留模型输出并追加运行时反馈，在原调查及原预算内继续。
- 原回答、反馈与消费当前请求的检查点同批保存；恢复使用原结果和已提交历史，不重复采样旧回答或执行已完成工具。
- 完成仍须有效 end；持续遗漏按已有调用额度、上下文预算或期限失败，取消和当前授权继续优先。
- 三语言同步实现、更新本机规格和文档，使用共同脚本及实际分发包验证。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

- `workflow-channel`：正常文本停止的有限纠正、持久推进及恢复。

## Impact

共同 workflow 行为发生变化：正常文本停止不再立即返回 missing-end-call，可能继续采样至有效 end 或原额度/期限耗尽。整体、三语言包与共同 schema 仍归初次正式发布前的 0.1.0；验收后同步当前 spec 与 README 映射。

不新增公开 API、配置开关、计数器、恢复资源或工具种类；generation、interactive、无工具直接 request 保持原完成方式。已有失败/取消/成功终态不复活；旧会话继续服从实现身份核对。SDK 不理解 Sentinel 报告，不构造业务交接，不为模型主动发起的新调用提供通用业务去重。接入记录中的 provider thinking 和关闭会话卸载不属于本次范围。
