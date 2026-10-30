# tool-conversations Specification

## Purpose
使工具活动可观察，同时保留工具参数和结果的受控读取边界。

## ADDED Requirements

### Requirement: 活动中的工具调用摘要

活动投影 SHALL 从原工具调用及回执事实派生工具状态，至少能表达 `not-executed`、`running`、`completed`、`failed`、`cancelled` 与 `unknown`。摘要可返回 callRef、工具名、状态、已提交时间及参数摘要，但 SHALL NOT 将工具参数或结果值内嵌在活动/SSE 事件中。完整工具值 SHALL 仅通过既有 `read_tool_value` 路径交付并逐次检查当前授权。

#### Scenario: 工具未实际派发
- **WHEN** 调用已被拒绝或配对为未执行，且没有外部执行证据
- **THEN** 活动显示 `not-executed`，不能误报 running、completed 或 unknown

#### Scenario: 外部执行结果不确定
- **WHEN** 工具可能已执行，但中断前没有保存结果证据
- **THEN** 活动显示 `unknown`，不得猜测为确定成功或确定未执行

#### Scenario: 工具执行中及完成
- **WHEN** 派发已持久记录，随后工具结果与配对回执已提交
- **THEN** 活动按已提交事实依次呈现 running 和 completed，摘要不包含参数/结果值

#### Scenario: 调用方读取完整工具值
- **WHEN** 调用方通过 `read_tool_value` 请求相应参数或结果且当前权限成立
- **THEN** 服务只返回被授权读取的值；失权时拒绝读取，即使活动摘要已可见

### Requirement: Interactive 工具事实按真实会话读取

既有工具事实与值读取 SHALL 支持 interactive 的 `{requestId,conversationId}` scope，workflow 保留 `{requestId,investigationRef}`；两个选择互斥。事实 SHALL 包含真实 conversationId，workflow 保留真实 investigationRef，interactive 不伪造调查身份。原 input/turn、conversation、callRef 与提交截点共同固定读取范围；游标不得跨 scope。权限 SHALL 从原输入绑定解析材料及工具来源，并检查当前 read 权限，不要求旧工具仍注册为可执行工具。

#### Scenario: 读取旧 turn 的工具事实
- **WHEN** 同一主 conversation 已进入新 turn 或已 rebind，调用方按旧 requestId 与 conversationId 查询
- **THEN** 返回旧 turn 的原工具事实，不混入新 turn、新绑定或其他 child 的调用

#### Scenario: 使用另一 scope 的 callRef 或游标
- **WHEN** 调用方把其他 input/conversation 的 callRef 或游标提交到当前工具值读取
- **THEN** 服务拒绝跨范围读取，不交付该工具参数或结果
