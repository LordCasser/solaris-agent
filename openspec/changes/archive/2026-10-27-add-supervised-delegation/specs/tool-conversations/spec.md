## MODIFIED Requirements

### Requirement: 有界调查与工具权限

调查 SHALL 使用固定工具定义，在执行前检查当前权限及完整参数，并受原期限、模型调用次数和工具数量限制。普通工具批次 SHALL 串行执行。受监督子 conversation 通过 [conversation-delegation](../../../../../specs/conversation-delegation/spec.md) 的系统 ToolCall 独立并行推进；不将普通工具声明为可并行。

#### Scenario: 模型请求未授权工具
- **WHEN** 模型请求不在允许范围内的工具或资源
- **THEN** 服务不得执行该动作，返回有界工具错误；模型不得借改名或重启获得额外权限和额度


### Requirement: 工具证据与结果配对

服务 SHALL 保存工具证据后再准备模型可见结果；当前工具批次取得全部配对回执后才可继续模型。系统创建工具的回执表示 child 已持久创建，允许父模型在 child 运行时继续协调；父调查终态仍须等待其全部后代收尾。其他工具仍以实际调用收尾为配对条件。

#### Scenario: 证据已保存后进程重启
- **WHEN** 工具证据已经持久保存，而最终工具消息尚未保存
- **THEN** 服务使用原证据完成剩余处理，不为了格式化再次执行外部动作
