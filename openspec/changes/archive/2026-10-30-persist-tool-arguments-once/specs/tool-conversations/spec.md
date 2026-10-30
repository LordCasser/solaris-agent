## ADDED Requirements

### Requirement: 工具参数唯一持久事实

模型toolCalls及其原始arguments SHALL 作为原请求的一份不可变事实保存；消息、执行调用、计数和终态更新 SHALL 引用原事实，不因参数重复造成合法响应的record-too-large。恢复 SHALL 保留原provider调用身份、原callRef及工具配对。解析后的执行参数 SHALL 固定为独立快照，不因重启、实现变化或参数同值而重新parse或换来源。

#### Scenario: 大参数与最大范围内的输入合批
- **WHEN** 48,000字节输入收到合法单工具响应，参数blob分别为200,000、490,000和520,000字节，完整默认SSE低于512KiB且无更早停止
- **THEN** 三语言均完成，原工具只执行一次、模型共两次，原事实及值分片正确，所有Journal批次仍不超过1MiB

#### Scenario: 转义和多工具调用
- **WHEN** 原协议限制内的响应包含需要JSON转义的参数或多个provider调用
- **THEN** 历史、工具执行、事实读取与冷恢复保留每个原调用及参数，不交叉配对或因重复编码超限

#### Scenario: 原结果已提交但工具批次未提交
- **WHEN** 模型工具结果已持久保存，后续工具批次部分写入便中断
- **THEN** 冷恢复采用原模型结果建立原工具批次，不重采样，不从孤立文件补成成功，不重复外部工具

#### Scenario: 已解析参数后关闭并恢复
- **WHEN** 执行参数快照已保存，派发前关闭，随后显式恢复
- **THEN** 使用原参数和原callRef，不重跑parseArguments，当前授权和原安全重放规则仍适用

#### Scenario: 参数文件写入失败
- **WHEN** 参数内容文件写入失败且Journal仍可用、没有更早停止
- **THEN** 记录真实storage-failed和未执行事实，不伪装参数校验错误、模型网络重试或工具已执行；Journal自身追加不明仍停止派发并等待明确恢复

#### Scenario: parse扩展后的参数超过存储上限
- **WHEN** 合法原始参数经parseArguments转换后，序列化执行参数超过既有maxArtifactBytes
- **THEN** 三语言均记录tool-arguments-too-large和未执行事实，不写入超限参数文件，也不派发工具
