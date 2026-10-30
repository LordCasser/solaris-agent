## ADDED Requirements

### Requirement: 合法模型正文可持久完成

服务 SHALL 在原模型正文和协议限制内保存和完成响应。模型结果、历史与终态对同一正文的内部重复表示不得造成 `record-too-large`；不得提高 Journal 单批上限或降低既有输出上限替代消除重复。公开 text、顺序 blocks、终态 output 和后续冻结上下文 SHALL 保持同一响应内容。

#### Scenario: 默认协议接受大正文
- **WHEN** 默认协议接受低于其 wire 上限且符合 core 输出限制的 300,000 bytes 正文
- **THEN** 输入完成成功，response、assistant 消息和 output 完整一致，持久批次保持既有上限

#### Scenario: 转义正文与 reasoning
- **WHEN** 合法响应含需要 JSON 转义的正文及交错 reasoning/text blocks
- **THEN** 持久表示保留字节和顺序，不因 text 与 blocks 的重复或 JSON 封装导致合法响应提交失败

#### Scenario: 大正文完成后冷读与下一轮
- **WHEN** 大正文完成后服务冷打开，随后读取旧分支并提交下一轮输入
- **THEN** 原响应、消息和 output 不变，下一轮采用正确历史且不重复采样原请求

#### Scenario: 正文保存后提交中断
- **WHEN** 不可变正文已保存，但关联模型结果或最终消息批次只写入部分字节便中断
- **THEN** 未提交批次不发布，孤立正文不构成成功；恢复沿原已提交检查点执行，已提交模型结果不重新采样

#### Scenario: 正文文件写入失败
- **WHEN** 模型已返回合法响应，关联 Journal 尚未提交，正文文件写入失败、Journal 仍可用且没有优先的停止或到期
- **THEN** 原 attempt 记录不可重试的 storage-failed，原输入或所属 child 以 storage-failed 失败，不将本地存储错误当作网络重试重新采样；Journal 追加本身失败或不明仍沿原存储故障边界停止，不能假确认
