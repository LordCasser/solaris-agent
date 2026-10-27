## ADDED Requirements

### Requirement: Python 冻结版本的来源定位局限于原 head

Python SHALL 使用记录 root 内的 turn/call 引用定位冻结 payload 的原输入、调用及附件来源，旧 Records 和固定 View 不得优先读取后来共享索引指向的新 key。明确 head SHALL 由本批候选或已发布版本解析，缺失 head 或原输入 SHALL 返回 corrupt-session，不借 current 或其他分支补齐。热准备、发布后读取、旧 snapshot 及逐批独立 cold SHALL 对同一来源关系作一致判断。

#### Scenario: 新输入复用旧 turn 身份
- **WHEN** 新批次或同批多个 input key 试图认领同一 turn，即使正文相同或位于不同分支
- **THEN** prepare 拒绝该别名；已绑定 input 的 turnId/requestId/submissionId 不变，正常 queued 首次赋 turn 与新 turn 不受影响

#### Scenario: 后来的工具调用使用相同 provider 坐标
- **WHEN** 后续 call 具有相同 turn/provider 坐标，旧 head 或旧 Records 仍用于生成摘要来源
- **THEN** 旧 root 只使用其原调用和附件，不借用后来 key；完整二元坐标不得因字符串分隔符被合并

#### Scenario: 本批首次采用与明确缺失 head
- **WHEN** payload 绑定尚未发布但属于本批的 candidate head，或绑定根本不存在的 head
- **THEN** 前者用候选 root 验证后按线程确认发布，后者按损坏拒绝，不改用当前全局记录
