## ADDED Requirements

### Requirement: Python attempt 逐字段确认与只读 usage

Python SHALL 在原 attempt 上原子合并五字段 usage 和 finalFields；整数边界、最终依赖、重报、Metric/cache 与分组 SHALL 遵守根 usage-statistics，不新增累计账本。Session.usage SHALL 固定完整已提交 session root/commitSeq，覆盖 loop 各轮及所有物理分支，按原请求的 model/purpose/owner/summaryFor 解析范围。

#### Scenario: 部分确认与非法重报
- **WHEN** input/output 已最终确认，缓存仍临时，或事件确认缺失值/冲突最终值
- **THEN** 合法部分保持各自状态；非法事件整次 invalid-usage，不覆盖此前计量或业务终态

#### Scenario: 快照、基础读取权与关闭
- **WHEN** 用量授权等待期间有新提交、撤权或 local close
- **THEN** 原读取只使用捕获版本，交付前重新检查基础 owner/read 及资格，不交付失权或已关闭结果；不展开正文/附件或触发恢复

#### Scenario: 范围与源码外消费
- **WHEN** SDK/HTTP 查询整个 session、输入或实际调查 ref
- **THEN** 返回共同字段与明确错误；父子/摘要不重复累计，默认包及 MCP consumer 均通过公开入口读取原事实
