## MODIFIED Requirements

### Requirement: 可追溯执行与用量

服务 SHALL 保存解释接纳、模型调用、结果和终止原因所需记录以及已知 usage。acceptedAt、terminalAt、attempt.recordedAt 与相应事实同批保存，恢复不重置；累计 usage 更新原 attempt，重发另记 attempt，缺失字段保留未知。usage 的逐字段最终确认与数字同批保存，遵循 usage-statistics 的完整总量、缓存分项和确认合同；模型身份与执行归属从原冻结请求取得，不维护另一套持久累计账本。运行日志只记录必要脱敏故障信息，不作为恢复或计费事实。

#### Scenario: 模型断流且未报告 usage
- **WHEN** 已登记的模型调用中断且无法取得完整 usage
- **THEN** 服务记录调用及 usage 未知，不报告已知零消耗或虚构完整计量

#### Scenario: 同一次调用重复报告累计 usage
- **WHEN** 同一 attempt 多次报告累计 usage
- **THEN** 服务更新原 attempt 的已知值，不累加每次报告；进程恢复后也不重新累计原值，最终字段不因较晚缺省确认而降级

#### Scenario: 运行日志输出失败
- **WHEN** JSONL 业务提交正常，但运行 log 输出失败
- **THEN** 服务不因此重发请求或改写业务终态；JSONL 提交失败另按提交不明规则处理

#### Scenario: 只有部分字段最终确认
- **WHEN** input/output 已最终确认而缓存或 reasoning 未报告或仍临时
- **THEN** 保留完整总量及分项各自的未知/临时状态，不用业务成功替代计量确认
