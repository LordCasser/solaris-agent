## MODIFIED Requirements

### Requirement: end 独占批次并保留全部配对

end SHALL 独占一个工具批次。服务 SHALL 在该批次任何工具派发前识别混合或多个 end，为每个已接纳调用提交明确未执行的错误回执，不执行该批次的外部动作，也不静默遗漏调用；后续纠正仍消耗原额度。其他工具批次缺省串行，宿主显式声明 `limits.maxConcurrentTools` 时按 [tool-conversations](../../../../specs/tool-conversations/spec.md) 的有界分组、持久派发和原序回执合同执行。

#### Scenario: end 与取证工具出现在同一批次
- **WHEN** 模型同时请求 end 和一个普通本机或 MCP 工具
- **THEN** 两个调用均取得未执行错误回执，不产生候选成功或外部工具副作用，模型可在原额度内纠正

#### Scenario: 同批提出多个 end
- **WHEN** 模型在同一批次提交多个 end 候选
- **THEN** 全部按无效批次配对收尾，不选择第一个或最后一个候选作为成功
