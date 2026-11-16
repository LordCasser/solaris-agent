# 模型请求生命周期

## 文件

- [request.py](request.py) 固定一次逻辑模型操作的归属、用途、模型、payload 和预算。
- [attempt.py](attempt.py) 记录一次真实调用准备的尝试及用量。
- [sample.py](sample.py) 负责资格、许可、当次凭证、attempt 登记、流消费、完整结果与有限重试的执行路径。

## 凭证、重试与预览

- 凭证解析失败在当前 Python 路径进入 blocked，实际 attempt 登记在成功取得凭证和复核资格之后。
- 重试不换逻辑 request，不刷新原期限。
- 协议只发送一次，禁止隐藏重发绕过 attempt 计量。
- 临时流缓冲归本次调用，本地 preview 不成为持久回答。

## 用量确认

- [usage_confirmation.py](usage_confirmation.py) 校验累计字段和 finalFields，数值与确认集同批更新原 attempt。
- 聚合读取在 [projection/usage](../surface/usage/README.md)，不能从只读统计入口写回用量或推断缺失值。
- 相同字段最终确认后再出现冲突值要拒绝，传输完成本身不补出最终数字。

## 无独立占位的说明

- 本目录现有 retry.md、result.md、stream_attempt.md 解释 sample 内的规则和局部流状态。
- 它们没有对应独立 Python 实现占位，不能据 Markdown 数量再增加状态 owner。

[用量合同](../../../openspec/specs/usage-statistics/spec.md) · [单次 wire 边界](../../llm/README.md)
