# PRD：模型身份与用量统计

不同模型供应商可能提供同名的模型，同一供应商下也可能配置多个指向相同远端 `wireModelId` 但拥有不同服务地址、凭证或权限范围的目录项。若仅按供应商响应中的模型名称字符串合并记录，会混淆调用归属、权限边界与成本核算。此外，供应商未报告缓存字段与缓存命中为 0 具有完全不同的含义，不能将缺失值填零后计算命中率。

Solaris Agent 通过 M-01 至 M-03 规范模型身份与请求冻结，通过 U-01 至 U-05 规范逐字段确认的 token 与缓存用量统计（共同规格见 [model-catalog](../../openspec/specs/model-catalog/spec.md) 与 [usage-statistics](../../openspec/specs/usage-statistics/spec.md)）。

## 功能需求（M-01 至 M-03、U-01 至 U-05）

| 编号 | 需求描述 | 当前实现与可观察行为 |
|---|---|---|
| M-01 | 模型选择、权限检查、请求冻结与用量统计统一使用完整的 `providerId/modelId` 复合标识 | 服务装配时声明唯一 `providers` 目录，包含服务地址、认证方式与下属模型参数，不维护第二套分裂的模型注册表 |
| M-02 | 目录标识（`providerId/modelId`）与发往远端协议的 `wireModelId` 解耦 | 运行时严格按完整 `providerId/modelId` 精确查找，不按裸模型名、响应中的模型别名或默认 provider 模糊回退；多个目录项可共享同一个 `wireModelId` |
| M-03 | 准备模型请求时冻结选定的 `providerId/modelId`、窗口参数与上下文材料来源 | 重试、恢复与事后读取均沿用冻结请求上的原始模型身份与材料集合，不受后续默认配置变更或目录移除影响 |
| U-01 | `input` 与 `output` 表示完整输入/输出 token 数，`cacheRead`、`cacheWrite`、`reasoning` 作为对应分项记录 | 分项不重复计入总量；供应商未报告的字段保持未知（`null` / 缺失），不将未知字段补为 0，也不将发送前的窗口预算估值写入已观测 `usage` |
| U-02 | 同一 attempt 流式过程中的累计 usage 快照按字段覆盖更新，并在终态记录逐字段确认集合（`finalFields`） | 网络重试产生新的 attempt 并独立计量；失败、取消、停止未知（`stop-unknown`）或进程中断前已观测到的用量保留，不会因请求未完成而被清零 |
| U-03 | 缓存命中率（`cacheReadRatio`）仅在同时具备已确认 `input > 0` 与已确认 `cacheRead` 的 attempt 集合上计算 | 同时输出纳入计算的 token 覆盖率与 attempt 覆盖率；`cacheWrite` 缺失不影响 `cacheRead` 命中率统计 |
| U-04 | 支持按会话（`session`）、外部输入（`input`）、对话（`conversation`）或单轮（`turn`）范围只读查询用量 | 统计结果同时提供汇总总量、按 `providerId/modelId` 分组明细以及按调用角色（`answer` 主回答、`summary` 压缩摘要、`ask` 快照问答）分组明细；查询操作包含基础 `read` 权限检查且不触发任何采样或写入 |
| U-05 | 三套原生 SDK 的数值累加、安全整数边界、排序与未知字段语义保持一致 | 所有聚合基于 Journal 已提交的 attempt 记录计算；缓存命中的输入 token 仍占用模型上下文窗口，不能在窗口预算检查时将其扣除 |

## 相邻只读入口与范围边界

1. **原请求上下文预算与完整响应查询**：会话提供按 `requestRef` 查询发送前冻结的上下文窗口预算（`context`：模型窗口、输入估值、输出预留、headroom、剩余空间）以及已采用的完整模型响应（`response`：文本、停止原因、有序 `reasoning`/`text` 块）。这两项查询与供应商实际报告的 `usage` 相互独立。
2. **指标边界**：本模块中的缓存统计仅指模型供应商在响应中报告的 `cacheRead`/`cacheWrite` token 数量，不包含远端推理集群的 GPU 显存驻留时长、物理 KV 块淘汰原因或财务账单金额。跨会话的时间窗口汇总报表（C-10）及基于缓存统计自动调整预算估算（C-12）属于后续候选能力（见 [交付记录](delivery-plan.md)）。
