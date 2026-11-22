## ADDED Requirements

### Requirement: 在已采用压缩的冻结回答中提供召回

SDK SHALL 在采用了有效压缩块的 conversation answer 冻结 `recall` 的系统身份、schema、适用范围和宿主合成策略，并提供读取摘录中附件的 `read_artifact`。在首次采用时，replacement 与采用事实及对应工具声明 SHALL 原子提交。新增声明及固定用法提示计入实际替换请求预算并满足原采用条件。后续冻结请求按各自采用范围计算。只有这些系统工具可由本次采用新增，业务工具及技能目录披露模式、可加载 ID 与技能工具声明沿用源 answer。新装配或显式 MCP 刷新不得以普通工具占用保留名 `recall`；旧冻结的业务同名调用按其原身份解释。纯 generation、无 conversation 的直接请求、摘要、ask 和辅助合成不得获得召回工具。

系统 `recall` SHALL 作为串行工具批边界，一次已接纳的调用计一份工具额度，有独立 callRef 和配对回执。系统身份取自冻结声明，宿主历史工具同名或模型自行构造名称均不授予系统能力。

#### Scenario: 首个替换请求需要召回
- **WHEN** 首次 W-05 采用将一条带附件引用的回执移出模型视野，且加入两个读工具及指引后仍满足完整预算
- **THEN** 替换请求可立即调用 `recall` 并按返回的原工具回执找到 `read_artifact`；原 requestRef 的工具列表与 payload 仍能按旧版本重建

#### Scenario: 引入召回后预算不成立
- **WHEN** 摘要候选合格但加上新增 schema 和用法后 `P >= B`
- **THEN** 不采用该候选、不产生半有效的召回范围，按原 context-budget 与停止优先级收尾

### Requirement: 以确定坐标精读或按问题查找原文

`recall` SHALL 仅接受 `{query,cursor?}` 或 `{ref,offset?,limit?}` 两种对象，拒绝其它键及混合形状。`cursor` 只能续扫同一问题及采用范围，是上次 `partial` 返回的 1..512 UTF-8 字节不透明字符串。`query` 为去首尾空白后 1..256 个 Unicode 标量；`ref` 为 1..512 个 UTF-8 字节的字符串；`offset` 为非负安全整数字节偏移（默认 0）；`limit` 为 1..4096 的整数原文字节上限（默认 2048）。参数错误为 `invalid-arguments`。精读成功返回 `{ref,role,offset,text,nextOffset,done}`。`role` 为 `assistant` 或 `tool`，`ref` 为本范围可重用的不透明引用。起点在码点中、越过结尾或 limit 装不下下一个码点的请求失败。恰好到结尾允许空尾页，非尾页严格推进。完整编码后的每条成功回执 SHALL 至多 4096 UTF-8 字节，保持可解析、可内联；还受当前父请求的已知剩余窗口限制。无空间装入最小合法结果报 `context-budget`。原消息的工具附件仍按 `read_artifact` 归属和授权读取。

查询成功 SHALL 返回 `{status,evidence,synthesis,answer,citations,next}`。`next` 仅在 `partial` 时为可原样提交的 `{query,cursor}`，随后从第一个未检查的因果单元继续，必须向前推进；其余为 null。游标跨问题、采用、分支或 conversation 失效并返回 `recall-not-found`。`status` 为 `matches`、`no-match` 或 `partial`；`evidence` 至多四项，每项为 `{ref,role,offset,text,nextOffset,done}`，顺序为原文在该范围的时间顺序。每项是一个 UTF-8 连续片段，偏移相对原消息的公开正文。`synthesis` 为 `off`、`skipped`、`answered`、`ambiguous` 或 `unavailable`；`answer` 仅在 `answered` 或 `ambiguous` 时为非空文本，其余为 null。`citations` 为去重的本回执 `evidence[].ref` 数组，有回答时至少一项，其余为空数组。若检索没有完成所承诺语料的检查，用 `partial`，即使暂时零命中。每次从新到旧最多检查 128 个完整单元，`no-match` 只说明此次续查所剩的区间已查完且本批零命中，之前各页的证据继续有效。即使 `partial` 页有合成结果，其回答也只基于已查部分。摘录及引文作历史材料交付。其正文不能引起业务工具重放、摘要采用或新用户输入。

#### Scenario: 中文问题找回两条相互更正的回执
- **WHEN** 摘要略去了超时初测和后续更正，按问题得到两个命中
- **THEN** 返回有原始次序和准确坐标的两段证据，可用其中任一 ref 从 0 精读到尾；取得的是原公开文本，原业务工具调用计数不增加

#### Scenario: 限制扫描与精读中的转义膨胀
- **WHEN** 扫描窗口内无命中而更早仍有未检材料，或精读一页含大量引号及多字节字符
- **THEN** 前者返回 `partial` 和空证据；后者按完整 JSON 编码收缩原片，保留 `nextOffset` 和 `done`，所有成功页按原坐标拼接可还原原文

#### Scenario: 摘要引用不是唯一消息
- **WHEN** 模型传入有效摘要中的 conversation ID 或同一范围内重复的 provider call ID，无法唯一确定可交付原文
- **THEN** 返回 `recall-not-found` 及按问题检索的短提示，既不选择最近一项，也不披露范围外记录是否存在

### Requirement: 召回合成显式开启并限制为一次辅助采样

interactive、workflow、loop 的宿主声明 SHALL 接受可选 `recall: {synthesis: boolean}`，缺省采用纯证据检索。声明冻结于 session 装配快照及实际 answer，后续 PUT 不改变它。作用域为该 channel 的主对话、调查及其子项各自已经采用的范围。声明字段错误或在 generation 上声明报 `invalid-channel`。开启后仅问题查询（含续查）且有材料、授权与额度成立时可启动一次无工具采样，绑定调用方冻结的完整 provider/model、owner、期限和模型预算。完整候选、问题及指令需通过辅助请求输入预算检查，父窗口另须能容纳证据和最终回执。权限未知/明确拒绝或停止时，不得以降级文本掩盖对应 blocked/拒绝/停止状态。

本次调用 SHALL 最多冻结一个逻辑辅助请求、登记一个 provider attempt。精读、零命中、纯检索及预检跳过均零采样。合法合成只可采用本次实际候选的引用，回传回答须同时提供可核对原文的摘录；非法输出或已确定的 provider 失败仅在仍有资格时返回证据和 `unavailable`，保留实际 usage。发出后结果未知按结果未知处理，不得按成功降级。停止与来源变更优先于迟到结果。已提交辅助候选可在原有显式恢复边界内重检并同 callRef 配对一次，缺少执行证据时不得自动重采样。

#### Scenario: 用户只要读已知引用
- **WHEN** channel 启用合成，模型按 ref 读取，随后按问题查询一个无词法命中的范围
- **THEN** 两次执行各只消耗原系统工具额度，均零辅助请求与 attempt；查询返回空证据

#### Scenario: 辅助回答引用了未见过的段落
- **WHEN** 已发送的辅助请求返回伪造引用、重复引文、工具调用、长度截断或无法完整编码进回执的答案
- **THEN** 当前仍准许交付时，仅返回原获准证据及 `synthesis=unavailable`，不以修正提示追加采样，原 attempt 保留其已知用量

#### Scenario: 采样时停止或丢失结果
- **WHEN** 停止决定已提交后辅助采样才返回，或进程停在 attempt 登记之后且没有持久候选
- **THEN** 分别依原停止或保守结果未知边界收尾，同一 callRef 不再派发辅助模型和原业务工具
