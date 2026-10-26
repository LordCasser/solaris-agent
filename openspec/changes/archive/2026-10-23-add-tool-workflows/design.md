## Context

前置 generation 已验证持久输入、单次模型请求和恢复。本增量引入 [第 3 章](../../../../docs/design/service/03-channels.md) 的普通 workflow，以及 [第 5 章](../../../../docs/design/runtime/05-conversations.md) 的调查 conversation；暂不启用 plannedInvestigation 或模型 delegate。

## Goals / Non-Goals

一个无中途输入的流程可以请求分析、创建一次受限调查、保存结论并生成最终报告。只有需要工具循环的调查创建 conversation；规划或汇总保持直接请求。没有独立主 conversation、通用 task 或 workflow DSL。

## Decisions

1. 复用 session 的串行提交、sampler、授权和有限收尾。调查 child、唯一 included 输入和初始 turn 同批创建；按流程 submissionId/key 找回，不等待未来输入。
2. 工具参数、调用标记、证据和模型投影使用原 callRef。先保存证据再格式化，最终回执配对后才能继续模型。首批工具串行；配置启用未实现的 parallel/delegate/communication 时明确拒绝。
3. MCP 连接绑定实际服务器、工具身份及锁定 schema；重连重新核对，未发送与可能已发送分别处理。默认工具不允许未知结果后再次执行，只有明确 safe 且其他条件均满足才允许；不凭只读提示推断安全。
4. 工具正文有界，大结果保存为受限不可变附件；需要读取时通过已授权的具体工具读取，不预建通用文件服务。
5. 沿用 [第 8 章](../../../../docs/design/runtime/08-context-budget.md) 的完整输入估值和输出预留，每次模型调用前检查。超限或 endpoint 返回 context-overflow 时明确结束调查，不按网络错误反复重试，不删除历史、工具配对或输入约束。阻塞摘要在 W-05 单独实现；本 change 不预建 sideband、摘要请求或采用检查点。
6. workflow 使用 initial/advance 和绑定流程的 request/investigate/save/finish。阶段串行，当前直接请求或 child 未全部收尾不能推进；progress 是持久检查点的公开投影。外部观察不订阅内部模型正文流，只有已提交的获准进度和最终结果进入 workflow SSE。

实现使用原 session 的一个执行循环和同一 main.jsonl。MCP 采用官方客户端，逐次建立并核验 Streamable HTTP 连接；JSON Schema 由 Ajv 校验，不自建协议栈或校验器。工具使用声明的 sources 参与资源授权，已保存证据的来源保守地约束整个 session。read_artifact 在 P1 只开放本 conversation 已终结工具的附件，未实现固定材料附件或跨对话交付。SDK 返回值、默认额度和装配示例见[开发文档](../../../../typescript/docs/development.md#固定-workflow)。

## Failure and Recovery

工具已有证据则不再执行；可能已产生外部动作但没有结果时按 safe/never 处理，不能承诺远端恰好一次。取消从流程沿创建归属传播，即使 child 尚未开始或业务实现缺失也能通用收尾。成功提交与停止顺序沿用原合同。

恢复从模型、工具或流程检查点继续，不读取旧进程 Promise，不重置期限或预算。调查回答只在已收尾后交给流程校验，阶段结论保存成功后才推进。

## Risks / Trade-offs

P1 验证固定流程，不能对外宣称动态计划已经实现。串行批次牺牲并行速度，先降低恢复和外部副作用的验证范围。长调查可能因预算失败，这属于本阶段的明确限制；启用摘要前另验收 W-05。真实告警正确率仍待业务材料。
