# react_loop.py · 按已提交事实决定下一步

读当前 turn、已冻结请求、已配对的 call 以及 pending 消息。若有待结算批次，请 [工具批次](../tool/README.md) 处理；若可继续采样，委托 [上下文](../context/README.md) 和 [sampler](../model/README.md)；若满足完成条件，先核对子项和待消费材料，再提交终态。循环在外部等待后回到原 session 的资格检查。interactive 主回答可随输入完成；调查须沿 end 候选返回给 workflow。这个文件属于所有实际运行工具循环的 conversation。generation 和 workflow 的无工具直接请求走 sampler，均省去这个循环。

## 边界示例

模型返回带工具调用的完整响应后，应在工具批次闭合后才发出下一请求。若只等某一个工具回执，剩余调用就会成为悬空的 assistant/tool 配对。

关联职责：[core/tool/receipt.py](../tool/receipt.md) · [core/conversation/inbox.py](inbox.md) · [channel/workflow/investigate.py](../execution/workflow/investigate.md)。

[所属模块](README.md) · [示例文件](react_loop.py) · [相关现行合同](../../../openspec/specs/conversation-delegation/spec.md)
