# safe_point.py

输入为 node 的 channel/checkpoint 事实、turn 状态和 delegation 父子收尾关系；输出是该 node 是否能安全 rewind 的判定及稳定 point 引用。session/read 列出点，session/rewind 在提交前再次验证。它与普通祖先解析拆开，因为“节点存在”不表示业务工作已闭合；活动 turn 或 child 已 end 但父 checkpoint 尚未采用时都不安全。若重放日志伪造 safe point，冷校验拒绝整个候选 session，避免旧调用在分叉后落到错误 head。

## 边界示例

父流程收到 child 的 end，但尚未校验候选、保存 checkpoint。这时已经有局部结束事实，仍不足以让用户从此处安全分支。

[所属模块](README.md) · [示例文件](safe_point.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
