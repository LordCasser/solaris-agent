# wait_graph.py · 裁决候选等待能否接纳

输入为同一提交视图下尚在等待的 observe 调用、父必须等未收尾 child 的隐式依赖，以及这次希望等待的目标。输出是可否挂起原调用。兄弟 A 和 B 同时等待对方，或 child 等待最终必须等它的父级，都能形成环。检查与首次接纳等待共用提交次序；拒绝表现为该工具的 wait-deadlock 及可披露的详情。图随原事实派生，单独写一份持久边表会在消息唤醒、结束及恢复时引入第二套需要核对的状态。

## 边界示例

A 等 B 时，B 紧接着等待 A，即使两个调用在锁外都看到对方“还没等”，锁内也只能接纳一个会阻塞的等待。失败的一方仍能处理自己的一般工具错误。

关联职责：[core/conversation/delegation/observe.py](observe.md)。

[所属模块](README.md) · [示例文件](wait_graph.py) · [相关现行合同](../../../../openspec/specs/conversation-delegation/spec.md)
