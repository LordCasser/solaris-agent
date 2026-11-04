# loop_context.py

封装单轮宿主回调可用的调度来源、输入和 workflow 操作。输入来自已保存轮次，输出是对 request/investigate/save/finish 等流程操作的受限委托。它独立于 `round.py`，使应用回调不接触 timer 或 Journal；回调越过轮次期限、使用不匹配配置或引用未收尾调查必须失败。

## 边界示例

相同巡检代码可按 scheduledAt 查询本轮时间窗口。主机重启很晚时，使用原计划时间才能解释该轮证据；用恢复时的当前时间会将窗口偷偷前移。

[所属模块](README.md) · [示例文件](loop_context.py) · [相关现行合同](../../../../openspec/specs/loop-channel/spec.md)
