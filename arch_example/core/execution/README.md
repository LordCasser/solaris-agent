# 执行编排

## 主驱动

- [driver.py](driver.py) 是 session 主工作的选择与启动入口。
- admission 先提交输入，再通知 driver。
- resume 先重建原状态，再请求推进。
- loop 先按时间生成可信输入，通过同一个接纳和提交边界后再推进。
- 每个 session 的有效主工作和其 epoch 由 session/state 管理。

## 四类策略

四类策略分别位于 [generation](generation/README.md)、[workflow](workflow/README.md)、[interactive](interactive/README.md)、[loop](loop/README.md)。

- generation 直接采样。
- workflow 运行宿主 checkpoint 回调。
- interactive 把一项输入纳入持续主 conversation。
- loop 管固定节拍并复用 workflow。
- 它们消费 definitions 的声明，而非各自定义另一套作者 API。

## 并行与采用

- 实际调查和交互 turn 由 [conversation/react_loop](../conversation/README.md) 推进。
- 受监督 child 可有独立的本地任务并行执行，仍使用原输入的停止、期限与提交资格。
- “主 driver 唯一”不能被解释成所有 conversation 的网络 I/O 全部串行。
- 模型成功结果、工具证据、调查 end 和程序完成分别有自己的采用者。
- 一次 await 返回后继续操作前，按原对象和 epoch 复查，停止优先。
- 读取和退出 watch 不调用 driver。

[session](../../session/README.md) · [当前 Python 驱动](../../../python/src/solaris_agent/core/execution/_driver.py)
