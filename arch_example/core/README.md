# 执行能力与单一提交边界

## 组件

- [execution](execution/README.md) 组合四种策略。
- [conversation](conversation/README.md) 推进具体 turn。
- [model](model/README.md) 管请求尝试。
- [tool](tool/README.md) 管外部动作和配对。
- [context](context/README.md) 生成模型上下文。
- [projection](surface/README.md) 生成 SDK 只读视图。

## 提交与等待

- records 是已提交事实的语义层。
- storage 管物理追加。
- session 在原资格和停止顺序上采用变更。
- core 的异步等待不持锁跨越远端 I/O，返回后必须复核原执行身份。
- 日志和观察事件不决定业务成功。

## 装配

- [__init__.py](__init__.py) 只组装这些组件。
- 它消费 definitions 的公开合同和宿主注入能力，使用 llm 做出向模型调用。
- 输出给使用方的是方法结果与异步事件。
- 宿主将这些 API 包装成自己的 AI 服务。
