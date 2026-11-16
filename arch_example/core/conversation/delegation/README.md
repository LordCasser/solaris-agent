# 委派与同树通信

## 边界

- interactive 的主 conversation 和 workflow 发起的调查都是第 0 代。
- 二者都可以在已配置 delegation 的前提下，通过系统 ToolCall 创建 child；loop 的调查复用相同机制。
- child 是同一个 session、同一个外部输入下独立推进的 conversation，拥有自己的历史、工具集和结束条件。
- 一棵树内的模型请求可以并发；父和子采用结果时仍须经过一个 session 的串行提交边界。
- 生成或直接请求没有 conversation 工具循环，也就没有委派入口。

[共同合同](../../../../openspec/specs/conversation-delegation/spec.md) · [conversation 的继续条件](../README.md)

## 每个文件处理哪一部分

### [create_child.py](create_child.py) · 建立可恢复的监督关系

从原 ToolCall 确定父 turn、所属输入和调用资格，从冻结的 targets 中取得模型指定的目标定义。 [文件设计](create_child.md)

### [observe.py](observe.py) · 等待已经存在的工作

不传目标时观察当前 turn 的直属 child；显式 ID 可在同输入、同有效归属树内选择目标。 [文件设计](observe.md)

### [wait_graph.py](wait_graph.py) · 裁决候选等待能否接纳

输入为同一提交视图下尚在等待的 observe 调用、父必须等未收尾 child 的隐式依赖，以及这次希望等待的目标。 [文件设计](wait_graph.md)

### [cancel_child.py](cancel_child.py) · 局部取消的控制范围

由创建方的当前 turn 定位直属 child，保存停止决定并向该 child 的后代传递，再等待受控本地调用收尾。 [文件设计](cancel_child.md)

### [join_children.py](join_children.py) · 父级成功提交的前置条件

业务模型输出“完成”时，读取本 turn 创建的子项，等待它们连同未完成的本地工作收尾，再回到提交边界复核原 turn、期限和待收消息。 [文件设计](join_children.md)

### [message.py](message.py) · 统一的通信工具入口

conversation_message 的 mode 选择 ask 或 send。 [文件设计](message.md)

### [ask.py](ask.py) · 在目标闭合快照上独立问答

从同一闭合历史边界确定目标材料与原始来源，追加本次问题，构造无工具请求。 [文件设计](ask.md)

### [send.py](send.py) · 让接纳回执与接收事实同时成立

一次 send 的稳定消息身份来自原 callRef。 [文件设计](send.md)

## 三次容易混淆的等待

| 调用 | 等什么 | 是否使用模型 | 返回后还可能有什么工作 |
|---|---|---|---|
| create | 原子创建批次持久接纳 | 创建动作本身无需采样 | child 的模型和工具可继续运行 |
| observe(wait) | 目标状态变化、满足条件或 caller 收到消息等 | 挂起原调用，无新增模型 attempt | 返回的 working 摘要不等于目标已成功 |
| ask | 独立问题的冻结请求产生可交付回答 | 消耗发送方模型额度及许可 | 目标原 turn 仍可等待或继续执行 |

## 一个重启例

- 父调查创建 A/B，用 send 把 A 发现的来源交给 B。
- 若进程在 send 接纳后退出，重开读取原调用与 B 的收件事实。
- 显式恢复后，B 在安全边界处理消息；若来源已经撤权，就按原来源授权规则处理，不能把“过去已接纳”解释为许可仍然有效。
- 若 B 已读且 consumed 已提交，恢复只继续 B 的下一请求。
- 父级的观察等待从原 ToolCall 重新挂起；最终由 workflow 决定是否采用调查产物。

## 核对入口

- 核对实现可从 Python 的 dispatch、consume、observe 与委派用量用例入手。
- 完整的异常分支以共同合同和执行设计为准。

[Python 委派实现](../../../../python/src/solaris_agent/core/execution/_delegation.py) · [委派用量用例](../../../../python/tests/test_delegation_usage.py) · [对话通信](../../../../docs/design/runtime/12-agent-communication.md) · [等待合同用例](../../../../scripts/conversation-wait-fixture.md)

[上一级模块](../README.md) · [完整文件索引](../../../DIRECTORY.md)
