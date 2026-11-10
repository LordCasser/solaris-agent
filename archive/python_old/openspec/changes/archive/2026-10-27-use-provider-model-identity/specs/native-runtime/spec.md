## ADDED Requirements

### Requirement: Python provider 目录与请求模型身份

Python SHALL 以 providers 注册唯一模型接入配置，角色 model SHALL 为精确 provider/model 字符串；目录 id 与可选 wireModelId 分离，不保留旧模型选择或并行接入注册入口。原 request.model、授权 access.model SHALL 保留完整 key，payload.model SHALL 使用锁定 wire。原请求身份与角色 provider 配置 SHALL 沿原 JSONL 与恢复检查保存，不从响应或当前默认目录重解析。

#### Scenario: 相同 wire 的不同目录 key
- **WHEN** 两个 provider 或目录项配置相同 wireModelId
- **THEN** Python 独立选择与授权各 key，发送对应 wire，持久请求仍保留原 selected key

#### Scenario: 目录变化与只读重开
- **WHEN** 原执行保存后，同 key 接入配置改变或目录不可用
- **THEN** 恢复不改用新配置；获准的只读句柄仍可访问原身份，旧格式不补造身份

## MODIFIED Requirements

### Requirement: Python SDK 公开边界与装配隔离

Python SDK SHALL 以工厂、session/submission/workflow 操作及明确适配入口提供公开调用面；`AgentServer` 的运行态、装配映射和生命周期辅助 SHALL 使用单下划线私有命名约定。server 构造 SHALL 独立复制 channel 配置、tool spec 与 provider JSON，工具参数校验器 SHALL 不与公开 spec 共享可变 schema。SDK 不得声称能隔离或复制宿主回调闭包；实现代码及其摘要仍由宿主负责。该边界不构成 Python 反射机制下的安全沙箱。

#### Scenario: 宿主修改已传入的定义对象
- **WHEN** channel/tool/provider 对象已交给 server 构造，宿主随后修改原 JSON 定义
- **THEN** 已装配实例与持久快照仍使用构造时复制的定义

#### Scenario: 修改公开工具 spec 的 schema
- **WHEN** 宿主修改 `Tool.spec` 中的参数 schema
- **THEN** 已创建工具的参数 validator 保持其独立 schema，不随公开 spec 的嵌套可变对象变化
