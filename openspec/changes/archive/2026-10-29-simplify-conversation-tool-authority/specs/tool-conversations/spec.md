## ADDED Requirements

### Requirement: 全局注册与分层工具选择
SDK SHALL 提供全局用户 Tools/MCP 工具注册入口，公共配置称 registeredTools；各语言可采用惯用拼写。channel.tools SHALL 是该 channel 的用户工具上限，缺省为空。conversation.tools 省略 SHALL 继承 channel 全部用户工具，显式空集合 SHALL 禁用全部用户工具，显式列表 SHALL 与 channel 上限求交。全局注册本身不授予某个 conversation 调用权。未注册工具 SHALL 在装配时拒绝。MCP 继续按需安装并复用同一工具授权和证据执行路径。

最终工具 SHALL 是有效用户工具和 SDK 按场景注入的系统工具。系统保留名不接受用户注册；end 与生命周期工具仍受原完成协议、target、代数和控制归属约束。公开 conversation 配置 SHALL 不再接纳 modelTools；实际请求仍冻结当时提供的 schema，模型伪造未提供工具不得执行。

#### Scenario: 默认继承与显式空集合
- **WHEN** channel 允许 A/B，conversation 分别省略 tools 或声明 tools=[]
- **THEN** 前者可使用 A/B，后者无用户工具；适用的系统工具仍按原条件注入

#### Scenario: conversation 选择超过 channel
- **WHEN** 全局注册 A/B/C，channel 允许 A/B，conversation 选择 B/C
- **THEN** 有效用户工具仅 B，C 不进入请求也不得执行

#### Scenario: 无工具单次请求
- **WHEN** generation 或 workflow 直接 request 使用模型
- **THEN** 不因 channel 或其他 conversation 注册了工具而取得工具或创建 conversation

### Requirement: 配置选择与工具执行上下文
workflow SHALL 用 configurations 表达具名普通生成/调查配置，不定义独立 role 运行身份；持久执行选择 SHALL 可由 configurationKey 定位。工具执行上下文 SHALL 包含 configurationKey、generation、parentConversationId（根为 null），以及已有 session/conversation/turn/call 标识；这些信息不替代当前授权。

#### Scenario: 根与 child 执行同一注册工具
- **WHEN** 工具分别在根和 child 中执行
- **THEN** 上下文反映各自真实配置和归属，wrapper 不需依赖 role 字符串辨认执行位置
