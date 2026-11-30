## MODIFIED Requirements

### Requirement: 显式声明的配置面
SDK SHALL 通过统一的服务器级资源目录（Providers、Models、全局注册业务 `Tools`、可发现 `Skills`）与声明式 `Profile` 集合构建配置面，SHALL NOT 要求宿主按固定通道重复声明隔离配置。每个 `Profile` SHALL 显式声明模型引用、系统指令、允许的业务工具子集（含可选延迟加载列表 `deferredTools`）、`CompletionPolicy`、上下文压缩策略、子对话派生配额与三维执行预算，所有未注册的模型或工具引用 MUST 在装配期立即拒绝。

#### Scenario: 装配期拦截引用未注册业务工具的 Profile
- **WHEN** 宿主声明的 `Profile` 在 `tools` 列表中包含未在全局工具表注册的工具名
- **THEN** SDK 在服务装配期立即抛出结构化配置校验错误，拒绝启动无效配置

### Requirement: 会话默认选择的公开资源
创建 `Session` 或派生子 `Conversation` 时，宿主或父对话 SHALL 通过具名 `profileKey`（或内联 `Profile` 覆盖）指定目标对话的初始运行配置。根对话默认继承该 `Profile` 允许的业务工具与技能目录范围；子对话的有效业务工具上限 MUST 与父对话的 `birthTools` 求交并持久冻结。

#### Scenario: 具名 Profile 同时复用于根对话与受限子对话
- **WHEN** 全局定义具名 `Profile` `analyst`（声明工具 `A, B, C`），父对话仅拥有 `birthTools = [A, B]` 并以 `analyst` 派生子对话
- **THEN** 子对话成功绑定 `analyst` 的指令与完成策略，且其冻结的 `birthTools` 精确收敛为 `[A, B]`

### Requirement: 接纳边界固定配置
每当 `Conversation` 从 `'idle'` 接纳新一轮输入并冻结模型请求时，运行时 SHALL 原子固定本轮激活的 `Profile` 快照、模型目录身份、已准入工具集合（`activeBinding.tools`）与可见技能目录快照；运行途中外部重绑配置 SHALL NOT 污染已在途采样的冻结请求。

#### Scenario: 接纳后修改全局默认配置不影响当前在途轮次
- **WHEN** 对话接纳输入进入 `'active'` 采样后，宿主更新会话默认 `Profile` 指向另一模型
- **THEN** 当前在途采样保持接纳边界冻结的原模型与工具集直至安全边界切换

### Requirement: 配置选择基于有效工具交集
当宿主在创建或更新 `Conversation` 配置时提供可选工具子集覆盖，运行时 SHALL 将其与目标 `Profile.tools`（子对话还须与 `birthTools`）求交得到最终有效业务工具集；在轮次持久接纳时固定该有效工具集合供排队、重试与恢复沿用，且 SHALL NOT 开放由外部参数直接伪造或越权开启系统保留内置工具。

#### Scenario: 对话级工具覆盖自动收敛于 Profile 与 birthTools 交集
- **WHEN** 子对话 `birthTools` 为 `[A, B]`，宿主请求覆盖选择 `[B, C]`
- **THEN** 持久接纳的有效业务工具集精确固定为 `[B]`，`C` 不被激活
