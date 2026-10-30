# 收敛 conversation 工具授权

## Why

SDK_REQUIREMENTS P0-1 已出现异构委派被 conversation-forbidden 拒绝。当前父工具选择、模型工具暴露与材料来源读取相互耦合，迫使应用为所有子调查开放工具并集。本 change 对应 W-07/W-08 与 C-01 的公共装配和授权边界；以本轮用户确认的全局注册、channel 上限与 conversation 选择替换旧 role/modelTools 模型。

## What Changes

- 全局用户工具注册入口明确为 registeredTools；MCP 经现有可选 adapter 提供同一注册工具，不新增插件容器。
- channel.tools 是用户工具上限，conversation.tools 省略继承该上限，显式空集合禁用用户工具，显式列表与 channel 求交；系统工具按执行场景注入。
- 删除公开 modelTools 与独立 role。workflow 使用 configurations 保存具名普通配置；持久配置选择以 configurationKey 表示，直接请求仍不创建 conversation。
- 委派目标按 channel/目标配置/原输入选择/当前授权获得工具，与父 conversation 自己的工具选择分开。
- 保留全部材料、ask/send 和摘要来源，按当前 read 授权读取；读取某工具产生的材料不要求能够执行该工具。
- 工具执行上下文增加配置选择、generation 和父 conversation 身份。

## Scope / Compatibility

前置为已归档的 add-supervised-delegation、harden-conversation-delegation 和 add-session-configuration。不包含 rebind、动态工具发现、角色切换或通用任务运行时。channel.tools 省略仍为空；generation 和 workflow 直接 request 保持无工具。

这是首次正式发布前 0.1.0 的明确破坏性调整，包和受影响共同 schema 仍为 0.1.0，不提供旧 API 别名或旧内部日志迁移。调用方更新 registeredTools/configurations 并删除 modelTools；原 selector 名字不变，旧日志的升级由后续受限 rebind 另行处理。根基线与 README 只在三语言验收后登记已交付。
