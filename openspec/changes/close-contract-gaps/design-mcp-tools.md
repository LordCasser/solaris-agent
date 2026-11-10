# A·MCP:双路工具注册与重连刷新(实施设计)

用户决断(2026-11-10):工具注册两条路径——①用户自定义 toolcall(本地朴素形式,如 bash 工具;屏蔽三种公开 API 格式差异)②MCP 标准 client(加载对接外部 MCP server,Python 用 modelcontextprotocol/python-sdk **2.3.0**,TS/Rust 用各自最新官方 client SDK)。SDK 只需留好 toolcall 接口,使用者即可自行接入任何形式。**MCP 重连后定义变化是合理的:跟随变化**(用户断连 MCP 后手动刷新的场景),这修订了 tool-conversations「MCP 重连后定义变化」Scenario 原文"阻止该调用继续"的方向——先修订根合同再实现。

## 根合同修订(change delta:tool-conversations)

1. 「全局注册与分层工具选择」补双路:`registeredTools` 仍是唯一注册面;新增 `define_mcp_tools`(工厂,见下)作为第二来源,二者产物同为 ToolDefinition。SDK SHALL 提供本地工具工厂的朴素形式(`define_tool` 现状即可承载,补文档指引)且不泄漏 OpenAI/Anthropic/Google 三种 API 格式差异(toModel 已承担,现状合规)。
2. 「MCP 重连后定义变化」Scenario 改写:**WHEN** MCP server 断连后重连且工具 schema 变化,调用方显式刷新 **THEN** 注册面跟随新 schema;已冻结请求中的旧 schema 调用沿原冻结事实执行(不静默改用新参数);新增工具经刷新后可注册,移除工具在刷新后从可用面消失(channel.tools 求交不变)。
3. 明确 MCP client 依赖为可选:Python `mcp>=2.3.0,<3`、TS `@modelcontextprotocol/sdk`(peerDependency,随用随装)、Rust `rmcp`(workspace 可选 feature `mcp`,默认关闭);未安装时本地工具路径零依赖(既有 Scenario「未安装 MCP 时调用本机工具」不变)。

## 接口形状(三语言一致,拼写循惯例)

- **`define_mcp_tools(*, command: list[str], env?: mapping, name_prefix?: str)`** → `McpToolSource`(惰性):装配 `create_agent_server(mcp_sources=[...])` 时连接、list_tools、把每个 MCP tool 转成 ToolDefinition(见转换规则);连接失败=装配错误(同 invalid-channel 家族)。
- **转换规则**:name=`f"{prefix}{mcp_name}"`(prefix 缺省 `mcp_`;保留名冲突沿既有拒绝);parameters=MCP inputSchema(0.1.0 JSON schema 子集校验,超集字段拒绝并报明);execute=call_tool 调用(result text→content);sources=MCP server 标识+工具名;replay=unsafe(外部副作用)。parse=恒等(JSON object)。
- **刷新入口**:`server.refresh_mcp_tools(source)`(server 级,因 registeredTools 在装配期冻结):重连→重新 list→diff 后**重建注册面**:新 session 用新面;既有 session 的 channel.tools 求交结果自然反映(名字消失=不可派发,报 tool-not-allowed 既有语义);**已冻结请求不受影响**(工具 schema 随请求冻结,F5 既有不变量)。刷新失败(断连)→ 沿用旧面+返回错误,不半更新。
- **统一执行事实**:MCP 工具与本机工具同一 parse/授权(prepared)/预算/证据/配对/恢复路径——转换层只提供 ToolDefinition,不旁路执行链。「本机与 MCP 工具发生等价失败」语义天然成立(call_tool 超时/中断→stop-unknown 既有)。

## 验证

- 单元:转换规则(name/schema/parse/sources/replay)、保留名冲突、schema 超集拒绝。
- 集成:in-process MCP server(各语言 client SDK 自带的 testing 工具,如 python-sdk 的 `create_connected_server_and_client` 或内存 transport)——工具调用经真实执行事实路径(证据/配对/回执);断连→refresh 跟随 schema 变化(加/改/删工具);不刷新时旧面保持;已冻结请求旧 schema 照常执行;未装依赖时本地工具全绿(可选依赖证明)。
- 门禁:三语言全量+源码外消费(打包产物不含 mcp 依赖仍可跑本地工具;装依赖后 MCP 场景跑通)。

## 边界

- 不内建 MCP server(只做 client);不做自动重连/健康检查(刷新是显式动作);stdio transport 首版(sse/http 后续按需);MCP 的 resources/prompts 侧不接入(只有 tools)。
- 依赖锁定:Python `mcp==2.3.0` 用户指定;TS/Rust 在实现任务中查当时最新稳定版并在 lockfile 固定,README 登记版本。
