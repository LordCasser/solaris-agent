# Solaris Agent for TypeScript

Node.js 24 或更新版本，以 ESM 提供原生 SDK。四类 channel、HTTP、工具/MCP 和阻塞压缩遵循根目录的[共同规格](../openspec/)。TypeScript 的实现约束见[语言层 OpenSpec](openspec/README.md)。

```sh
npm ci
npm test
npm run build
```

构建后 SDK 入口为 `dist/src/index.js`，包 exports 同时提供 TypeScript 类型声明。在本 package 内可用 `import { createAgentServer, defineGenerationChannel } from 'solaris-agent'`；其他本地应用可以依赖本目录。`npm pack` 会先构建。当前包不发布到公共 registry。

仅使用 core、HTTP 和模型协议时，不需要安装 MCP 客户端。MCP 单独从 `solaris-agent/mcp` 导入；使用它的应用先显式安装可选 peer：

```sh
npm install @modelcontextprotocol/client@2.3.1
```

```ts
import { createAgentServer, defineTool } from 'solaris-agent';
import { defineMcpTool } from 'solaris-agent/mcp';
import type { McpToolConfig } from 'solaris-agent/mcp';
```

`defineMcpTool` 与 `McpToolConfig` 不再由根入口导出。仓库开发时 `npm ci` 会安装 MCP 开发依赖；消费 tarball 或裁剪生产依赖时，可选 peer 不会自动安装。

从仓库根目录执行时，先 `cd typescript`。`npm run build` 后运行 `node dist/examples/main.js` 启动最小 `text` channel 演示（`examples/main.ts` 不属于 SDK 包产物）；业务应用自行提供 channel、认证授权与工具。

workflow、interactive 及复用 workflow 的 loop 可配置 `delegation: { targets, maxGeneration, maxChildren }`。targets 的每个 conversation 配置必须有 end schema。模型使用内建 create/observe/cancel 管理并行 child，通过 `conversation_message` 的 ask/send 问询和补充材料；observe 可按同树 conversation ID 等待，运行时会拒绝等待环，等待期间不调用模型。API 示例与验证见[开发指南](docs/development.md)，权限和恢复语义见[共同合同](../openspec/specs/conversation-delegation/spec.md)。

## 当前 SDK 能力

宿主通过 `ServerOptions.registeredTools` 注册 native/MCP 工具；channel 的 `tools` 给出可用名称上限，conversation 的显式选择与上限求交。interactive conversation 使用 `conversation` 配置；workflow 与 loop 使用 `execute.configurations` 和 `configurationKey`。旧 `roles`/`modelTools` 形态不属于当前 API。工具权限按当前调用与来源检查，child 可按目标配置取得自身工具；读取已保存事实仍需当前 read 授权。

`createSession` 创建或幂等打开已有 ID，metadata 只在首次初始化时保存；`openSession` 仅打开既有 session，不创建缺失目录或恢复工作。宿主显式调用 `recover()` 恢复已加载的 session；解除实现或授权阻塞后也可显式调用 `session.resume()`。`deleteSession` 仅接受静止 session，完成后旧句柄失效，同 ID 可重新创建。interactive 可在允许的安全点通过 `session.rebind({expectedHead, implementationHash})` 更新后续输入的实现绑定。运行时对数据卷取得 OS 级 SQLite 独占锁，持有至 sessions 和 Journal 关闭；完整 Journal 提交仍不是 `fsync` 断电保证。

读取 API 包括 `findInput`、`messages`、`response`、`context`、`activity`、`toolFacts` 与 `readToolValue`。`watch()` 可按 requestId 观察 input，也可观察 session activity；delta 保留 request、attempt、conversation 和 turn 身份。`Submission.wait()` 只等待原输入结果，传入的 `AbortSignal` 结束观察，不取消执行。workflow `execute.progress` 将 checkpoint 投影为持久 input progress；它是状态投影，不新增进度事件账本。

模型 reasoning 以有序 `text`/`reasoning` blocks 保存并经观察流传递；公开响应的 `text` 仍只有可见正文。Journal 物理编码将规范化响应 blocks/tool calls 存入 artifact 并从关联历史行引用；大型解析工具参数与证据也可引用 artifact，均受 channel `maxArtifactBytes` 限制。分页事实读取只返回边界内已闭合调用，并按当前来源与工具资源授权；完整 API、文件边界、恢复和失败规则见[架构说明](docs/architecture.md)及[原生运行时规格](openspec/specs/native-runtime/spec.md)。

- [架构细节](docs/architecture.md)：真实模块、结构类型与回调、Promise 调度、取消、Node 存储及依赖边界。
- [开发与验证](docs/development.md)：BYOK 环境变量、SDK 装配、HTTP、Docker、故障验证入口及历史联调记录。
- [三语言宏观架构](../docs/design/README.md)与[实现矩阵](../docs/implementation-matrix.md)：共同职责和逐语言进度。
- [TypeScript 文档索引](docs/README.md)：按配置、恢复、读取、执行与验证定位实现细节。

各语言按同一行为规格验收，持久化编码是实现细节，不承诺互开数据卷。历史 TypeScript 验收不表示其他语言已经通过。

## SDK 边界与 0.1.0 初始版本

`createAgentServer(options)` 返回冻结的宿主句柄，只含 `createSession`、`openSession`、`listSessions`、`deleteSession`、`recover` 和 `close`。创建可带 JSON object metadata；获准的 session view/list 会返回首次保存的值，重试不会覆盖。`deleteSession` 只删除当前获准且没有未完成工作的 session。根入口的 `AgentServer`、`Session`、`Submission` 是类型；服务必须通过工厂创建。运行时 Map、并发许可、配置和关闭状态属于实现细节，不可通过 SDK 句柄访问。`ServerOptions` 在创建时浅复制并冻结；之后替换调用方 options 的字段不会改变已创建服务，channel 与 provider 的数据定义另按既有校验和冻结流程处理。

这是 TypeScript SDK 0.1.0 初始版本的公共边界，不代表已有正式版本或需要用户执行兼容迁移。调用方通过 `createAgentServer(options)` 创建服务，并使用上述六个服务器操作；Session 和 Submission 由公开工厂产生。共同 HTTP 与执行语义不因此变化，也不新增 schema 或 HTTP 版本字段。

## 模型身份与 session 用量

通过 `ServerOptions.providers` 注册 `Provider`；generation/普通对话配置的 model 与授权 `Access.model` 使用精确 `providerId/modelId` 字符串。目录项可声明 `wireModelId`，发送名称与选择身份分别冻结。`Session.usage({requestId?,investigationRef?})` 与 HTTP usage 端点返回 token Metric、最终字段覆盖、缓存命中率及按模型/用途分组；未知值为 null。自定义 `ProviderProtocol` 使用 `finalFields` 逐字段确认 usage。示例、旧卷切换及完整边界见[模型与用量](docs/model-identity-and-usage.md)。
