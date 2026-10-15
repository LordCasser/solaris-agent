# Pi 的分层包与两套扩展接口

固定版本：`9a3ca68bda4db67efc506ec114bffe64635e8569`。主要区别不是 TypeScript 与 Rust，而是 Pi 将模型 API、普通 agent loop、终端 coding-agent、durable harness 分成可分别消费的包。尤其要避免把 coding-agent 的函数扩展当成 Durable 的 Extension。

## 1 实际模块树与 package 依赖

```text
packages/
  ai/src/                         # 模型协议、provider、模型目录
  agent/src/{agent,agent-loop,types,index}.ts
  coding-agent/src/
    core/extensions/{types,loader,runner}.ts
    core/session-manager.ts
    core/sdk.ts
    modes/
  durable/src/
    index.ts
    types.ts                      # records、Storage、Task、Doc 契约
    tasks.ts
    documents.ts
    entries.ts
    session/{session,transaction,forks,observation}.ts
    harness/
      {harness,scheduler,registry,define,types}.ts
      {agent,prompt,context,generation,tool,compaction}.ts
      {submissions,inbox,task-graph,live,view}.ts
    env/{index,node}.ts
    tools/{index,read,write,edit,bash}.ts
    storage/
      memory.ts
      jsonl/{index,node}.ts
      sqlite/{index,node,cloudflare}.ts
    testing/{index,types,runner,storage-conformance,env-conformance}.ts
  chord/src/
```

包清单表明：

- `pi-agent-core` 依赖 `pi-ai` 与 TypeBox。[packages/agent/package.json:1–29](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/package.json#L1-L29)
- `pi-coding-agent` 依赖 agent-core、ai、codemode、mcp、tui 等。[packages/coding-agent/package.json:43–73](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/package.json#L43-L73)
- **`pi-durable` 直接依赖 chord、pi-ai、pi-codemode 等，不依赖 pi-agent-core。** 所以不能画成 ai → agent-core → durable 的必经链，也不能将 agent-core 的内存状态合同当 Durable 恢复合同。[packages/durable/package.json:145–156](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/package.json#L145-L156)

`pi-ai` 提供根入口和 `./models`、`./providers/*`、`./api/*` 等子路径；Durable 则显式暴露 env、tools、storage 各 backend/平台 adapter 及 testing 子路径。平台适配与核心在同一包内按 export subpath 分开，不是每个模块都必须独立 npm 包。[packages/ai/package.json:12–47](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/package.json#L12-L47)、[packages/durable/package.json:9–112](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/package.json#L9-L112)

## 2 coding-agent 是函数扩展

`ExtensionFactory = (pi: ExtensionAPI) => void | Promise<void>`；factory 获得注册 API。真实 hello 示例的安装部分：

```typescript
export default function (pi: ExtensionAPI) {
	pi.registerTool(helloTool);
}
```

源码：[packages/coding-agent/examples/extensions/hello.ts:24–26](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/examples/extensions/hello.ts#L24-L26)。

同一示例的 tool execute 接收 toolCallId、params、signal、onUpdate、ctx 并返回 content/details。[packages/coding-agent/examples/extensions/hello.ts:8–22](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/examples/extensions/hello.ts#L8-L22)、[packages/coding-agent/src/core/extensions/types.ts:2045–2056](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/extensions/types.ts#L2045-L2056)

这是面向 coding-agent host 的扩展接口，能接入其 session 与 UI。不要把该签名或 `content` 返回形状直接复制到当前 Durable 接口。

## 3 Durable 是命名代码对象

Durable 的 `Extension` 包含 name、tools、sections、hooks、wraps、tasks；`defineExtension` 只返回传入对象，提供类型约束，不是依赖注入容器，也不会自动运行 install lifecycle。[packages/durable/src/harness/types.ts:364–374](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L364-L374)

```typescript
/** Identity function that types an extension. */
export function defineExtension<Tool extends ToolRegistration = ToolRegistration>(
	extension: Extension<Tool>,
): Extension<Tool> {
	return extension;
}
```

源码：[packages/durable/src/harness/define.ts:5–10](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/define.ts#L5-L10)。

仓库真实 coding-tools 扩展：

```typescript
/**
 * The `coding-tools` extension: `read`, `write`, `edit`, and `bash`; nothing installs it automatically.
 * `createPowerShellTool()` adds `powershell`. `images` prepares the images `read` returns (see `ReadToolOptions`).
 */
export function createCodingTools(options: ReadToolOptions = {}) {
	return defineExtension({
		name: "coding-tools",
		tools: [createReadTool(options), createWriteTool(), createEditTool(), createBashTool()],
	});
}

/** `createCodingTools()` without an image processor. */
export const CodingTools = createCodingTools();
```

源码：[packages/durable/src/tools/index.ts:27–39](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/tools/index.ts#L27-L39)。

应用调用 Registry.install；同名 extension 替换原位置，uninstall 按 name 删除。RegistryState 为 snapshot 建索引，并拒绝重复 task 名；内置 GenerationTask、ToolTask、CompactionTask 不属于可删除/替换扩展。[packages/durable/src/harness/registry.ts:9–30](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/registry.ts#L9-L30)、[packages/durable/src/harness/registry.ts:60–113](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/registry.ts#L60-L113)

**优点**：代码作为命名能力集合，选择状态独立；应用装配直观。**代价**：注册树不是 Cordis 式 service dependency graph；Registry.install 也不是模块下载/沙箱/资源生命周期框架。应用仍需管理代码来源和外部连接。

## 4 工具 schema 执行 policy 的分层

`ToolRegistration` 组合 pi-ai 的 Tool schema 与执行能力：TypeBox 参数推断、prepareArguments、replay、executionMode、callers、structuredOutputSchema、outputLimits、execute。当前 execute 为 `(args, api, context)`，返回 `ToolExecutionResult`，其 output、structuredOutput、details 分别面向模型、程序和 UI。[packages/durable/src/harness/types.ts:150–180](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L150-L180)、[packages/durable/src/harness/types.ts:289–333](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L289-L333)

真实执行签名：

```typescript
	readonly outputLimits?: {
		readonly maxBytes?: number;
		readonly maxLines?: number;
		readonly retain?: "head" | "tail";
	};
	execute(
		args: Static<TParameters>,
		api: ToolExecutionApi<TDetails>,
		context: Context,
	): Promise<ToolExecutionResult<TDetails>>;
};
```

源码：[packages/durable/src/harness/types.ts:323–333](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L323-L333)。

`ToolTask` 负责解析、校验、beforeTool、记录 intent、execute、afterTool 与 outcome commit。非取消情况下，beforeTool throw 在当前实现会转成 block；signal 已 aborted 时则直接 rethrow。恢复入口另看记录的 replay 与当前 tool replay，不能只听插件作者口头宣称可重放。[packages/durable/src/harness/tool.ts:107–175](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/tool.ts#L107-L175)

`callers` 区分模型/工具调用；`deferred`、`modelTools` 控制是否展示给模型；`Agent.callable` 是 nested calls 的另一集合。因此模型看不见一个 tool 不必然表示其他 tools 不能调用它。[packages/durable/src/harness/types.ts:312–322](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L312-L322)、[packages/durable/src/harness/types.ts:404–460](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L404-L460)

Nested call 的 key 支持恢复后找到同一子任务，但源码明确说明这不是外部副作用 exactly-once。没有持久事务覆盖的外部系统仍需自己的幂等设计。[packages/durable/src/harness/types.ts:254–279](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L254-L279)

## 5 可执行定义与 durable records 分开

`AgentState` 保存 model reference、extension/tool 名称、instructions 与 cwd；运行时 `Agent` 是结合 registry snapshot/settings 解析出的对象集合。Extension 的 callback 不写进 AgentState。[packages/durable/src/harness/types.ts:404–460](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L404-L460)

内置 AgentDoc 的真实定义：

```typescript
/** Built-in agent document; rewindable so forks start from the agent at their fork entry. */
export const AgentDoc = defineDoc<AgentState>({
	kind: "pi.agent",
	version: 1,
	scope: "conversation",
	history: "rewindable",
	fork: "asOf",
	initial: () => ({}),
	checkpointWhen: () => true,
});
```

源码：[packages/durable/src/harness/agent.ts:42–51](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts#L42-L51)。

Doc token 用 `kind/version/scope/history/fork` 描述数据演化和 fork 语义；TaskDefinition 用 `name/version/initial/phases/abort/migrate` 描述可执行状态机。TaskRuntime 是一次 invocation 的能力句柄，结束后拒绝继续操作，signal、watches 与 invocation 生命周期相连。[packages/durable/src/types.ts:41–101](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L41-L101)、[packages/durable/src/types.ts:166–202](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L166-L202)、[packages/durable/src/types.ts:242–260](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L242-L260)

这样 storage 不必保存可执行函数，只存名称、版本与 checkpoint；恢复时重新解析定义。代价是缺失定义、版本过旧或 migration 失败会 blocked，而不是神奇恢复任意旧代码。[packages/durable/src/harness/types.ts:597–615](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L597-L615)

## 6 装配 scope subagent 与 persistence

`HarnessOptions` 接受 models、registry、settings、env factory、conversationCreated、clock 和 error reporter。`HarnessImpl` 的构造函数把 raw storage 交 SessionImpl，再将受失败 guard 包装的 storage、registry/models/env closure 注入 TaskScheduler，创建 submissions、task graph 与 views。这是明确的 host composition，不是全局 service locator。[packages/durable/src/harness/types.ts:568–595](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L568-L595)、[packages/durable/src/harness/harness.ts:168–215](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/harness.ts#L168-L215)

| 必备环节 | 当前接口和所有者 |
|---|---|
| Model | pi-ai Models，由 options 注入；generation task 消费 |
| Prompt/context | `PromptSection.render(input, context)`；input 含 conversation、解析后 agent、env、shown 与 committed reads |
| Tools | Registry 中 executable definitions；每次 ToolTask 有自己的执行 API |
| State/task | Session mutation line、Tx、task phase/checkpoint；不是直接序列化调用栈 |
| Subagent | conversation/task ownership 构造块；应用可组合工具启动 child conversation |
| Policy | tool hooks、selection/callers 与 env；权限业务及隔离由 host/实现补足 |
| Persistence | Storage interface；memory/JSONL/SQLite 适配；显式 close/failure contract |

Prompt 输入证据：[packages/durable/src/harness/types.ts:335–354](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L335-L354)。Conversation 句柄的 fork/abort/wait 路径：[packages/durable/src/harness/harness.ts:145–165](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/harness.ts#L145-L165)。

原 blog 展示了自建 subagent 的组合方式，当前代码提供 invocation-bound conversation handle 与 task ownership；不能因此说 Durable 有 DSH 那样现成的 named subagent provider catalog。[原文](https://earendil.com/posts/pi-durable/)；[packages/durable/src/types.ts:211–227](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L211-L227)

Storage contract 要求 batch atomicity、global ID ownership、detached values；Session 串行化 commits。未在 backend 内恢复的 write error 会令 Session failed，库不会在外层任意重试。与 DSH append/flush port 的合同不同，应按实际方法语义比较。[packages/durable/src/types.ts:1046–1069](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L1046-L1069)

## 7 对外公布契约测试

`./testing` 是 package exports 的正式子路径，内有 storage/env conformance factory、runner 与 assertion adapters。对外实现者给一个 fixture 生命周期函数即可运行同一组 contract cases，而不需复制主仓库测试逻辑。[packages/durable/src/testing/index.ts:1–26](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/testing/index.ts#L1-L26)

```typescript
export type StorageConformanceProvider = (use: (storage: Storage) => Promise<void>) => Promise<void>;

export interface StorageConformanceOptions {
	readonly assertions: StorageConformanceAssertions;
	readonly withStorage: StorageConformanceProvider;
}

export interface StorageConformanceCase {
	readonly name: string;
	run(): Promise<void>;
}
```

源码：[packages/durable/src/testing/types.ts:13–23](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/testing/types.ts#L13-L23)。

SQLite 测试还包含 ReopeningStorage，在 commit 后关闭并重新打开 storage，让后续读实际通过重开路径。它是一种防止仅靠进程内 cache 通过测试的设计，不能自动证明所有崩溃时点均被模拟。[packages/durable/test/sqlite-storage.test.ts:47–67](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/sqlite-storage.test.ts#L47-L67)

**可借鉴条件**：需要多个宿主、多个 backend、长任务恢复或外部 adapter 开发者时，细分 runtime/storage/env 子路径、名称化定义、公共 conformance suite 都有明确作用。代价是定义版本、恢复语义与所有权模型必须贯穿扩展接口；若只关心一次短 loop，就不应把 durable task 复杂度视作必选。
