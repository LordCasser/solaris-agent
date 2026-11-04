# 配置边界与文档一致性审查

审查日期：2026-10-31。基于 `cd49e18` 及当前工作区；未改动已有未提交文件。范围是 provider/model 目录、执行配置、指令装配和相邻公开合同，不代表全仓审计完成。

审查标准：一个字段必须有明确所有者和实际用途；公共行为必须能从合同追到实现和验证。代码已经存在、测试通过、设计文档已经写过，都不能单独证明需求成立。

## provider/models 中的 instruction

用户明确指出的对象是 provider/models 目录项，不是 `ConversationConfig`。

当前源码没有为目录项声明 `instruction` 或 `instructions`。目录字段只有 `id`、可选 `wireModelId`、`contextTokens`、`maxOutputTokens`：

| 语言 | 类型或校验入口 | 验证范围 |
|---|---|---|
| TypeScript | [Provider](../../typescript/src/types.ts)、[validateProvider](../../typescript/src/channel.ts) | 重新构建后直接调用实际入口校验器，两个拼写分别放在 provider 顶层与 models[0]，四例均返回 unsupported-configuration |
| Python | [validate_provider](../../python/src/solaris_agent/config.py) | 当前源码入口校验器，同样四例均返回 unsupported-configuration |
| Rust | [validate_provider](../../rust/src/config.rs) | 源码复核：目录项 keys 只接受上述四字段；本轮未编译或运行 Rust |

服务装配均调用这些校验器。受控验证没有发网络请求、解析凭证或创建数据卷。TypeScript `npm run build` 通过。

仓库当前文档和示例未找到目录项含 instruction 的可靠阳性。历史抽查 `92e48ff` 的 Endpoint.models 和 `b99968f` 的 provider/model 变更也未找到；这不是穷尽所有 Git 对象的结论。

源码中确实存在 `generate.instructions`、`conversation.instructions`、具名执行配置的 `instructions`，以及指令预设选择。这些字段不能当作 provider.models 存在 instruction 的证据。PPT 示例如果把指令放进模型目录，应纠正示例，不能为匹配错误示例向 SDK 增加字段。

用户随后指出来源是 [Agent 应用演进、互操作协议与 Solaris SDK 架构](https://chatgpt.com/space/page_35e49bce906c819181a7d15406e2116b)。此前仓库检索没有覆盖这份交付物，不能用仓库中未发现来否定交付物的问题。

实际连接 Page 并读取 sequence 27：第 30 页标题为“共用配置：生成与对话调用”，代码图片、图片 alt 与演讲备注均使用独立的 `request_config = {model, instructions, sampling}`；说明文字明确不属于 provider.models。第 29 页宿主片段仅引用 `deps.provider`。当前保存版本没有复现目录项带指令，未取得此前错误版本，不推断其修改时间或修改者。第 30 页本轮保持原样。

同时复核发现第 26 页两处当前文案错误，已在 Page sequence 28 更正：目录正文在新 session 初始化时快照、每次输入固定所选 skill；业务结果由 channel 的完成与校验路径确定，不能笼统说 output 只包含正文。保留原页面结构和样式。

### 用户截图进一步明确的问题：示例擅自提取 request_config

用户随后提供第 30 页截图，明确要求只能通过具体 channel 定义配置。该页将 model、instructions、sampling 提取为 `request_config`，后续四类 channel 再引用或展开它。这个变量不是 SDK 的公开入口，却在讲解中被单独命名、单独占页，给读者增加了一层不必要的配置概念。此前只核对“字段在不在 provider.models”没有覆盖这个示例设计问题。

Page sequence 29 已删除这层写法：第 30 页改为 provider 接入与目录示例；第 31–34 页在各自 `define_*_channel` 调用内完整填写 `generate`、`conversation` 或具名 `configurations`。代码图片、alt、备注源码同步替换。全 34 页回读未残留 `request_config`，页数与其余页面内容保持不变。

验证使用公开 Python API，AST 提取四个实际 channel 定义及 provider，以最小宿主依赖执行 `create_agent_server` 装配后关闭；四种定义均通过。没有创建 session、提交输入、调用模型或访问网络服务。相关五页重新渲染检查，无代码截断；运行时无需新增或改变 API。

## 已确认的合同与文档问题

### C01：generation 正文预览的合同互相冲突

[generation-channel](../../openspec/specs/generation-channel/spec.md) 的“校验后结果交付”明确禁止公开未经业务校验的正文增量；[基础服务 PRD C-04](../prd/core-service.md) 也作此要求。[session-service](../../openspec/specs/session-service/spec.md) 的“会话范围的模型内容预览”却明确要求 generation 的 reasoning/text 通过 session SSE 交付。

[共同 reasoning 检查](../../scripts/check-reasoning-contract.py) 的 directRequest 场景订阅 generation session events 并要求获得 delta。这里是两个现行合同直接冲突，不能用“preview 不等于 output”解释掉“禁止公开正文增量”。本轮阅读了断言，没有重跑该共同检查。

处理项：先统一 generation 是否允许未校验正文离开服务的产品边界，再同步三语言 SSE、activity.partials、response 读取与验收。原始模型响应读取与校验后业务结果的关系也必须写明。不能只改一个 SSE 分支，留下另一条公开读取通道。

### C02：固定指令描述没有跟上按输入切换配置

[上下文设计](../design/runtime/15-context.md) 的装配表称当前职责指令“创建后不切换角色”，其创建时固定的表述也覆盖后续请求。[session-configuration](../../openspec/specs/session-configuration/spec.md) 则允许同一个 interactive 主 conversation 后续输入选择新的指令预设，明确要求用所属输入的当前指令构造前缀。

实现确实会投影所选预设：TypeScript `applyConfiguration`、Python `execution_config`、Rust `config_for_input`。因此这里必须分别描述 conversation 身份不变、输入接纳时选择固定、旧请求不可变，不能让“创建后固定”同时指代三件事。

处理项：修正文档的冻结边界，明确预设 ID 与私有正文的区别；不新增 role 实体或模式开关。

### C03：当前配置说明混入尚未交付的反馈发布能力

[上下文设计](../design/runtime/15-context.md) 的“配置与行为护栏”称部署代码和第 9 章批准的文本目标可提供指令。[架构入口](../design/README.md) 则明确将 feedback 列为未交付。该句未标注目标设计，会让读者以为批准、发布及替换指令的路径已经存在。

处理项：当前装配说明只描述实际部署入口；反馈发布单独保留为目标设计。不能把未来入口写进当前配置来源。

## 实现债务，独立处理

TypeScript 的 [conversationConfig](../../typescript/src/channel.ts) 为校验普通执行配置，构造一个虚假的 generation channel，填入固定名称、版本和 identity readOutput，再调用 `defineGenerationChannel`。公共 [ConversationConfig](../../typescript/src/types.ts) 也通过 `GenerationConfig['generate']` 派生。

这使共用的模型请求参数依赖具体 channel 工厂。直接后果是局部指令缺失时返回 `invalid-model`；TypeScript、Python 均已用“channel instructions 已提供、局部 instructions 缺失”的最小输入复现，补上局部字符串后装配成功。Rust 源码同样将该条件报为 invalid-model。

处理项：先确认执行配置的指令职责，再把实际共用的字段校验放在普通函数中，由各 channel 使用；移除伪造 channel 的校验路径。错误分类同步三语言。不要为此新增配置类、兼容层或抽象工厂。

两层业务指令目前被拼入同一条 system 消息：TypeScript `contextMessages`/generation 路径、Python `_messages`、Rust `messages`。文档中的逻辑分层不等于 wire 层有独立优先级。这是需要说明的能力边界，不能据此声称程序已经解决任意自由文本冲突。

## 本轮交付与后续边界

本轮新增审查记录，修正 PPT 第 26 页两句文案，并移除第 30–34 页的共用 request_config 写法，未修改运行语义、共享 schema 或历史验收记录。C01 是产品合同决策；C02、C03 是文档修正；执行配置校验是独立实现清理，分别跟踪，不能混成一次大重构。

provider/models instruction 在所指 PPT 的当前 sequence 27 中未复现；旧版本内容仍未核实。以上发现不构成删除 ConversationConfig.instructions 的决定，也不将现有实现反向登记为已获用户确认的需求。
