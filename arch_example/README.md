# Solaris Agent SDK：进程内 API 与执行归属

## 定位

- Solaris 是由 Python AI 服务进程内调用的 agent SDK。
- 使用方定义 channel、工具和宿主回调，创建 SDK 运行时，管理 session、提交输入并读取结果或消费异步观察流。
- 对外 HTTP 路由、认证中间件、HTTP 状态、SSE 编码、端口监听和部署信号处理由使用方实现。
- 这里的 server 是管理多个 session 的进程内运行时。

## 本目录

- 本目录是目标结构与设计审查材料。
- 空 Python 文件说明职责位置，当前 SDK 行为以共同规格和实际实现为准。
- 最新独立审查发现与修正见 [AUDIT.md](AUDIT.md)。
- 全部文件见 [DIRECTORY.md](DIRECTORY.md)。
- 外部参考和已有评审见 [REFERENCES.md](REFERENCES.md)。

## 调用边界

```text
SDK 使用方：Python AI 服务
  认证与可信主体 / HTTP、SSE、RPC 或任务入口 / 业务工具与流程 / 部署生命周期
       │ 调用进程内方法，提供 authorize / resolve_credential 等回调
       ▼
SDK 包入口与 definitions
       │
       ▼
server：运行时装配、session registry、全局许可、数据卷生命周期
       │
       ▼
session：接纳、提交、停止、恢复、读取、watch 异步流
       │                                ▲
       ▼                                │ 固定范围并检查当前读取权
core/execution → conversation / model / tool / context
       │                                │
       └── session commit → records ────┴── core/surface
                                  │
                                  ▼
                              storage
core/model ── 单次出向调用 ──▶ llm ──▶ 模型 provider
core/tool ── 可选绑定 ──▶ MCP 或宿主工具
```

- 调用方提供可信主体，SDK 按 session 归属、当前动作及材料来源调用宿主授权。
- 身份认证属于消费方，授权检查仍是 SDK 的执行与读取不变量。
- 消费方停止迭代 watch 只释放观察，业务停止用显式 cancel，宿主关闭时显式 close，重启后的执行用 recover/resume。

[会话服务语义](../openspec/specs/session-service/spec.md) · [Session API](session/README.md)

## 模块归属

| 模块 | 核心责任 |
|---|---|
| [definitions](definitions/README.md) | channel 工厂、配置选项、Tool 与 Conversation 配置、provider/model 声明。公开类型的签名可从包根取得，纯声明不依赖具体执行器 |
| [server](server/README.md) | 进程内 AgentServer 句柄及跨 session registry、许可和卷 owner |
| [session](session/README.md) | Session/Submission API、唯一接纳和提交边界、停止恢复与只读异步观察 |
| [records](records/README.md) | 记录形状、绑定解析、完整性校验、分支事实与派生索引，供执行和读取共同消费 |
| [core/execution](core/execution/README.md) | 唯一主驱动入口和四类执行策略。loop 复用 workflow 推进 |
| [core/conversation](core/conversation/README.md) | 具体 conversation 的 turn、ReAct 推进、内部收件和受监督委派 |
| [core/context](core/context/README.md) | 从固定记录版本投影模型消息、材料来源、预算与压缩，保持冻结请求可复查 |
| [core/model](core/model/README.md) | 原逻辑 request、实际 attempt、usage 确认及有限派发／重试 |
| [core/tool](core/tool/README.md) | 参数、派发、原证据、有界模型投影、回执配对及未知结果恢复 |
| [core/surface](core/surface/README.md) | 已提交事实与有限本地预览的只读输出。读范围和授权由 session/read 协调 |
| [llm](llm/README.md) | 单次模型 wire 编码、发送和流解码，依赖选择遵循实际协议要求 |
| [storage](storage/README.md) | Journal、物理编码、不可变附件与 OS 卷锁 |
| [errors](errors/README.md) / [util](util/README.md) | 原生错误合同与少量共享叶子函数 |

- server、session 和 core 三者共享同一份执行事实，不各建一套调度器。
- core/conversation 的循环负责一个 turn，core/execution/driver 负责选取工作，两者作用域不同。
- 目录位置本身不构成新公共包 API。

[原生 SDK 边界](../openspec/specs/multilanguage-sdk/spec.md)

## Session、submission、conversation、turn

- Session 同时保存已接纳输入和按需创建的对话。
- Submission 表示一次已接纳输入，公开 Submission 句柄可找回和等待其结果。
- Conversation 保存独立消息历史。
- Turn 表示该 conversation 的一轮处理，并追溯原输入。
- 一个输入可有多个父子 turn，一个持续主 conversation 可以先后处理不同输入。

| 路径 | 创建关系与推进 | 共享与隔离 |
|---|---|---|
| generation | session 接纳唯一输入，直接采样并校验输出，无 conversation/turn | 请求与重试用原绑定、期限和身份 |
| workflow | 接纳输入与 checkpoint，程序 advance 可直接 request 或创建 investigate conversation/turn | 调查可委派 child。输入树共享归属和已配置额度，各调查历史隔离，程序采用候选 |
| interactive | session 初始化主 conversation，输入空闲时纳入、忙时排队，纳入才有主 turn | 主对话沿当前分支历史持续。child 有独立历史，后续主输入不会接管旧 turn 的 child |
| loop | session 保存长期节拍。首份外部输入启动首轮，后续调度在同一接纳边界生成独立输入和 checkpoint | 每轮有自己的期限、预算与稳定调用范围，不自动继承前轮对话历史 |

- 同 session 共享提交次序，不等于共享材料读取权。
- 进程并发许可、输入树额度、conversation 历史和当前授权是不同范围。
- 完整图文在 [execution](core/execution/README.md) 与 [conversation](core/conversation/README.md)。

## 证据、上下文与观察

- 工具先固定参数并派发，随后保存原始结果，再由宿主 to_model 和 SDK 输出预算生成模型可见表示，最后将 tool message 与原 ToolCall 终态配对。
- 恢复已有证据时补齐处理，结果未知时按原重放声明处理。
- 大证据的引用只解决定位，读取仍检查原归属与当前来源权限。
- records/timeline 保存分支与固定版本。
- context 是 timeline 的 **LLM projection**(按冻结 head 投影模型输入；围栏与声明指令已物理存在于持久历史第 0 条消息,组装在 `context/model_messages`,L0→L3 的 `context/assembly` 分层经评审判定不立项)。
- surface 生成供 SDK 调用方读取的 activity/facts/usage。
- 命名口径以会话内三层模型为准(projection=LLM 上下文,surface=用户视图;会话外 AUDIT 的反向命名不采用)。
- 三者保留各自作用域。
- 冻结请求重试使用相同 payload 与来源。
- 稳定内容顺序有利于模型缓存，但 provider 的 KV 缓存策略和相邻请求的字节级公共前缀不是 SDK 已承诺的跨语言不变量。

## 输入与目标设计

- followUp 是 interactive 的新输入，纳入时开启下一 turn。
- 目标 steer 是调整指定活动 turn 的用户入口，终态竞争和接纳回执仍待共同合同。
- 内部 inject 把有来源的材料交给目标 conversation，自身不主动启动空闲工作；现有 send 已有原子接纳及安全消费规则。
- 工具回执直接沿原配对历史进入上下文，无需再投 inbox 一次。
- 用户已确认 skill 是系统级 ToolCall，通过配置根按固定 SKILL.md 形式识别、发现和加载。
- 此目标保留在示例树，参数、目录变更与恢复的冻结时点须在根合同中定义。
- 现行 SDK 的 configuration.knowledge 属于待替换的现状，不能反向撤销用户确定的目标。
- generation 和直接 request 保持无工具；其所需的固定输入指导由使用方提供，是否另设预装能力尚未确定。

## API 边界的实施顺序

- 当前 SDK 仍有历史 HTTP 适配与错误 status 字段。
- 实施本次定位时，应先明确 Python 使用方所需的原生入口、类型、错误和异步观察合同，再调整现有公开导出及依赖。
- 跨语言 HTTP 一致性是历史根合同的范围，本示例先记录其与新定位的差异，不把文档修正登记成 SDK 已迁移完成。
- 具体修改须更新受影响的共同规格、语言约束、示例与真实分发消费验证。
