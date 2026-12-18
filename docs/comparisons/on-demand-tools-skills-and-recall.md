# Solaris 的按需工具、技能和历史召回

> **演进说明（`v2.0.0`）**：本文记录 `v1.x` 早期对按需工具、技能与历史召回（含辅助合成方案）的调研对照。自 **`v2.0.0`** 起，Solaris Agent 在跨语言架构清理中已将 `recall_context` 收口为 **100% 纯本地、零 LLM 调用的三模式确定性终态分页原语**（移除 `question` 参数、`Profile.context.recall.synthesis` 及 `ModelErrorPurpose` `"recall"`），并在压缩锚点投影期引入受比例预算保护的 `<unit_spine>` 索引；现行规范以 [context-compaction@2.0.0](../../openspec/specs/context-compaction/spec.md)、[tool-conversations@2.0.0](../../openspec/specs/tool-conversations/spec.md) 与 [Layer 4 手册](../manual/06-layer4-context-compaction-and-recall.md) 为准。

架构建议。依据 Solaris 工作树 `1a3446d`、Grow 工作树 `db3c9bb80`、此前对 DeepSeek Harness 和 Pi 的定版调查，以及 Grok 4.7 和 GPT-6.2 Sol 上轮的两份独立方案。下文的 Solaris 接口属于目标设计。本文直接验证了 Python 读页故障，检索质量、真实模型行为和账单收益仍需对照评测。

对应的待实施 OpenSpec 已按能力分别立项，实施者以各项 delta 的字段、错误和恢复合同为准。[提案与详细设计总入口](../../openspec/README.md#按需工具技能与历史召回提案)

## 用户要找的东西有三种

以一次调查为例。模型要知道“哪个工具能查订单”，需要看到可调用工具及准确参数。它要知道“订单退款如何复核”，需要当前会话选定版本的技能正文。它问“上次为什么撤回退款建议”，需要当时的证据，通常同时涉及初判、工具结果和后来的更正。如果手中已经有那份大结果的引用，则可以直接取字节，完全跳过搜索和合成。

三者值得共享的一条规则是：**先界定这个请求能用什么，再选择给模型看什么。** 工具注册表拥有 schema 和执行绑定，技能快照拥有指导正文，分支历史与工具证据拥有已发生的事实。模型请求负责冻结本次实际声明的工具、已经交付的材料及预算。索引从这些所有者派生，删除索引后仍能从原记录恢复。跨语言契约覆盖可见范围、调用身份、来源、预算和恢复结果。排序权重、磁盘布局等交给各实现演进。[Solaris 工具合同](../../openspec/specs/tool-conversations/spec.md) · [历史与授权](../../openspec/specs/timeline-branches/spec.md) · [技能选择与快照](../../openspec/specs/session-configuration/spec.md)

## Grow 及其他 harness 做对了什么

| 机制 | 已核实的行为和优势 | 用在 Solaris 时的取舍 |
|---|---|---|
| Grow 的 MCP 工具发现 | 模型先收到服务简介。`search_tool` 按关键词搜索，默认最多五项，按服务分组返回限定名和完整 `input_schema`，区分 `partial` 与 `ready`。`use_tool` 通过固定入口转发给真实 MCP 工具。接入数百个工具时，常驻工具声明仍可很小。 | 多一次模型往返，通用 `tool_input` 也失去了 provider 对具体参数结构的直接约束。Solaris 已有带真实工具身份的 schema、授权、签发、配对和恢复链，优先复用它。 |
| Grow 的技能发现 | 模型看到有预算的目录，每项有名称、简介和适用场景。空间不足会缩短描述，最后仅列名字。`SkillManager` 可以随路径触发发现或激活条件技能。随后 `load_skill` 按准确名称读取正文，或单独读相对路径指向的文本参考。显式用户选择还可在采样前装入。客户端 Skills 面板另有按名字等字段的子串搜索。 | 通常一个简短目录就足以让模型选对技能，并省下全部正文。模型侧能确认的是目录发现和精确加载。增加模型可调用的 `search_skills` 是 Solaris 面对超大目录时可以单独评估的设计。 |
| Grow 的历史召回 | `context_recall(query)` 本身就是模型工具。选择器只取完全卸载的因果单元，按整句、词命中、BM25 和新近程度排序，预算允许时补邻项。无候选直接返回。有候选才以冻结材料进行无工具采样，支持歧义和一次检索细化，校验引用属于本次候选，同时限制父会话接收结果的空间。 | 局部模型能看比主上下文容得下的更多材料，跨记录处理初判、冲突和更正。其收益来自证据选择和压缩。候选漏掉更正时，合法的引用仍可能支撑错误答案。Grow 在工具正文中渲染主题和回答，关联证据另存；Solaris 应让主模型同时拿到可读原文的引用。 |
| Pi coding-agent 与 Pi Durable | 经典 Pi 通常把技能目录和读取提示放进 prompt，显式 `/skill:` 才展开正文。Durable 区分注册、选中、直接暴露和 deferred 工具，并在生成边界准备工具与上下文。 | 小目录和少量高频工具可以直接展示，省一次寻找往返。已安装能力、当前可发现能力、实际冻结的工具声明适合分别观察。 |
| DeepSeek Harness 与 Cordis | DSH 让能力包维护自己的工具语义与使用指导，按实际请求核算预算，按当前投影检查工具交换是否闭合。其插件机制与上游 Cordis 的实例生命周期管理分别有明确所有者。 | 让每个工具提供同源的描述、schema 和版本，降低部署提示与实现漂移。搜索层只消费目录。插件装卸和运行实例的生命周期继续由宿主与对应来源管理。 |

Grow 依据：[MCP 搜索与 schema](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/tools/src/implementations/search_tool/mod.rs#L248-L347) · [MCP 调用](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/tools/src/implementations/use_tool/mod.rs#L63-L96) · [技能目录](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/tools/src/types/skill_discovery_tracker/listing.rs#L135-L151) · [技能装载](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/tools/src/implementations/grow_build/load_skill.rs#L108-L141) · [界面搜索](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/pager/src/views/extensions_modal.rs#L4366-L4375) · [召回选择](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/shell/src/session/actor/context_recall.rs#L860-L967) · [召回校验与正文](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/shell/src/session/actor/context_recall.rs#L628-L713)。

其他项目依据：[Pi coding-agent 的提示词组装](../research/pi-coding-agent/input-to-completion.md) · [Pi Durable 的工具组合](../research/pi-durable/prompts-and-extensions.md) · [DSH 的描述归属](../research/deepseek-harness/prompt-assembly-and-cache.md) · [DSH 的选区和配对](../research/deepseek-harness/context-and-compaction.md) · [Cordis 的服务与插件实例](../research/cordis/architecture-overview.md)。

## 先修已经能复现的分页故障

在 Python 工作树用脚本 provider 驱动公开 `interactive.submit`。业务工具返回 9000 个 `x` 的对象，对同一内容引用分别从 0 读取。在下一次 provider 请求中检查最后一条 tool 消息，得到下表。两种情形的业务执行次数均为 1。

| 请求切片上限 | 模型收到的回执 | 工具证据 |
|---|---|---|
| 4 字节 | 132 字节，完整 JSON，`nextOffset=4`、`done=false` | 内联页对象 |
| 8192 字节 | 8192 字节，JSON 解析失败，拿不到完整翻页字段 | 页对象又生成了新附件 |

这能解释模型何以失去下一页坐标。用户现场是否随后重调，取决于实际冻结工具表、宿主读取授权与模型决策。已有用例用了四字节切片，覆盖不到满页故障。Grow 的 MCP 溢出路径同样先要求全量内容落盘成功，再在预览后写入与文件格式相关的读取指引。Solaris 已有作用域明确的 `read_artifact`，可以直接把下一次合法调用交给模型。[Python 原用例](../../python/tests/test_tools.py) · [Python 读页](../../python/src/solaris_agent/core/tool/read_artifact.py) · [Python 投影](../../python/src/solaris_agent/core/tool/model_projection.py) · [Grow 的大结果提示](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/tools/src/util/mcp_truncate.rs#L198-L249)

保留 `read_artifact({artifactRef,offset,limit})`。已有引用依旧读取原附件的 UTF-8 字节。第一项修改只需让成功页按**包含 JSON 转义、引用、`nextOffset` 和 `done` 的完整编码**选取切点，绕过普通结果的截断。`limit` 是原始切片上限。非尾页必须推进，最后一页 `done=true`。预览标明引用的对象及可直接调用的首偏移，归属仍取所选分支本对话的原始调用，继续做 reader 操作和原产出资源两次当前 `read`。新调用可以合法请求刷新业务数据，SDK 不按工具名或相同参数静默去重。[分支读取合同](../../openspec/specs/timeline-branches/spec.md)

另一个需要独立表达的需求是**续读 formatter 自己生成的文本**。有的 `toModel` 会把 JSON 数值渲染成长报告，读原 JSON 从 0 开始也恢复不了报告后半段。建议把新截断提示的承诺定为可续读模型看到的文本。如果它与已有附件字节一致，复用原引用；若不同，只在确实截断时保存那一份投影字节并关联原 call，在同一读取工具中解析。旧证据和宿主事实读取保留原含义，旧引用从 0 读原证据。对已经短到足以展示的自定义摘要，发现原始证据的政策属于独立的宿主呈现合同，此次分页修复无需一并改变。新引用在写入且归属可还原后才发布。Grok 方案指出的“读错表示”与 Sol 方案指出的“回执不完整”都能独立发生。[TS 工具投影](../../typescript/src/core/tool/projection.ts) · [Python 物化的值](../../python/src/solaris_agent/core/tool/evidence.py)

## 查工具与查技能

**工具。** 默认保留宿主给小工具集配置的直接声明。对宿主选定延迟展示的集合，建议 `search_tools(query)` 查本次输入在当前 conversation 允许发现的描述，返回少量限定名和用途。下一次 answer 请求把选出的真实工具 schema 放入 `tools`，模型直接用原工具名。实际 `execute` 依原 prepared 参数、来源、当前授权及原 submitter 绑定派发一次。这样既能用 provider 原生参数约束，审计里也能看到确实调用了哪个工具。搜索回执不重复整份 schema。同批提前猜出的隐藏工具沿原冻结请求拒绝。候选集合以本轮调查或 turn 为限，每次搜索替换前一组延迟候选，固定工具始终保留。冻结下一请求前重新核对绑定和空间，容量不足明示能装入的候选，连一项都放不下则报告预算不足；工具已刷新到另一 schema 时要求重新发现，已冻结请求按原约定执行。执行阶段的拒绝和工具调用额度仍由原通路处理。[工具刷新与冻结合同](../../openspec/specs/tool-conversations/spec.md)

这个选择的代价是少量发现也会改变下一请求的 `tools`，部分 provider 可能因此少命中前缀缓存。若实际对照显示这一项比准确参数和原生执行链的收益更大，再比较 Grow 的稳定 `use_tool`。采用包装调用时也必须把准确目标、参数、来源、审批及幂等身份贯穿至原工具，恢复时不得将一次包装调用派发两遍。两条路线都可以收敛到同一个业务工具执行边界。

**技能。** 将宿主明确选中、首步就要遵守的指导继续按现合同装入；宿主可另设可发现的参考技能集合。小集合给有预算的 `id + 简介 + 适用场景` 目录，模型直接 `load_skill(id)`；目录超过分配给它的请求预算时，给领域简介和 `search_skills(query)`，命中只交付经过允许的目录元数据，再按 ID 读正文。两种入口均取同一 session 快照，输入选项限定可见集合，必备技能的来源检查保持原语义。动态读取成功将准确技能来源加入回执和后续消费它的请求，当前读取权在派发及再次交付时复核。正文仅作参考材料。现行 Solaris 只快照 `SKILL.md`；如需 Grow 的分资源读取，先定义同版资源快照与允许的相对资源集合，再开放 `resource` 参数。冷开时回读当前部署目录会破坏旧请求的可重现性。[技能快照合同](../../openspec/specs/session-configuration/spec.md) · [Grow 的按预算发布](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/shell/src/session/actor/skill_loading.rs#L54-L105)

## 历史召回及合成

用订单例子区分两种需求。精确读到“第一次测得 17 秒”只需一条消息引用。问“最终为什么改成 5 秒”，要把初测、口径修正和最终采用放在一起；三个相近的初测命中可能挤掉那条措辞完全不同的更正。此时邻近交换、原始顺序和一次受控改写查询都有价值。BM25 主要识别词汇重合，中文二元片段能改善部分分词情况，无法保证同义词或后来更正能被找回。合成也只能使用实际给它的候选。Grow 本地先对候选排序、补邻项，空命中直接结束，有材料时才打开使用当前会话模型的独立采样。[Grow 候选选择与采样](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/shell/src/session/actor/context_recall.rs#L148-L267) · [中文查询处理](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/shell/src/session/actor/context_recall.rs#L1278-L1293)

建议模型只学习两个召回入口形状，均通过一个 `recall` 工具表达：

- `recall({ref,offset,limit})` 精确读原历史公开正文的一页。搜索命中返回可直接提交的准确坐标。摘要的合法 `[ref:ID]` 还可能指向 conversation、请求或 provider call ID；只有能在冻结范围内唯一定位到可读原文时才直接解析，宽泛或有歧义的 ID 转为查询提示。原工具回执里的附件继续交给 `read_artifact`。
- `recall({query})` 找出支持问题的材料，返回有界摘录、时间顺序和可精读的引用。宿主启用辅助合成时可额外返回有来源的回答或歧义说明。`evidence` 始终可用来核对回答；显示给主模型的引用必须能在同一受权范围重新读取。完整回执按主请求的剩余空间缩小并计入预算。空候选零采样，扫描或预算不足以完成查找时标明范围有限，不能报告“历史上没有”。精读、查找和一次辅助采样分别可观察。

**历史边界。** 从发起工具调用的冻结 answer 取分支、conversation、历史版本及它实际采用的压缩范围。首次 replacement 和后继 answer 都须可见召回提示并冻结对应 schema。已保留的用户输入和活尾部继续由主请求使用。候选用已闭合的因果交换组织，返回当时可见的公开材料，排除私有推理、未采用摘要、兄弟分支和其他会话。相关材料经过当前历史读取授权后才参与可观察的匹配、相对排序和摘录。若某个必需来源已失权，沿原合同拒绝整个读取；不可利用命中数或全库 BM25 的词频间接暴露被排除材料。索引适合先从请求快照重建，有性能数据再加缓存；分支、采用版本、索引版本及可见范围必须匹配，缓存命中仍要重新授权。滚动压缩之后，已有调用按原范围重放，新请求用新范围，过期翻页游标明确失效。[冻结历史还原](../../typescript/src/session/requestMaterial.ts) · [摘要引用集合](../../typescript/src/core/context/compaction.ts) · [分支读取合同](../../openspec/specs/timeline-branches/spec.md)

**合成是值得支持的产品能力。** 主模型能读摘录，辅助模型则能在自己的窗口比较更大一组证据，仅把有引用的答案送回主上下文。后者可以减少接下来每一轮重复携带的材料，同时增加一次采样的延迟与费用。采用同一问题入口和同一候选选择器，在运行时由宿主明确启用合成。可沿用已冻结的会话模型，无须先引入独立模型目录。候选为空、额度不足或父请求容不下回执时，分别按真实原因收束。已获准且有空间的证据页可在合成不可用时交付并标明状况。停止、失权和来源无法证明按原规则收尾。

合成由现有模型执行层承担。采样无业务工具，按父输入的 owner、原 deadline、冻结路由及次数上限登记 `purpose=recall` 和真实 attempt/usage，先预留返回空间，再派发。结果只可引用本次候选，运行时核验 ID 与片段位置；结论和来源是否相符要用标注问题评测。保存该次实际提供的全部材料定位或可唯一重建它们的请求引用，避免合成曾经读过但没有列为引文的来源在撤权后仍被交付。已提交的候选输出经当前授权复用；已发出而结果未知按原恢复纪律处理，不能借重放自动再花一次费用或重复业务动作。派生召回回执与对应调用通过受信的系统身份识别，后续压缩和召回不再把它们当作独立原始证据；混合工具批中的业务配对保留。无需为此先建设独立 Sideband 服务、长期记忆库或跨域公共向量索引。[现行 attempt/usage 合同](../../openspec/specs/usage-statistics/spec.md) · [Grow 的带引用合成与一次检索细化](https://github.com/LordCasser/grow/blob/db3c9bb80/crates/codegen/shell/src/session/actor/context_recall.rs#L416-L489)

## 交付顺序与验证依据

1. **先让已有引用可用。** 三语言通过公开 SDK 从实际 provider 消息取得引用，依 `nextOffset` 连续读到 `done`。加入中文、长串引号、反斜线、自定义 formatter、满页、最后一页和采用压缩后读旧引用。断言字节逐一吻合、业务调用一次、没有页的页。原资源被撤权后再读零字节。
2. **让已有历史可寻址、可搜索。** 在真实采用过压缩的 conversation 上，用摘要漏掉标识符、关键词被改写、跨步更正、无命中四类固定问题验证。观测正确来源进入前 K 的比例、能否按引用精读、拒答质量、主模型调用数。另测分支分叉、滚动采用、冷开、混合批次和撤权。首次 replacement 加入新工具、提示后仍须满足原有严格预算准入。无工具的单次 generation、直接请求和 summary 沿用自己的调用协议。
3. **用同一批问题评估合成。** 让同一主模型在相同历史、问题和任务预算下分别使用“仅摘录”和“摘录加合成”。盲评最终答案与更正、原文是否一致，统计主轮与辅助轮的实报输入、输出、缓存用量（缺报标未知）、总费用、有用答案延迟及 P95。无改善的题型保留直接取证；多证据问答有可重复的净收益时，宿主可设为该通道默认。合成的归属、撤权、停止或冷恢复任一项失守，均阻止上线。
4. **目录发现单独推进。** 对少量固定工具和大量长尾 MCP 工具分别对拍直出与发现。测首轮 schema 字节、正确工具和参数率、搜索往返、未经声明工具的外部派发次数。技能比较全量正文、简短目录加精确加载、搜索加加载，测必备指导覆盖率、误选及请求总成本。目录刷新、同名同描述的不同工具、技能目录被删除后冷开也应能给出可解释结果。工具和技能两项均可独立交付，和历史合成没有实现依赖。

涉及公共模型工具或请求行为的增量在实现前各自更新根 OpenSpec 并安排 TS、Python、Rust 验收。已有工具或技能集很小的宿主可以继续直接装配。以上阶段按实际入口产生可用结果，只有对照试验能决定哪种默认策略最合算。
