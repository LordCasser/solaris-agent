# 3. Channel 定义

本章描述完整目标及拼装示例，实施顺序见 [MVP 计划](../../prd/delivery-plan.md)。四类 channel 均已有实施子集，当前支持范围见开发记录。示例业务字段、报告枚举、工具名、阶段上限和 SQL 方言仍需真实需求确认，不能当作已冻结业务合同。

## 3.1 四类 channel 与 SDK 入口

channel 分为 `generation`、`workflow`、`interactive`、`loop`。类型决定输入接纳、执行方式及公开反馈；调用者是用户还是系统不决定类型。四类共享存储、权限、模型与工具调用边界，不强迫它们具有相同执行结构。业务选择依据见 [PRD 场景对照](../../prd/README.md#四个使用场景)：一次转换用 generation，程序负责整项调查用 workflow，持续接纳人的问题和干预用 interactive，固定间隔重复有限流程用 loop。同一种类型可以装配多个 channel。

| 约束 | generation：单次生成 | workflow：业务流程 | interactive：交互式 | loop：固定间隔 |
|---|---|---|---|---|
| 外部输入 | 一个 session 只接纳一个不同 requestId | 一个 session 只接纳一个不同 requestId | 同一 session 多轮输入 | 一个外部输入启动；后续由服务定时接纳 |
| 执行 | 一次成功生成，随后校验输出 | 程序控制流程边界，可由模型规划和调查 | 根据对话选择工具并生成回答 | 按固定时间点串行执行有限 workflow |
| 工具与委派 | 禁止 | 按流程和对话权限开放 | 按对话权限开放 | 沿用每轮 workflow 的权限；未实施的能力不随 loop 提前开放 |
| 后续输入 | 拒绝，包括失败后 | 拒绝，包括失败后 | followUp 排队，可选 steer 和明确 interrupt | 拒绝外部补充；改目标使用新 session |
| 上下文 | 固定材料和本次输入；超预算失败 | 各调查保持局部历史；W-05 实现后支持阻塞压缩 | 主对话跨 turn 保留历史；W-05 实现后压缩，手动压缩另行开启 | 每轮独立，历史归档需显式读取 |
| 公开反馈 | 状态和校验后的结果 | 计划、阶段进度和最终结果 | 消息流、工具、委派、压缩和 turn 结果 | 下次时间、当前轮阶段、历次结果；无整体完成百分比 |

网络错误的有界重试不算新的业务生成；generation 不自动修复格式或进行反思。workflow 不要求步骤全部预先写死，但状态转换、权限和预算必须由程序约束。interactive 的一轮回答结束不关闭 session。

### 定义接口

以下是 SDK 设计草案。四个定义函数返回以 kind 为判别字段的 Channel 联合类型；不另设与 kind 重复的场景类型开关。输入与输出校验使用普通 TypeScript 函数，不要求额外 schema 库。

```ts
type ConversationConfig = {
  model: ModelRef;
  instructions: string;
  skills?: readonly string[]; // 角色可读取范围，须在 channel.skills 内
  preloadSkills?: readonly string[]; // skills 子集；固定预装正文，缺省为空
  tools?: readonly string[];
  modelTools?: readonly string[]; // 缺省与 tools 相同，可显式收窄
  sampling: { maxOutputTokens: number; reasoning?: string };
  backgroundCompactAt?: number; // 缺省 0；启用与限制见第 10 章
};

// 省略各类型的共有字段；每个 define 函数推导业务输入、输出类型。
const server = createAgentServer({
  channels: [sql, alerts, hunting],
});
```

四个定义函数推导业务输入、输出类型，返回普通配置对象，不创建运行时实例。均可配置 instructions 作为 channel 公共业务指令；ConversationConfig.instructions 是角色正文，组装顺序与护栏见第 15.1 节。name、version 必填；skills、tools 缺省为空列表；modelTools 缺省取 tools，不必重复列出相同工具。各函数的最小配置如下：

| 定义函数 | 必填配置 | 可选业务转换 |
|---|---|---|
| defineGenerationChannel | name、version、generate、readOutput | parseInput、renderInput |
| defineWorkflowChannel | name、version、execute、readOutput | parseInput；由 execute 准备内部材料，无 renderInput |
| defineInteractiveChannel | name、version、conversation | parseInput、renderInput、readOutput |
| defineLoopChannel | name、version、intervalMs、execute、readOutput | parseInput；沿用 workflow 材料准备 |

parseInput 接收 unknown，返回可序列化业务输入；缺省只接收非空文本。renderInput 将解析结果转成模型内容，文本缺省原样使用，对象必须显式转换。readOutput 的草案签名为 `readOutput(text, input)`；interactive 的第二参数为 `inputs` 数组。其来源为：generation/workflow/loop 是 parseInput 保存的业务输入，interactive 是当前 turn 按实际纳入顺序排列的外部解析输入数组；内部 send 不混入该数组。interactive 缺省返回非空 `{text}`，其余必须显式校验。这三个转换函数均同步、无外部 I/O；保存转换结果，恢复不重新解释已接纳输入或已完成 output。

generation 使用 generate 配置，字段限 model、instructions、skills、preloadSkills、sampling；直接保存请求及结果，不创建 conversation/turn。SDK 禁止 tools、mcp、delegateTargets、communication 和提前压缩，不要求业务填写空工具数组。无工具单次请求仍经过同一上下文组装、预算和 sampler。

interactive 使用 conversation 配置；`input` 可选，缺省 `{queue: true, steer: false, interrupt: false}`。queue 控制忙时能否接纳 followUp；steer 控制绑定活动 turn 的安全边界插入；interrupt 控制第 2.3 节的明确中断 API。interrupt 与 steer 不相互隐含授权；开启 interrupt 时 queue/steer 至少启用一个，否则装配报错。queue=false 时可对已接纳且未使用的 steer 输入执行 interrupt。前端读取锁定 capabilities，不通过文本语义推测模式。manualCompact 缺省 false；自动预算检查无重复开关。

workflow 的 execute 是本流程的普通检查点处理配置，不登记通用执行类型。它可声明角色配置，但不要求主 conversation；规划或报告用一次受控模型请求，调查按需创建 conversation。communication 为 interactive/workflow 的布尔配置，缺省 false；权限分类与其独立。长调查可选提前压缩，单次规划/报告不配置。

loop 沿用 workflow 的 execute、角色、工具及每轮限制，额外配置见第 3.5 节。下文 workflow 的流程、委派和权限分类合同也约束 loop 的单轮执行，但不扩大本轮实施范围：loop 初始增量只采用已实现的固定流程与工具能力。

interactive/workflow 还可配置 permissionClassification，缺省 false，与 communication 独立。对象形式只指定已授权的分类模型与需额外审查的工具名称；generation 不接受此配置。

```ts
// channel 配置增量；名称均来自部署注册表。
permissionClassification: {
  model: { endpoint: "analysis", modelId: "classifier" },
  tools: ["asset-query", "delegate"],
}
```

tools 是需分类的范围，不是新增授权清单；名称解析到实际注册工具身份后保存；名称不存在、列表为空或模型不可用时拒绝装配。此配置统一作用于主对话、workflow 工具执行及允许的子对话，角色不能自行关闭。未列出的工具仍按原确定性权限执行。分类策略为 core 的固定版本代码，不开放模型自定义规则或通过反馈发布修改。配置、模型引用和实现依赖随 session 锁定，详细执行合同见第 1.7 节。

对话配置始终使用 ConversationConfig。下面两个映射只限定由谁选择配置，不定义新类型或注册实体：

| 配置位置 | 选择者与范围 |
|---|---|
| `execute.roles?: Record<string, ConversationConfig>` | workflow 程序选择普通模型配置；单次请求拒绝工具字段，调查创建 conversation；纯程序流程可为空 |
| `delegateTargets?: Record<string, ConversationConfig>` | interactive/workflow 的模型通过 delegate 按目标名选择；缺省为空 |

plannedInvestigation 将 planner、investigator、reporter 的配置放入 execute.roles，调用方不用重复声明。两个映射可以引用同一个普通配置对象，初始化使用同一装配函数冻结内容，但不合并可选名单：出现在 roles 中不意味着模型可委派，出现在 delegateTargets 中也不意味着流程可作为角色创建。同名键分别在各自映射内解析，不使用全局名称兜底。执行中只选择 session 快照，未声明、仅藏在闭包或临时构造的配置不能用于模型请求或创建对话；恢复不依赖原 JavaScript 对象身份。

模型只提交目标名和任务材料，不能提交配置。发起方须启用 delegate 并通过当前授权；显式选择 delegate 却没有目标时拒绝装配。共享配置不共享上下文、出生权限或生命周期；具体创建限制仍按第 5 章的创建入口执行。

同一配置在不同创建入口下可以有不同的能力限制。首版模型委派入口创建 conversation 时收紧 tools/modelTools，移除 delegate 及指向同一委派入口的工具别名，再固定有效工具定义、提醒和权限上限。后续请求与恢复不重新过滤，不恢复 delegate。原配置不变，workflow 直接创建的调查角色仍可使用获准委派。角色配置、委派目标及限制规则均随 session 锁定。

TypeScript 使用 kind 判别联合与禁止字段约束，启动时再次检查实际对象；不接受已移除的 extensions 字段，不保留插件展开的兼容入口。定义函数不要求继承类、注册解析器或编写 hook 才能使用。

SDK 定义函数负责组装校验，createAgentServer 统一登记路由和公开视图。workflow 的 execute 只需 initial(input)、advance(checkpoint, ctx) 和可选纯 progress(checkpoint)，实现标识随 channel 代码保存，不另配任务名称、注册表或生命周期类。initial 是同步纯函数，结果与外部 submission 同批保存；advance 从已保存位置处理一个业务阶段，不声称恢复任意 async 闭包中的 await。

ctx 只开放绑定当前流程的具体操作：`request(key, role, material)` 创建或读取一次无工具模型请求；`investigate(key, role, material, deadlineAt?)` 同批创建调查 conversation、唯一输入和初始 turn；`save(nextCheckpoint)` 保存下一位置；`finish(candidate)` 保存候选，交给运行时校验并结束。首版流程串行推进，检查点至多引用一个未处理的直接请求或调查 child；不能在前项未收尾、结果未处理时创建另一项。

request/investigate 返回 `Promise<{status: "working", ref} | {status: "completed", ref, text}>`；未完成时 advance 退出，运行时在结果提交后再进入原检查点。ref 是原记录的追溯引用，不增加公开资源或读取权限。恢复检查同一记录，不等待已消失 Promise。key 在本流程内稳定，首次使用固定材料；同 key 改变调用类型、阶段、角色、材料或有效期限报 workflow-key-conflict。P1 key 最长 64 字符，允许字母、数字、下划线、连字符和点。这里是具体流程与 core 的调用接线，不开放通用 spawn、任意等待依赖或动态执行代码。

request 使用原 workflow submission 的身份、期限、锁定配置和受控 sampler；不需要伪造 conversationId。investigate 的 child 归属原 submission/key，创建与初始输入/turn 同批保存，不留下等待“将来输入”的空 child；可指定更早的绝对期限，不能超过父 submission 期限，P1 调查到期会停止整个流程。save/finish 均复核检查点、权限、期限和当前 advance 调用；save 只有在当前直接请求或 child 收尾、程序取得并处理所需结果后才可推进，不能跳过在途调用或用旧回调覆盖新状态。纯程序阶段可直接 save；首版 workflow 不在这些操作外直接调用裸模型/MCP 客户端。

progress 仅读已有检查点，在业务提交时同批保存公开投影；P1 通过通用输入视图的 progress.details 交付，沿用 session/input HTTP 路由。SDK 示例和当前限制见[开发文档](../../development.md#固定-workflow)。plannedInvestigation 是第 3.2 节具体流程函数，内置计划和阶段处理，不增加阶段 DSL 或第二个调度器。

finish 在当前流程调用内用锁定 readOutput 校验固定候选与原输入，再核验必要证据引用。当前角色结果未处理，或直接请求、child 及其辅助工作尚未收尾时声明成功是实现错误，走失败收尾；不先写 success 等所属工作结束。校验通过后按第 5.5 节检查停止、权限及提交资格，原子保存 output、terminalAt 与成功结果。校验失败同样先服从已存在的停止决定。候选已保存但完成提交前崩溃可重做纯校验，不请求新报告；完成后只读原 output。无需独立结束工作或通用回调协议。

### 装配与版本

启动时通过普通模块显式登记工具与 endpoint 协议，并为 channel 的各 hook 位置提供有序数组；各类定义内名称冲突即报错。channel 直接提供生成、主对话、流程角色及委派目标的普通配置，不安装有独立生命周期的 Agent 实例。首次创建解析 channel 和受控部署内容，再按实际已实现能力解析角色、hook、skill/MCP 与权限上限，交给 core.createSession；未实施能力不预建注册或读取步骤。内容发布能力启用后才从获准版本取得内容，不作为基础装配的前提。初始化保存 kind、解析后的配置、内容及执行代码依赖；已有初始化记录的创建重试和恢复使用原快照；进程启动仍须加载实现，恢复按第 4.5 节核对并绑定，不重新选择配置或展开默认内容。kind 不允许通过内容发布或后续输入改变。

skills 和 mcp 是 channel 的可用范围，角色配置从中选择；skills 不等于自动加载正文，preloadSkills 与 load_skill 见第 15.2 节；tools 是工具上限，modelTools 是模型可见子集。模块不能为 generation 注入工具或委派。session 初始化锁定生成、所有角色及委派目标的配置、内容和工具定义；conversation 创建时完成入口收紧与初始可见性检查，再固定名称、描述、schema、顺序及提醒。后续权限检查不重建列表，恢复不加载同名新版本。动态材料按第 15.1 节沿原准备检查点追加，无单独配置开关。

SDK 函数保存在部署代码中，不序列化闭包。workflow 的 execute、进度投影函数及 planner、investigator、reporter 也进入依赖检查。缺失或不匹配时旧 session 保持 blocked；已提交结果仍可授权读取。不因可选分析 channel 不可用而停止其他 channel。具体版本与 BYOK 规则见第 4、7 章。

feedback 配置属于 channel 服务模块，见第 9 章。内容读取不加载 feedback 模块；经批准的提示词和经验只改变已允许的文本位置，不改变 kind、阶段控制、权限或校验函数。

## 3.2 告警研判：动态计划 workflow

动态计划机制为 P2 独立增量，P1 先实现固定程序流程。下述告警输入输出、判定类别及具体调查配置属于 [D-02 待确认项](../../prd/deferred-decisions.md)，可用 fixture 验证技术接线，不直接对外发布业务 schema。

### 输入、输出和拼装

输入为告警标识及必要字段。模型先制定调查计划，再在每个阶段内进行“观察、查询、判断”的 ReAct 调查，最后汇总报告。程序约束计划范围、阶段推进、预算和输出；处理中不接纳外部补充输入。需要人机持续协作时使用 interactive channel，而不是给 workflow 临时加入输入队列。

```ts
type AlertReport = {
  behavior: string;                 // 观察到的行为类别，例如扫描；不代替威胁判断
  verdict: "benign" | "suspicious" | "insufficient-evidence";
  recommendedAction: "none" | "investigate";
  summary: string;
  evidenceIds: string[];
  missingEvidence: string[];         // 缺少的关键依据；已核实充分时可为空
};
```

行为、威胁判断和建议分别记录，不因为“不需处置”就把扫描改称正常访问。behavior 使用 channel 定义的稳定类别名，readOutput 校验类别，不以 summary 的自由措辞作一致性判断。recommendedAction 只表达业务建议，不执行处置，也不授予封禁权限。证据不足时不得给出无依据的确定判断；未知、未查询和已确认不存在须在依据中区分。版本信息由服务响应提供，模型不填写 contentVersion。

```ts
// SDK 配置草案；角色与校验函数由部署代码定义。
const alerts = defineWorkflowChannel({
  name: "alert-analysis", version: 1,
  instructions: "只做证据分析，不执行处置；区分事实、判断与证据缺口。",
  skills: ["alert-triage"], mcp: ["security-readonly"],
  delegateTargets: {
    endpoint: endpointInvestigation,
    identity: identityInvestigation,
  },
  parseInput: parseAlertInput,
  readOutput: parseTriageReport,
  execute: plannedInvestigation({
    planner: alertPlanner,
    investigator: alertInvestigator,
    reporter: alertReporter,
    limits: { maxStages: 5, maxPlanRevisions: 2 },
  }),
});
```

planner 和 reporter 不配置工具；investigator 可以使用获授权的只读取证和委派工具。三者只是本流程的配置键：planner/reporter 用于直接请求，只有 investigator 实例化为 conversation。它们不是 channel 类型或独立角色服务。部署同时配置每次输入截止时间、阶段执行时限、模型轮次、工具调用及子对话数量上限，不能只靠阶段数约束循环。planner 只根据已固定材料规划；发现缺失证据时将查询放入调查阶段。

报告最终文本为单个 JSON 对象，拒绝围栏、前后解释或多个 JSON 值，不自动修补。行为、威胁判断和建议分别记录；证据不足返回 insufficient-evidence，建议不执行实际处置。

### 计划与阶段

计划保存 version 和有序 stages。阶段包含服务分配的稳定 id、title、objective、completionCriteria。初始候选由模型填写后三项，服务在提交计划时分配 ID；模型不生成内部执行 ID。objective 与 completionCriteria 是调查说明，不是可执行条件语言。程序检查字段、数量、引用及明确可验证的业务范围；实际工具权限仍由调用边界保证，不能声称文字检查证明调查充分或语义安全。初始计划必须有 1 至 maxStages 个阶段，不含可执行代码、endpoint 或权限配置；不合格则失败，不进入规划修复循环。

阶段依次执行，公开状态为 pending、working、completed、failed 或 cancelled。成功阶段结果包含结论、evidenceIds 和 missingEvidence；证据不足可以是正常完成的结论。工具故障由调查对话按既有规则判断是否可继续；调查 turn 失败或最终结果不合格则流程失败；调查 turn 取消时按其真实取消原因结束流程，不统一改写为 failed。失败或取消时尚未执行的阶段标记 cancelled，未完成阶段不得计入完成数。

每个阶段使用独立调查子对话，接收原告警、当前阶段目标、必要的已完成结论及授权证据引用，不复制所有历史。阶段内可以多轮调用工具或并行委派；阶段之间首版不并行。子对话 turn 的 completed 只表示回答已生成，流程仍要校验阶段结果及其证据引用。阶段结论与 completed 状态在同一 commit 保存，之后才通知前端。evidenceIds 引用本输入已提交的工具结果 entry 或随输入固定的材料项，引用粒度不足时附已存附件中的定位；委派结果需带回这些来源引用，不能只有一段无法核验的总结。入口通过 session 读取对应记录并校验归属、存在性和当前授权，ID 存在不代表结论语义正确；最终报告只引用已核验的材料，不增加独立证据数据库。readOutput 负责报告字段校验；入口在 finish 中对解析后的 evidenceIds 再执行上述记录检查，两项均通过才提交业务成功，不要求同步校验函数自行访问存储。

阶段调查的最终结果使用固定结构：

```ts
// plannedInvestigation 的内部结果合同，不是外部业务输出。
type StageResult = {
  conclusion: string;
  evidenceIds: string[];
  missingEvidence: string[];
  planChange?: {
    reason: string;
    remainingStages: {
      id?: string; // 仅原样保留的未开始阶段填写已有 ID
      title: string;
      objective: string;
      completionCriteria: string;
    }[];
  };
};
```

只有发现需要调整后续调查的证据时，investigator 才随阶段结论提出 planChange；未提供即沿用原计划。它获得当前计划与剩余修订额度，但不能自己提交计划。入口先校验阶段结果和候选后缀，再在一个 commit 中保存阶段完成、新计划（如有）、修订次数及下一检查点。该提交必须晚于当前阶段及所属子工作的收尾。首版不在每个阶段后额外调用 planner，不增加额外复核调用或决策子对话。

planChange 只包含未开始的剩余后缀。原样保留项沿用原 ID；修改目标、完成条件或名称的项视为新阶段，不携带旧 ID；新 ID 由服务分配。引用已完成、已删除或未知的 ID、重复 ID 均拒绝。已完成前缀不从模型候选重建，不能改写；需复查时新增阶段并在 reason 中说明，原结论保留。空后缀表示没有剩余调查；被删项仍在旧计划版本中。

maxStages 限制“已完成阶段数 + 当前及未开始阶段数”，因此实际执行次数也不超过该上限；不按已删除的候选阶段扣减执行名额。maxPlanRevisions 限制成功修订次数，实际不变的候选不算修订、不增加版本。maxStages 为正整数，maxPlanRevisions 为非负整数，初始化校验并锁定。初始规划一次、每个阶段一次调查、最后一次汇总构成有限流程，阶段内部还有独立调用限制。达到修订上限后不能改变剩余计划，违规候选作为阶段输出错误终结流程，不静默执行。计划变化不延长期限或重置已消耗额度。

提交时核对阶段开始时保存的 planVersion、stageId、原检查点及 invocation 资格，服务递增版本。校验失败时原计划与已完成前缀不变，当前阶段失败，候选回答保留供诊断；不部分应用“合法的几项”。崩溃后重新校验已经提交的同一 StageResult，不另请求修订建议。

前端展示“已完成 2 / 4 阶段”和当前计划版本；修订后分母可以变化。阶段数不是耗时比例，不生成百分比。规划和汇总作为流程活动显示，不计入调查阶段分母；计划修订在阶段完成提交中体现，不显示虚假的独立执行阶段。

### 顶层上下文与程序控制

workflow 的整体上下文是原 submission、当前计划、已完成阶段结论、证据、缺口和最终结果，保存在 session 的流程检查点中。没有主 conversation、通用 task 或流程 turn，不再复制一套聊天版计划。只有调查需要持续上下文；planner/reporter 各一次无工具模型请求，由程序提供必要材料。

程序为下一阶段选择原告警、共同背景、已采用结论与证据，最后是本阶段目标和完成条件。材料创建时固定，不在每次模型调用前改写。调查按第 15 章追加历史和经验，计划修订只影响后续阶段；ask/send/摘要不能改写流程位置或计划。局部结果先校验且工作收尾才采用。

### 检查点与恢复

| 检查点 | 实际工作与持久事实 |
|---|---|
| plan | request("plan", planner, material)，保存冻结请求/结果；校验初始计划，同批保存计划与下一位置 |
| investigate | investigate("stage." + stageId, investigator, material, deadlineAt)，同批创建 child、输入和初始 turn；等待其结果与收尾，校验结论/修订后同批更新计划及位置 |
| report | request("report", reporter, material)，只使用已提交且可读的计划、结论和证据，保存报告候选 |
| finish | 读取已保存报告，readOutput 与证据校验通过后提交业务结果，不再请求模型 |

阶段 child 的稳定键为 (原 submissionId, stageId)，保存开始时的 planVersion、固定材料及绝对期限。恢复先查原键；已有阶段不重新创建，模型和工具按原 turn 继续。单次请求同样按原 key 找已保存 payload/结果，不从程序第一行重新规划。检查点只引用当前调查或请求，不保存另一份完整 child 索引。

阶段结果和后缀修订校验通过后，在一个 commit 保存阶段完成、计划版本与下一位置；重启复核已保存 StageResult，不另生成修订建议。工具和模型返回但未保存可能再次请求，遵守各自恢复条件，不承诺外部恰好一次。已保存来源使用原内容或不可变附件，不重新查取变化后的证据替代。

内部调查完成不等于外部完成。调查失败/取消按对应原因结束流程，取消尚未完成后代，收尾后才提交终态；迟到结果不能推进计划。失败阶段和未执行后缀由已保存计划及停止记录投影，完成数只统计真正提交完成的阶段。恢复核对流程代码与锁定配置，读取旧结果不加载新版本业务逻辑。

### 最小调用

```text
PUT  /channels/alert-analysis/sessions/<uuid>  {}
POST /channels/alert-analysis/sessions/<uuid>/inputs
     {"requestId":"alert-42","content":{"alertId":"42"}}
GET  /channels/alert-analysis/sessions/<uuid>/inputs/alert-42/events
```

SSE 首先返回当前计划及阶段快照，之后发送计划变化、阶段变化和最终结果。初始计划尚未提交时 plan 缺省、活动为 plan，前端显示“制定计划”，不预填阶段总数。第 2 次不同 requestId 的 POST 返回冲突，同一 ID 的重试返回原凭据。

## 3.3 自然语言生成 SQL

无工具的一次生成边界用于 P0；本节的 SQL 业务形状、方言和知识来源为 [D-03 待确认项](../../prd/deferred-decisions.md)。

### 拼装

```ts
// 单次模型配置；所需 skill 正文由 preloadSkills 明确预装。
const sql = defineGenerationChannel({
  name: "nl2sql",
  version: 1,
  generate: sqlGeneration,
  skills: ["warehouse-schema", "sql-conventions"],
  parseInput: parseSqlInput,
  renderInput: renderSqlInput,
  readOutput: parseSqlOutput,
});
```

`sqlGeneration` 的固定指令规定 SQL 方言、数据使用边界和 `{sql}` 输出格式，不配置额外思考或验证轮次。固定数据集说明排在问题前；调用方提供或按本次输入选择的局部 schema 属于本次材料，随输入或准备结果保存，不写入公共指令，也不为排序改写已接纳输入。模型没有数据库连接、shell 或查询工具。知识过大时由服务选择相关结构，不为缓存发送全部数据库知识或开放任意文件读取。缓存键共享须满足第 8.2 节的全部条件，不复用业务结果。

### 正常路径

HTTP 保存 submission 及 renderInput 结果，单次生成直接准备受控模型请求。readOutput 校验候选后，同批保存原回答、业务 output 与处理终态；失败保留候选供诊断，不返回成功。GET/SSE 读取已保存 output，不创建会话上下文或 turn 来包裹一次请求。

示例输出为 `{ "sql": "..." }`，不作为已确认的业务合同。对应示例的 `parseSqlOutput` 验证字段、非空和长度；实际方言及校验规则确认后由 readOutput 实施。endpoint 原生结构化输出仍为待定。

这里“生成符合要求的 SQL”不等于已经证明语句可执行。首版不访问数据库，也不宣称仅靠字符串检查可以证明 SQL 安全或语义正确。如果调用方要求强制限制为某类语法，应另行选择对应方言的解析器并记录依赖理由，不能用正则模拟完整 SQL 解析。

无工具时正常路径只有一次成功的模型生成，不配置修复、反思或委派对话。网络失败可能触发有界重试；这与业务推理轮次不同。格式不符返回错误，不把半成品作为成功结果。

### 最小调用

```text
PUT  /channels/nl2sql/sessions/<uuid>  {}
POST /channels/nl2sql/sessions/<uuid>/inputs
     {"requestId":"q-1","content":"统计过去七天每天的告警数量"}
GET  /channels/nl2sql/sessions/<uuid>/inputs/q-1
```

## 3.4 交互式威胁狩猎

P2 先实现 followUp、队列和正文流，插入/打断等按独立增量开启。本节的具体工具、报告及页面操作属于 [D-05 待确认项](../../prd/deferred-decisions.md)。

### 拼装

```ts
// Solaris 配置草案；huntingConversation 选择只读调查工具和委派工具。
const hunting = defineInteractiveChannel({
  name: "threat-hunting",
  version: 1,
  instructions: "在授权范围内调查，所有结论须说明证据和不确定性。",
  input: { queue: true, steer: true, interrupt: true },
  manualCompact: true,
  conversation: huntingConversation,
  skills: ["hunting-methods"],
  mcp: ["security-readonly", "asset-readonly"],
  delegateTargets: {
    endpoint: endpointInvestigation,
    identity: identityInvestigation,
  },
});
```

`huntingConversation` 的指令规定调查范围、证据引用格式和证据不足时的表达方式；选择只读查询及委派工具，不加载响应处置工具。委派目标的对话配置在启动时注册。委派工具只接受上述名称和任务材料，不接受模型提交任意系统提示、MCP 地址或权限配置。

### 正常路径

```ts
await session.submit({ content: "调查主机 A 的异常登录", requestId: "q-1" });
await session.submit({ content: "之后调查主机 B", requestId: "q-2" }); // followUp
await session.submit({
  content: "本次也关注关联账号", requestId: "q-3",
  mode: "steer", targetTurnId: activeTurnId,
});
// 用户明确要求立即改变当前处理，前端才发这条控制调用。
await session.interrupt({ requestId: "q-3", turnId: activeTurnId });
```

q-1 启动 turn；q-2 等下一 turn；q-3 若在目标仍活动时接纳，先绑定当前 turn。没有 interrupt 则等安全边界插入；显式 interrupt 有效时收尾当前调用后插入。q-1 与纳入后的 q-3 查询同一结果，q-2 不提前取得该答案。目标已结束或 q-3 已使用时首次中断冲突，不把新指令改投下一轮。这里每次操作独立，不要求前端总是依次调用两种补充方式；默认输入、第二次 Enter 的例子见第 2.3 节。

主对话可以将终端证据和身份信息分别委派给两个子对话。两者拥有独立上下文，返回结果进入父对话的工具结果。首版仅提供前台委派：父工具等待子工作，取消向下传播。HTTP 后续输入只进入主对话，按显式模式投递；子对话初始材料在创建时固定。开启 communication 后可按第 12 章接收内部补充消息，不改变外部 requestId 或原期限。

### 最小调用

```text
PUT  /channels/threat-hunting/sessions/<uuid>  {}
POST /channels/threat-hunting/sessions/<uuid>/inputs
     {"requestId":"q-1","content":"调查主机 A 的异常登录"}
GET  /channels/threat-hunting/sessions/<uuid>/inputs/q-1/events
POST /channels/threat-hunting/sessions/<uuid>/inputs
     {"requestId":"q-2","content":"同时关注关联账号","mode":"followUp"}
```

输入与 SSE 使用不同请求。关闭 SSE 后重新连接，不创建新 session，也不重新提交调查任务。

需要结构化调查报告时，channel 的 readOutput 按行为、判断、建议、证据和缺失材料检查结果；不把这一业务结构加入 core 的通用消息类型，也不套用到 NL2SQL。人工反馈单独关联某个 requestId；修正当前调查走新输入及明确的插入/中断控制，反馈记录不注入活动的主/子对话。

## 3.5 固定间隔 loop

本节为 [L-01 至 L-05](../../prd/loop.md) 的设计合同，已实现的技术范围见[开发记录](../../development.md)。loop 适合周期性复核等长期服务。每轮是有限 workflow，下一轮由时间触发，不等待用户提问，也不让模型决定是否永久继续。领域输入、数据源、专用依赖和归档由应用装配，不属于 core。

### 配置和启动

`defineLoopChannel` 使用 workflow 的普通配置，只增加必填 `intervalMs`（正安全整数，单位毫秒）。每轮有独立有限 deadline；调用和阶段限额沿用 workflow 的请求、调查与检查点范围，不累积为整个 loop 的额度。execute.initial、roles、progress、readOutput 与 workflow 相同；advance 的 ctx 增加只读 `scheduledAt`，表示本轮所属的固定时间点，恢复不重新计算它。无需另包一份 workflow channel 或设置重复的调度类型。

```ts
// reviewWorkflow 是应用提供的普通 workflow execute 配置。
const periodicReview = defineLoopChannel({
  name: "periodic-review",
  version: "1",
  intervalMs: 60 * 60 * 1000,
  instructions: "收集本轮所需证据，按应用规则复核并保存结果。",
  tools: ["collect-evidence", "archive-result"],
  limits: { timeoutMs: 10 * 60 * 1000, maxModelCalls: 8, maxToolCalls: 16 },
  execute: reviewWorkflow,
  parseInput: parseReviewScope,
  readOutput: readArchivedResult,
});
```

示例只展示应用如何装配通用 loop，不冻结领域 schema。应用流程负责取得证据并调用归档工具；需要确认归档完成时，应保存并校验工具回执。所有外部 I/O 仍通过现有工具入口，不能放进定时回调、initial、progress 或 readOutput。数据源、查询窗口、去重与输出形状由应用决定，见 D-07。

创建 session 仅锁定配置。首次 `session.submit({requestId, content})` 经当前授权后，同批保存原输入及解析结果、调度起点、第一轮流程检查点，随后立即执行。该外部输入本身就是第一轮 submission，不额外创建“启动任务”。相同 ID 重试只返回原输入；第二个外部输入返回 409，不接受 followUp、steer、interrupt 或中途改配置。

后续每轮由服务生成独立 submissionId/requestId，沿用首次保存的业务输入，记录可信来源 `schedule` 及 scheduledAt；不重新 parseInput，不伪造用户再次提交。首次输入来源为 `external`，也保存 scheduledAt。来源由服务确认，HTTP 正文不能指定。外部首次 requestId 保留 `loop-` 前缀给服务生成的 ID，例如 `loop-<scheduledAt>`；该前缀在 loop 首次外部接纳时拒绝，其他类型的 ID 规则不变。对已有自动输入 ID 的 POST 仍只按当前读取权限返回原记录。

### 固定节拍与单轮执行

首次接纳时间为 `anchorAt`，也是第一轮 scheduledAt；后续时间点为 `anchorAt + n × intervalMs`，n 为正整数。时间使用 UTC 毫秒，不解释 cron、自然日或时区。定时器只是唤醒提示，实际接纳仍检查持久 nextAt、当前时间、权限、停止和是否有未收尾轮。

授权等待期间可能再次跨过时间点，实际提交按当时的时间选择最近已到点；时钟回拨到 nextAt 之前则继续等待，不提前执行。nextAt 的推进必须是可精确表示的毫秒时间，超出安全整数范围时拒绝启动或阻塞后续调度，不能靠溢出的定时器连续触发。

| 情况 | 处理 |
|---|---|
| 空闲且到达 nextAt | 接纳该时间点的一轮，再启动流程 |
| 正常进程的唤醒迟到，已经跨过多个时间点 | 只取不晚于当前时间的最近时间点，更早的点跳过；不积压补跑 |
| 上一轮仍在执行、blocked 或收尾 | 不创建新输入，不重叠；本轮收尾后取严格晚于收尾时间的下一个固定时间点 |
| 已启动的调度在进程恢复时没有活动轮 | 跳过恢复时已到的所有时间点，等待严格晚于恢复时间的下一个点；不立即补跑；尚未首次提交的 session 保持 idle |
| 时钟向前调整 | 按上述迟到/恢复规则跳过旧时间点，不重复已接纳的点 |
| 时钟向后调整 | 保留持久 nextAt，不重选较早时间点；尚未到期继续等待 |

例如 10:00 启动、间隔一小时，本轮 11:20 才收尾，下一轮为 12:00；11:00 不形成一条排队输入。若空闲服务在 12:10 恢复，则等待 13:00。nextAt 始终只前进；已保存的更晚位置不能因时钟回拨或重复 resume 被退回。

同一 session 至多一个尚未全部收尾的流程。每轮都有独立期限、预算、流程检查点和必要的 conversation，单轮调查仍按第 3.1 节的 request/investigate/save/finish 推进。流程 key 的范围是 `(submissionId, key)`，同名阶段不能读到前一轮结果。轮次不是 turn，也不增加 run、task 或单独的轮次实例。

新轮从固定指令、知识和该轮材料开始。旧对话、摘要、证据及结果不自动加入；需要历史时，通过获准工具显式读取并保存来源。每轮采用时仍检查当前权限，缓存命中也不能替代授权。压缩仅处理本轮某个调查的历史，不负责滚动保存跨轮记忆。

### 持久化与竞争

调度与各轮事实共用 session 的 main.jsonl 和 commitSeq。调度仅需首次输入引用、anchorAt、nextAt、活动 submission 引用及停止/阻塞事实；intervalMs、指令和工具来自锁定配置。不维护另一份轮次列表，历史由 submissions 投影。

首次启动或后续触发都在同一提交中保存本轮身份、scheduledAt、输入来源、有限 deadlineAt、初始流程检查点、活动引用及下一时间点。先保存再执行；同一时间点只能接纳一次。截止时间从实际 acceptedAt 计算，scheduledAt 只标识时间点，不替代期限；重试和恢复不延长期限。恢复已有初始检查点不重新执行 initial；未提交的纯初始化可以重新计算。

首次外部接纳的 parseInput/initial 失败则拒绝输入，不启用调度。后续触发的 initial 失败则保存调度阻塞原因，不留下半初始化轮、不立即重试；宿主修复并 resume 后按空闲恢复规则跳过已到时间点。业务初始化失败不能成为无界定时重试。

流程完成及所属工作全部收尾后，同批保存本轮终态、terminalAt、清除活动引用并将 nextAt 推进到允许的未来时间点。检查点、请求、工具和 child 都保留本轮归属；旧回调只能提交原位置，不能在新轮采用迟到结果。写入不明时停止派发，重新读取完整提交决定继续或收尾。

普通模型错误、输出校验失败或本轮到期，在有限收尾后等待下一固定时间点，不立即重试整个流程。下一轮是新输入，不是失败轮的重试。外部副作用仍可能在本地结束后继续，串行只保证本服务不同时监督两轮；归档工具必须处理自己的去重，不能用定时器或新 requestId 证明外部恰好一次。

### 权限、停止和恢复

调度使用 session 的可信 owner 与锁定范围，不保存一张永久授权票据。每次接纳新轮、派发请求/工具及结果交付都检查当前权限；本轮只使用自己的材料来源，不因同属一个 session 获得历史证据的访问权。后续主动读取旧归档时另查该材料权限。对外读取某轮结果按该轮来源完整检查，禁止裁剪后冒充完整结果。

授权不明、确认撤权或实现不可用均阻止未来触发，调度显示 blocked，不自动轮询权限。活动轮遵循第 5.5 节：运行中确认撤权则失败收尾；恢复时条件不足则 blocked，原期限继续。宿主显式 resume 重新检查；已失败或取消的轮不会复活，可继续的原轮沿检查点恢复，没有活动轮则等下一未来时间点。某轮因 deadline 先结束，也不能绕过已经发现的调度授权阻塞。

`session.abort()` / `POST .../cancellations {}` 持久停止整个 loop，包括未来触发；即使当前空闲或尚未首次提交，也须保存停止事实。取消与接纳使用同一提交边界：接纳先提交则本轮进入收尾，取消先提交则不创建新轮。若本轮成功已提交，保留原成功，仍停止未来触发。全部本地工作有限退出后才确认停止，不删除历史。取消后不接纳新的启动输入，resume 也不重新启用；需要再次开始则创建新 session。本增量不提供仅取消一轮的接口。

session.close、服务关闭或进程中断只停止本地定时器和调用，保留调度；旧句柄及迟到唤醒失效。启动恢复先处理已保存停止和本轮到期，再检查实现、配置与权限。重复恢复不会重置 nextAt 或产生第二个定时器；运行中的正常恢复调用不跳过原定时点。等待、blocked 均不占用模型/工具并发许可。

整个 loop session 使用同一份配置和实现标识。新轮不解析 latest，不自动采用新提示词、间隔或模型；相关实现已改变时恢复受阻。切换版本须先停止旧 session，再创建新的；本增量不实现热更新或多版本执行。

### 查询和进度

loop 的 queue、steer、interrupt、textStream、manualCompact 均为 false。session 视图增加 `loop: {status, intervalMs, nextAt?, reason?}`；status 从现有调度及活动引用投影为 idle、waiting、working、blocked、stopping 或 stopped，不再持久保存一套视图状态，reason 只返回安全原因码。取消收尾优先显示 stopping，收尾后 stopped；没有取消时，恢复或授权受阻显示 blocked，其余按活动轮/定时等待投影。idle 表示尚未首次提交；nextAt 仅在 waiting 返回实际下一触发时间，blocked 时不把一个旧时间显示为承诺。active 表示本轮仍未收尾，不表示长期调度是否启用；session.cancelRequested 来自调度的持久取消事实，各 input 的取消状态仍来自各自处理。

inputs 列表包含首次外部输入与后续定时输入，按接纳顺序分页；loop 输入视图增加 source、scheduledAt 和 deadlineAt。latestInput 是最近一轮，完成后的 output 不代表整个 loop 已停止。读取列表逐项按相应轮检查权限，未经授权的正文不进入结果；调度状态和输入视图的交付规则见第 2 章。

```text
PUT  /channels/periodic-review/sessions/<uuid>  {}
POST /channels/periodic-review/sessions/<uuid>/inputs
     {"requestId":"start-1","content":"复核指定范围"}
GET  /channels/periodic-review/sessions/<uuid>
GET  /channels/periodic-review/sessions/<uuid>/inputs
GET  /channels/periodic-review/sessions/<uuid>/inputs/<requestId>/events
POST /channels/periodic-review/sessions/<uuid>/cancellations  {}
```

wait/SSE 只跟随指定输入，输出采用 workflow 的已保存阶段进度及最终结果，不交付内部模型正文。它们在该轮结束后返回或关流，不等待永久循环结束。调用方轮询 session/inputs 发现新轮，再选择原输入观察；不增加 loop 专用 SSE 或调度资源。刷新、读取和重连均不触发下一轮。

SSE 在异步重新认证之后，按所观察输入重新检查该轮的来源权限，包括心跳。不能用当前轮或仅有调度元数据的读取权代替历史轮的检查。
