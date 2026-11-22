# 会话技能目录、精确加载与材料来源

## 工作树现状

三套 SDK 在 channel 声明期接收 `configuration.knowledge = {directory, ids?}`，到新建 session 才递归扫描 `SKILL.md`。`ids` 省略时取扫描出的全部准确相对目录名，显式 ID 只开放列出的项，默认 `values.knowledge` 为空。选择 `values.knowledge = ["policy"]` 才将 `skill:policy` 和相应参考正文带入所属输入。公开配置只列 ID，私有快照保存 UTF-8 正文，文件没有必填 frontmatter。会话重开读取旧快照。[现行共同合同](../../specs/session-configuration/spec.md) · [TypeScript 快照](../../../typescript/src/session/skills.ts) · [Python 快照](../../../python/src/solaris_agent/session/skills.py) · [Rust 快照](../../../rust/src/session/skills.rs)

现有 provider 投影会枚举 `request.sources` 中的 `skill:` 项，逐一从快照追加正文，预算估算也使用这个投影。现有普通工具允许取名 `load_skill`、`search_skills`。三语言目前均没有模型技能目录、技能搜索或精确加载系统工具。引入目录来源后，若继续枚举所有 `skill:`，仅在搜索回执中见过简介的模型就会在下一轮收到整本手册。[TS 投影](../../../typescript/src/core/model/skillText.ts) · [Python 投影](../../../python/src/solaris_agent/core/model/skill_text.py) · [Rust 投影](../../../rust/src/core/model/skill_text.rs) · [现有工具保留名](../../../typescript/src/definitions/tool.ts)

## 宿主声明与输入选择

以下是拟新增的宿主声明示例。`knowledge` 与发现清单共享一个扫描根，允许集相互独立。

```json
{
  "knowledge": {"directory": "/srv/skills", "ids": ["policy"]},
  "discoverableSkills": {
    "entries": [
      {"id": "sales/refund", "description": "退款复核步骤", "whenToUse": "核对退款申请或退款时限"},
      {"id": "sales/exchange", "description": "换货处理手册", "whenToUse": "处理规格不符的换货请求"}
    ],
    "catalogBudgetTokens": 512
  }
}
```

只部署按需参考时可单独配置 `discoverableSkills`，在其中给出 `directory`。两个声明同在时由 `knowledge.directory` 唯一定位根，第二个目录字段属于配置错误。`entries` 必填，可为空；顺序来自宿主，ID 与实际扫描所得相对目录名逐字相等。空串、空白简介或场景、重复 ID、非正安全整数预算和额外字段均拒绝。前缀、父目录、大小写折叠、绝对路径、`.`、`..` 和 glob 都不构成替代匹配。宿主可以给没有标题或含 YAML 片段的原文件提供相同的准确元数据。创建时只保留两类允许集实际用到的文件，内容或元数据不能随后被部署对象的原地修改替换。

| 边界 | 必备指导 `knowledge` | 可发现参考 `discoverableSkills` |
| --- | --- | --- |
| 会话创建 | `options.knowledge` 取既有允许集，默认选择 `[]` | `options.discoverableSkills` 取 entries ID，默认选择全部 entries；基本会话读权通过后，逐项过滤新字段的当前可读投影 |
| 显式配置 | `values.knowledge` 精确选择要展开的正文 | `values.discoverableSkills` 精确收窄允许发现集，`[]` 关闭；沿用 `configure` 完整替换语义，提交和回执仍受当前权限约束 |
| 接纳输入 | 固定精确顺序、快照身份及其必需来源 | 固定选择和宿主预算。列表只是能力上限，未披露的候选不进入输入的必需读权集合 |
| 准备请求 | 原选项在现有发送位置加载，完整正文进入原预算 | 只在有发现能力的 answer 中计算目录。先去除本输入已预选的项，再逐项确认可披露性 |

`configuration()` 继续返回 `{sessionId,commitSeq,branchId?,options,values}`。PUT 对应的原生 `configure` 仍要求 interactive/workflow 当前 `branchId`。读取时过滤新字段中明确失权的 ID 并保持可读项相对顺序，结果不含目录条数差额。读权不可确认时返回 503、零部分视图。更新在最终提交前准备已授权回执并重核分支及提交资格，避免产生已知无法交付回执的配置写入。提交时先做结构校验和当前 `configure` 检查。对本次显式提供、形状合法的发现 ID，先问主体对该 `skill:<id>` 的当前 `read`，再报告允许集成员资格。被禁止或无法确认读取的名称无论是否存在均得到同一相应授权结果，失败不更换旧选择。省略该字段恢复宿主声明的默认上限，仍须逐项授权才可披露；授权暂缺的候选不会使不使用它的输入接纳失败。A 已接纳后修改默认值，排队的 A、A 的后代、重复 requestId 均不跟随修改。主 turn 以请求原 owner 的输入选择为准，steer、排队或兄弟输入不与它取并集。[配置与分支](../../specs/session-configuration/spec.md) · [请求归属](../../../typescript/src/core/execution/interactive/turn.ts)

## 在实际模型请求中选择目录

1. 从 answer 的 session 快照、输入、分支、conversation 和 turn 确定上限。宿主显式开放发现即可在 interactive 主轮或调查/child 中提供技能系统工具，无需增加普通工具名。generation、workflow/loop direct、ask 和压缩摘要没有模型技能操作入口。它们若按既有合同需要必备指导或消费转述，仍核对自身冻结材料。
2. `skill:<id>` 当前 `read` 明确放行的候选才进入本次模型候选集。明确拒绝的可选候选不参与目录大小、模式选择、匹配或排序。检查发现范围内条目时有读权不可确认，本次披露暂停，沿原 blocked 检查点且零交付。若有权判定的结果为空，提示与两个 schema 均省略。以原 provider 估算器计算附加提示、条目和工具声明相对同一基础请求的增量，增量须 `<= catalogBudgetTokens`，同时含历史、现有工具、必备正文的完整输入估值须严格 `< contextTokens - reservedOutputTokens - headroomTokens`。估算和发送使用同一份实际投影。
3. 可容纳整份目录时，按声明顺序列出 ID、简介、适用场景，冻结本次可加载名录。超额时使用固定领域提示“可搜索本会话的参考手册，按返回的完整 ID 加载”，不拼接任何受限条目或统计。首次大目录请求只声明搜索。最近一次成功的搜索配对进入本 turn 历史后，下一请求再冻结准确可加载 ID 和加载 schema。W-05 的替代 answer 继承源 answer 的技能目录模式、实际元数据、可加载 ID 和技能 schema。压缩后空出的空间不触发重新发现；采用时只可按独立召回合同补 `recall` 和必要的 `read_artifact`。替代请求按真实投影重新检查预算，派发前重新检查全部必需来源。
4. `search_skills` 的唯一参数是 `query`，`load_skill` 的唯一参数是 `id`。二者 schema 都是要求该字符串字段的 object，`additionalProperties:false`，查询去掉首尾空白后限 1 至 256 个 UTF-8 字节，空白或越界按 `invalid-arguments` 配对。搜索先筛当前可读候选，再在 `id`、`description`、`whenToUse` 上匹配。首版可用剔除首尾空白后的精确 ID 优先和字面子串，其余同分按宿主顺序。固定快照、查询、权限与预算时结果可复现。无需索引或辅助采样，候选以外的词频不得影响结果。
5. 搜索至多返回五个完整条目。用完整序列化后的 JSON 按工具回执字节上限与目录 token 分配额取能放下的匹配前缀，一个整项都放不下时用 `skill-catalog-budget`。无匹配返回 `{"items":[]}`，只说明当前可读范围。最近一次有序配对的成功结果替代旧结果，空结果清空。ID 不自动跨 turn、新输入、分支或 child 延续。小目录的清单和大目录的已发布结果决定精确加载资格，模型不能在同批边搜边猜。
6. 加载先验证发起请求的受信工具身份和可寻址范围，复核操作与条目读权，再读取同一 session 中的完整正文。例如成功回执 `{"id":"sales/refund","body":"退款应在……"}` 需完整适配现行模型工具回执上限（8192 UTF-8 字节，包含 JSON 包装和转义）。达上限可成功，超过一字节用 `skill-too-large` 工具失败配对。不给预览片段、附件或文件名。只有回执成功时才新增这份正文作为参考证据，不跟随 Markdown 链接，也没有 `resource`、分页、脚本查找或执行入口。

目录分配额独立于模型总窗口，既不能挤占输出预留，也不能扩大已有的最大工具/模型次数。最小模式必需声明超过目录分配额即以 `skill-catalog-budget` 失败。真实请求超出模型输入额度，按现有规则只在有合法闭合前缀时尝试一次阻塞压缩，否则 `context-budget`、零派发。成功工具证据在下一 answer 的总预算失败后仍可依原授权读取。一次 `search` 或 `load` 各算一个已接纳 ToolCall，查询不会暗中采样模型。[完整上下文与工具批合同](../../specs/tool-conversations/spec.md)

## 冻结、授权和重开

| 事实 | 取得与保存的依据 | 再次交付时检查 |
| --- | --- | --- |
| 输入预选正文 | 所属输入的 `selection.knowledge`、原会话快照、有序 ID | 按预选清单展开，全部选中来源当前可读，原有模型/执行权成立 |
| 小目录、搜索结果 | 可读条目的元数据及准确 `skill:<id>`，冻结实际列表；搜索回执归原 call | 在实际派发和交付边界核对这些来源；元数据不能因已有快照或旧 allow 自动放行 |
| 加载正文 | 原请求已声明的系统身份、参数、可加载 ID 和同版快照；保留稳定 callRef、证据、配对 | 可寻址后检查该系统操作和 `read(skill:<id>)`，读取其事实或再发送时按原来源复核 |
| 派生内容 | 合并给该请求、工具或协调调用的实际材料来源。如摘要用了 A、B 即保存 A、B，即使结论只引用 A | 回复与工具事实、子项收件与转述、采用摘要的请求、公开输入结果、响应/预览/历史、显式恢复均按自身所消费的闭包复核 |

将“请求要展开的必备正文 ID”与“请求依赖的授权来源”分别冻结；两者可重合，只有前者驱动正文投影。例：输入没有预选 `sales/refund`，只见到该条搜索结果，下一请求带 `skill:sales/refund` 来核对元数据。provider 可以收到简介，但不会因此收到正文。随后精确加载成功，正文只由原工具回执提供一次。转述或召回同一段材料也只传播授权依赖。不得只给加载回执加标签而丢掉看过目录的模型回复、据此生成的普通工具参数/结果或摘要来源。对依赖已披露材料的必需读权，拒绝则零材料交付，不可确认则按原检查点 blocked、等待显式恢复。单次可选加载的已知拒绝只失败该操作；若后续请求本身还依赖已失权的历史材料，也须按该请求独立停止。数值预算查询沿用既有元数据读权。[请求与结果授权](../../specs/session-service/spec.md) · [来源与压缩范围](../../specs/timeline-branches/spec.md)

session 拥有快照，输入拥有可发现上限，conversation/turn 拥有命中和工具配对，冻结请求拥有那次实际声明与交付版本。安全点前可达的已提交事实可继承并按原 owner 读取，截点之后的兄弟事实不可寻址。继承没有给新 turn 签发新命中。新会话可以读取改变后的目录；既有会话在 `open`、`recover`、`rebind`、重试或索引重建时只用自己的正文和元数据。旧快照没有发现字段即不启用；旧冻结请求按可识别的历史布局和原输入还原其原投影，不回填新工具或把新式授权来源喂给旧展开逻辑。新版已声明的快照必需项缺失则 `corrupt-session`，不能冒充空目录。

证据先提交，配对与停止按既有批次原序发布。关闭等待本地工作退出，旧句柄失去提交资格。显式 `recover` 优先处理终态、已保存停止、到期、取消及当前授权，再按原 deadline/剩余次数复用已提交结果，将未闭合处按原调用身份收尾。派发已登记而结果未提交的搜索或加载按原调用收束中断/结果未知，读操作也不自动重做；已提交证据才能用于补配对。零额外额度、零重做混合批已执行的业务工具。落盘结果不明先重读，不能以旧内存确认成功。[停止与显式恢复](../../specs/session-service/spec.md) · [工具证据与恢复](../../specs/tool-conversations/spec.md)

## 同名普通工具的升级

新版将两个名字加入全局系统保留名。普通本机定义沿现有保留名错误拒绝，server 装配与显式 MCP 列举/刷新也须校验经过前缀映射的最终名称；即使未启用发现或 channel 没有选择该工具，冲突仍然拒绝。失败刷新保留原整体注册面。使用同名业务工具的宿主升级前先结束或用旧部署收尾在途工作，为新工作更改普通工具名（或 MCP 前缀）、同步 channel/选择器引用，再装配新版本。冻结的每项工具绑定记录可信来源类别及操作身份。旧普通工具调用无新版系统身份，按原绑定、prepared、来源、授权与 replay 解释；原实现不可得或 unsafe 结果未知时依原合同处理，不能回退到同名系统加载器或新名处理器。历史读取继续使用已存证据。[工具分层与实际冻结](../../specs/tool-conversations/spec.md) · [三语言任务](tasks.md)
