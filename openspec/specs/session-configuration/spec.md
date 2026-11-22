# session-configuration Specification

共同 Schema：`session-configuration@0.3.0`（`0.2.0` 起向声明了期限的 workflow 开放 `limits.timeoutMs`）。配置能力只开放宿主声明的选择，不开放完整 channel 或任意 JSON 路径。

## Purpose

调用方可以选择会话后续输入使用的 conversation 指令、模型、输出预算、工具、执行预算、委派限制和 skills；宿主保留能力上限、实现及私密装配信息。

## Requirements

### Requirement: 显式声明的配置面

channel SHALL 可选声明 `configuration`。未声明的字段不可通过 API 设置。声明采用以下共同 JSON 结构；语言层可以提供符合本语言惯例的类型入口：

```json
{
  "conversations": {
    "main": {
      "instructions": {"review": {"label": "代码审查", "value": "私有指令正文"}},
      "model": ["provider/model"],
      "maxOutputTokens": {"min": 1, "max": 4096},
      "tools": ["read"]
    }
  },
  "limits": {
    "timeoutMs": {"min": 1000, "max": 120000},
    "maxModelCalls": {"min": 1, "max": 12},
    "maxToolCalls": {"min": 1, "max": 24},
    "maxTransitions": {"min": 1, "max": 32}
  },
  "delegation": {
    "maxGeneration": {"min": 0, "max": 2},
    "maxChildren": {"min": 1, "max": 4},
    "targets": ["research"]
  },
  "knowledge": {"directory": "/host/SKILLS", "ids": ["software-engineer/archtecture"]}
}
```

所有字段均可省略。conversation 选择器为 generation 的 `generate`、interactive 的 `main`、workflow/loop 的 `execute.configurations` 名称，以及已声明委派模板的 `delegate:<target>`；它绑定确定的配置位置，不创建 agent 实体，不改变其他 conversation 的指令或模型。`instructions` 为非空命名预设，`label` 可省略并以 ID 为显示名；API 只接受预设 ID，不接受原始指令正文。`model` 是非空精确模型 ID 列表。整数范围包含两端，不接受布尔、浮点或不安全整数。工具列表只含该位置原先允许的普通工具；选择进一步收紧 `tools`，持续主 conversation 保留初始化时的普通工具能力上限，不能移除必需的 end 协议或取得系统工具权限。系统创建工具的提示暴露与实际调用均按所属输入的委派代数限制检查。

`limits` 只开放上述每输入预算；generation 只支持 `timeoutMs`，workflow/loop 的 `timeoutMs` 仅在 channel 声明该期限时开放且上限为声明值（覆盖只收紧），interactive 不支持 `maxTransitions`。范围最大值不能超过 channel 的有效宿主上限。`maxOutputTokens` 同时受所选模型上限与上下文预算约束。委派范围不得超过宿主上限，目标只能是已声明目标的子集；没有 delegation 的 channel 不可声明对应选项。全局并发、普通工具批的 `limits.maxConcurrentTools`、队列、重试、凭据、provider 连接、工具实现、回调、结束 schema 和 loop 间隔保持宿主私有。`maxConcurrentTools` 的声明、session 冻结和默认串行规则见 [tool-conversations](../tool-conversations/spec.md)，不属于 `configuration.limits` 的每输入选择。

通过 `configuration.limits` 声明的 `maxModelCalls`、`maxToolCalls` SHALL 是单次外部输入及其全部后代共享的额度，缺省选择使用该输入固定的宿主值。没有开放这些字段的 channel 保持既有 conversation 限额。原 turn 限额仍使用 session 初始化的宿主上限；所选共享额度独立约束逻辑调用，不能通过创建子项重置。模型额度按首次冻结的逻辑请求计数，包含 ask 和压缩摘要；同一冻结请求的传输重试及压缩后的替代请求不重复扣逻辑额度。工具额度按已接纳的 ToolCall 计数，包含系统工具、end 和无效调用；同一 ToolCall 的传输重试受原重试上限约束，不产生第二个逻辑调用。计数从既有请求和工具事实派生，恢复、取消子项或变更后续默认值均不返还额度。

新增请求与共享剩余额度检查 SHALL 在同一输入提交边界完成，防止并行 child 超额。准备超额模型请求时不冻结也不派发该请求，保存整个输入的 `model-call-limit` 失败决定。模型返回的工具批次会超额时 SHALL 保存原调用及未执行的配对回执并以 `tool-call-limit` 结束整个输入；批次中任意工具都不得实际执行。第一持久停止原因仍优先，输入停止覆盖全部未完成后代并中止本地在途工作，迟到结果不得采纳；其他已接纳输入保持原选择，沿既有队列停止规则处理。

#### Scenario: 并行子项竞争最后一个模型额度
- **WHEN** 同一输入的两个 child 同时准备请求且共享额度只余一次
- **THEN** 至多一个新请求可以冻结，另一个使整个输入按 model-call-limit 收尾；不能各自按本地 turn 计数取得一次额度，恢复不再派发超额请求

#### Scenario: 取消子项后再次委派
- **WHEN** 一个子项已消耗逻辑请求额度后被取消，父级再创建子项
- **THEN** 原消耗仍计入同一输入，新的子项不能得到重新开始的共享预算

#### Scenario: 共享工具额度用满后的安全重试
- **WHEN** 输入已接纳一项 ToolCall、共享 maxToolCalls 为 1，安全重放工具的首次 attempt 在关闭时中断，宿主原重试与 turn 额度仍允许再次尝试
- **THEN** 恢复可重试原 ToolCall，不新增逻辑调用或返还额度，不得用所选共享额度代替宿主重试限制；业务取消仍禁止恢复执行

#### Scenario: 私有配置不能通过选择器修改
- **WHEN** 调用方提交未声明的 conversation、字段、指令 ID、模型或工具，或数字超出范围
- **THEN** 返回 400 `invalid-configuration`，整个更新不提交，不启动模型或工具；不得忽略未知字段或部分采用

#### Scenario: 模型与输出额度组合不成立
- **WHEN** 两个选择分别在开放范围内，但组合超出所选模型的输出额度，或输出和固定 headroom 不能容纳在上下文额度内
- **THEN** 原子拒绝该组合，原会话默认值不变

配置更新只检查静态预算组合；未来输入与历史的实际长度在请求准备时按既有 context-budget 与压缩合同检查。

### Requirement: skills 的目录选择器

`configuration.knowledge` SHALL 是 skills 选择器。宿主提供一个目录，SDK 递归发现其子目录内名为 `SKILL.md` 的 UTF-8 普通文件；ID 是文件所在目录相对该根目录的路径，分隔符为 `/`，保留原拼写和大小写。例如 `SKILLS/software-engineer/archtecture/SKILL.md` 的 ID 为 `software-engineer/archtecture`。根目录直接存在的 `SKILL.md` 没有相对目录 ID，新 session 初始化 SHALL 拒绝该布局。扫描 SHALL 不跟随子目录或文件符号链接；它们不进入目录。可选 `ids` 进一步限制公开目录，所有指定 ID 必须实际存在且不可重复；省略时开放全部发现的 ID。API 仅接受精确目录 ID，不接受文件路径、父目录、glob 或前缀匹配。

宿主装配时 SHALL 验证声明结构和模型目录，不读取 skills 文件。每个新 session 初始化时 SHALL 读取当前目录内容并保存其私有快照；同一服务中新建 session 可以采用文件更新后的内容。新的部署或磁盘文件变化不得替换既有 session 的技能正文；重新打开或恢复已有 session 不得访问原目录，目录被删除也不得阻断恢复。输入接纳固定选中 ID 对应的内容。所选 SKILL.md 作为带来源 `skill:<id>` 的参考材料进入模型上下文，不授予工具或委派权限；不自动读取其链接的文件。原 `channel.knowledge` 静态材料仍可由宿主使用，但不作为任意文件选择 API。公开目录只包含 ID，不能泄露根路径或正文。

所选技能的 `skill:<id>` SHALL 进入所属输入的材料来源检查，接纳、实际派发、读取衍生成果及恢复沿用 session-service 的当前授权规则；不能只在 PUT 时检查，也不能让未选技能要求额外权限。历史成果读取涉及多个输入时检查这些成果的原技能来源。

#### Scenario: 同名叶目录位于不同深度
- **WHEN** 目录同时包含 `a/review/SKILL.md` 和 `b/review/SKILL.md`
- **THEN** 分别使用 `a/review` 和 `b/review`，选择其中一个不会包含另一个或其父目录的技能

#### Scenario: 文件变化及显式恢复
- **WHEN** 输入接纳后技能文件被修改或删除，随后服务关闭并显式恢复
- **THEN** 恢复使用已保存的所选正文与原来源，不重读文件、不替换成新内容；当前材料授权仍须成立

### Requirement: 会话默认选择的公开资源

服务 SHALL 提供 `GET` 和 `PUT /channels/:channel/sessions/:sessionId/configuration`，及对应 SDK 方法。GET 返回 `{sessionId, commitSeq, branchId?, options, values}`。`options` 只投影声明字段：指令映射仅含 `{label}`；模型、工具、范围、委派目标原样公开；knowledge 仅为可选 ID 数组；discoverableSkills 仅为发现声明中当前可披露的准确 ID 数组。`values` 是当前显式选择，缺省字段使用 session 初始化时的宿主默认值；其中 discoverableSkills 亦只投影当前可披露的 ID。没有开放配置的 session 返回空 options 和 values。

PUT 接受 `{values, branchId?}`，以一次原子提交**完整替换**显式选择；`values: {}` 恢复初始化默认值。值结构为 `{conversations?: {<selector>: {instructions?: <presetId>, model?: <id>, maxOutputTokens?: <integer>, tools?: [<name>]}}, limits?: {...}, delegation?: {maxGeneration?, maxChildren?, targets?: [<name>]}, knowledge?: [<skillId>], discoverableSkills?: [<skillId>]}`。不接受 `null`、重复数组项或额外字段。支持 branch 的 session 必须携带当前 branchId；过期分支返回 409。更新由现有 session Journal 串行提交，返回同 GET 的视图；相同选择重试不产生业务工作，也不需要新的业务输入 ID。

GET 需要当前 read 权限，PUT 需要 `configure` 权限；更新检查所选模型和材料的当前权限，不要求旧选择或历史工具成果的读取权限，执行仍按原有 execute/tool 检查。尚无输入时的读取只检查 session 元数据权限，披露 discoverableSkills 中的具体 ID 另须该项当前 read；新输入按即将固定的选择检查执行权限，已接纳输入及其成果按原选择检查，不能额外要求未使用的宿主默认模型权限。权限未知返回 503，拒绝返回 403。配置回执及读取只返回选择元数据，不返回 provider、指令正文、技能正文或任意工具参数。读取和更新均不启动、恢复、取消或打断业务工作。关闭、提交失败和失去提交资格遵循 session-service。

#### Scenario: 无配置权限的可读用户
- **WHEN** 主体可 read session，但不能 configure
- **THEN** 可以读取公开选项，PUT 返回 403，已保存默认选择及执行状态不变

#### Scenario: rewind 与默认选择
- **WHEN** interactive 或 workflow 从安全点 rewind
- **THEN** 新分支继承安全点当时的默认选择；旧分支输入继续保留原选择，过期分支的 PUT 不得影响新分支

### Requirement: 接纳边界固定配置

默认选择 SHALL 在输入持久接纳的同一提交边界固定，之后该输入所有阶段、重试、ask、委派、压缩与恢复均沿用这一选择。配置更新在已有输入之前或之后提交，分别决定该输入采用新或旧选择；排队期间的更新不能改变已接纳输入。重复 requestId 返回第一次接纳事实。generation 只有其唯一输入；loop 每个新定时轮在接纳时取得当时选择，不改变固定时间锚点；workflow continuation 是新输入并在接纳时取得选择。

interactive 的历史消息和原冻结请求 SHALL 保持不可变；后续输入使用自身的当前指令和所选技能构造上下文前缀，不能把旧指令继续当作当前指令，也不能删除历史用户输入、工具配对或停止说明。前缀变更须与历史压缩投影兼容。恢复校验须按请求实际所属输入核对模型和预算，不得按当前默认值核对历史请求。

#### Scenario: 运行中切换后有排队输入
- **WHEN** A 正执行，B 已接纳排队，更新默认模型/指令/预算/skills 后接纳 C
- **THEN** A 和 B 保持旧选择，C 使用新选择；更新不会中断 A、重设 B 的期限或污染 A 的冻结请求

#### Scenario: 配置更新发生在输入授权等待期间
- **WHEN** 输入按默认选择 A 等待授权，随后更新 B 先于该输入提交
- **THEN** 接纳重新读取并授权 B，再在同一提交边界固定 B；不能仅授权 A 后接纳 B，也不向客户端暴露内部配置竞争错误。若 B 无当前执行权限，输入不被接纳；已接纳的重复 requestId 仍按原输入及其读取权限返回

#### Scenario: 子项权限和代数不能跨输入放宽
- **WHEN** 输入产生子 conversation 后，调用方提高后续默认委派限制或工具选择
- **THEN** 已有父子树保持原输入限制和子项出生权限上限；创建 prompt 与实际提交均使用原限制，不能获得兄弟、父级或新默认值的额外权限

### Requirement: 配置选择基于有效工具交集
configuration.conversations 中 workflow selector SHALL 对应 configurations 的具名配置，interactive 的 main、generation 的 generate 及 delegate:<target> 保持原名称。工具选项 SHALL 从 session 快照与 conversation 选择求交后的有效用户工具中选择（省略选择时为 channel 上限）；输入持久接纳时固定，排队、重试、委派及恢复沿用该选择。配置不开放 role、modelTools 或系统工具权限。

#### Scenario: 省略工具声明后收紧
- **WHEN** conversation 未声明 tools、channel 允许 A/B，宿主开放 A/B 选项且输入选择 B
- **THEN** 该输入及其归属执行按 B 收紧；后续默认值变化不改变原输入

### Requirement: 宿主独立声明可发现的技能目录

SDK SHALL 接受可选宿主配置 `configuration.discoverableSkills`，结构为 `{directory?, entries, catalogBudgetTokens?}`。`entries` 是有序数组，每项恰含三个非空字符串 `{id, description, whenToUse}`。ID 是 `SKILL.md` 所在子目录的精确相对 ID，沿用 `knowledge` 的大小写、分隔符、UTF-8 普通文件及排除符号链接规则。简介与适用场景由宿主在 `entries` 中显式提供。不得从文件名、正文首段、YAML frontmatter 或模型生成内容推断元数据。`catalogBudgetTokens` 是宿主为目录与技能工具声明分配的正安全整数 token 上限，缺省 512。宿主只配置发现时须提供 `directory`。同时配置 `knowledge` 时共用 `knowledge.directory`，须省略发现声明的 `directory`，以保证一个 session 的同一 `skill:<id>` 只指向一个快照条目。

宿主装配 SHALL 校验结构、重复 ID、空白元数据、预算与未知字段。新 session 初始化时再将每个 ID 按原拼写对应到同一次扫描，任一声明 ID 无对应文件则整体以 `invalid-configuration` 失败，不发布部分 session。会话私有快照覆盖两种允许集的并集，固定元数据与完整正文，保存成功后才可发布初始化。`knowledge.ids` 只约束必备技能的可选项，发现声明可以列入另一 ID；重叠 ID 共用同一正文。公开选项、观察与错误不得输出宿主路径或正文。

#### Scenario: 一个普通 Markdown 文件只用于发现

- **WHEN** 宿主的 `knowledge.ids` 仅含 `policy`，发现条目仅含 `sales/refund`；后者是没有 frontmatter 的 UTF-8 文件
- **THEN** 新会话保留两份正文，`options.knowledge` 仍只有 `policy`，发现元数据逐字段取自宿主声明；配置 `knowledge: ["sales/refund"]` 被拒绝

#### Scenario: 相似 ID、缺项或多个根目录

- **WHEN** 宿主声明 `a/review` 和 `b/review`，磁盘只有 `a/review` 或 `b/review` 是符号链接
- **THEN** 创建失败，不按叶名、前缀或链接补齐；补上真实文件后新建会话才能固定两项
- **AND** 两个声明同时提供目录、重复准确 ID 或元数据缺项时，装配即拒绝，零文件扫描

### Requirement: 输入冻结独立的可发现范围及技能快照

公开配置 SHALL 在已声明时增加 `options.discoverableSkills` 与 `values.discoverableSkills` 两个准确 ID 数组。宿主默认是已声明 entries 的 ID 队列，省略发现声明时字段缺省、能力关闭。`configure` 沿用完整替换和分支检查，接受不重复的精确子集，`[]` 显式关闭，省略该字段恢复创建时的宿主默认。提交前检查配置动作，对形状合法的本次显式 ID 先复核请求主体对该 `skill:<id>` 的当前 `read`，再报告它是否属于可选项。无权主体不能通过不同错误探测隐藏 ID；拒绝或不可确认均零写入。读取配置或交付更新回执时，发现字段只投影当前 `read` 明确放行的 ID，隐去明确拒绝项的 ID、位置、数量及元数据；本次披露所需授权不可确认时返回 503，不发出部分视图。`knowledge` 的选项、默认空选择、显式更新和必备来源检查沿原合同。

每个输入 SHALL 在持久接纳时固定其两份选择及所属会话快照。必备清单沿用接纳与实际派发检查。发现范围只给本输入设置上限，接纳不以其全部条目可读为前提。重复 requestId、已排队输入和子项沿原输入选择，后续默认值仅用于后来接纳的输入。相同 ID 在两份输入清单相遇时，按必备语义提供一次正文，本输入的模型发现目录去掉该项。打开、重绑与显式恢复须使用该 session 的快照。旧 session 缺少发现声明时按原配置解释，发现范围为空；新版快照中必需的元数据、正文或身份失配时报持久数据损坏，禁止回读当前部署目录修补。

#### Scenario: 发现和预选的默认值互不扩张

- **WHEN** 宿主只声明发现目录 `a`、`b`，初始化后先提交 A，再显式配置 `discoverableSkills: []` 后提交 B
- **THEN** A 可在本输入的会话范围内发现 `a`、`b`，首轮没有这两项的正文；B 没有技能发现入口。恢复默认并再次接纳只影响后来的输入
- **AND** 如另一输入同时将 `a` 选为必备和可发现，其首轮有一次 `a` 正文，目录只可再列 `b`

#### Scenario: 文件变化与冷开

- **WHEN** S1 创建后磁盘上的技能被修改、宿主修改简介并创建 S2，继而删除整个目录，关闭服务并冷开 S1
- **THEN** S2 采用新版，S1 的读、重绑及显式恢复仍用旧简介、旧正文和原绑定。只读打开不执行技能调用，重复输入不重新扫描，缺失旧快照不能用 S2 的内容代替

#### Scenario: 分支继承默认选择

- **WHEN** 旧分支在安全点之后扩大可发现选择，再 rewind 至该安全点并接纳新输入
- **THEN** 新输入只继承安全点时的配置；旧输入继续绑定原选择，拿过期 branchId 更新返回 `stale-branch`，未发布的选项不能穿越分叉
