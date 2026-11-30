# session-configuration Specification

共同 Schema：`session-configuration@0.4.0`（`0.2.0` 起向声明了期限的 workflow 开放 `limits.timeoutMs`）。配置能力只开放宿主声明的选择，不开放完整 channel 或任意 JSON 路径。

## Purpose

调用方可以选择会话后续输入使用的 conversation 指令、模型、输出预算、工具、执行预算、委派限制和 skills；宿主保留能力上限、实现及私密装配信息。

## Requirements

### Requirement: 显式声明的配置面
SDK SHALL 通过统一的服务器级资源目录（Providers、Models、全局注册业务 `Tools`、可发现 `Skills`）与声明式 `Profile` 集合构建配置面，SHALL NOT 要求宿主按固定通道重复声明隔离配置。每个 `Profile` SHALL 显式声明模型引用、系统指令、允许的业务工具子集（含可选延迟加载列表 `deferredTools`）、`CompletionPolicy`、上下文压缩策略、子对话派生配额与三维执行预算，所有未注册的模型或工具引用 MUST 在装配期立即拒绝。

#### Scenario: 装配期拦截引用未注册业务工具的 Profile
- **WHEN** 宿主声明的 `Profile` 在 `tools` 列表中包含未在全局工具表注册的工具名
- **THEN** SDK 在服务装配期立即抛出结构化配置校验错误，拒绝启动无效配置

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
创建 `Session` 或派生子 `Conversation` 时，宿主或父对话 SHALL 通过具名 `profileKey`（或内联 `Profile` 覆盖）指定目标对话的初始运行配置。根对话默认继承该 `Profile` 允许的业务工具与技能目录范围；子对话的有效业务工具上限 MUST 与父对话的 `birthTools` 求交并持久冻结。

#### Scenario: 具名 Profile 同时复用于根对话与受限子对话
- **WHEN** 全局定义具名 `Profile` `analyst`（声明工具 `A, B, C`），父对话仅拥有 `birthTools = [A, B]` 并以 `analyst` 派生子对话
- **THEN** 子对话成功绑定 `analyst` 的指令与完成策略，且其冻结的 `birthTools` 精确收敛为 `[A, B]`

### Requirement: 接纳边界固定配置
每当 `Conversation` 从 `'idle'` 接纳新一轮输入并冻结模型请求时，运行时 SHALL 原子固定本轮激活的 `Profile` 快照、模型目录身份、已准入工具集合（`activeBinding.tools`）与可见技能目录快照；运行途中外部重绑配置 SHALL NOT 污染已在途采样的冻结请求。

#### Scenario: 接纳后修改全局默认配置不影响当前在途轮次
- **WHEN** 对话接纳输入进入 `'active'` 采样后，宿主更新会话默认 `Profile` 指向另一模型
- **THEN** 当前在途采样保持接纳边界冻结的原模型与工具集直至安全边界切换

### Requirement: 配置选择基于有效工具交集
当宿主在创建或更新 `Conversation` 配置时提供可选工具子集覆盖，运行时 SHALL 将其与目标 `Profile.tools`（子对话还须与 `birthTools`）求交得到最终有效业务工具集；在轮次持久接纳时固定该有效工具集合供排队、重试与恢复沿用，且 SHALL NOT 开放由外部参数直接伪造或越权开启系统保留内置工具。

#### Scenario: 对话级工具覆盖自动收敛于 Profile 与 birthTools 交集
- **WHEN** 子对话 `birthTools` 为 `[A, B]`，宿主请求覆盖选择 `[B, C]`
- **THEN** 持久接纳的有效业务工具集精确固定为 `[B]`，`C` 不被激活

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
