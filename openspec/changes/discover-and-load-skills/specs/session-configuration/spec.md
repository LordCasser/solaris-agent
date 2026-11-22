## MODIFIED Requirements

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

## ADDED Requirements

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
