## MODIFIED Requirements

### Requirement: 父子与轮次归属

session 范围 SHALL 包含所有已登记的主处理、直接请求、调查、监督子项、ask、摘要和 loop 各轮 attempt。输入范围 SHALL 由该输入的已纳入执行关系确定；调查范围 SHALL 同时绑定外部 requestId 与 investigationRef，避免不同轮同名引用串用。摘要归属被服务请求的原输入/turn/调查，保留独立 requestRef 与 summary 用途。

父范围 SHALL 直接从该范围的唯一 attempt 集合计算，不再追加子范围小计。同一 turn 关联多个输入时，输入范围可重叠，不能将这些视图相加为 session 总量。未纳入的 queued/discarded 输入 SHALL 返回空执行统计。

#### Scenario: loop 两轮有同名调查
- **WHEN** 两个轮次均使用局部调查名 scan，分别使用不同 provider/model
- **THEN** session 总量包含两轮，指定 requestId 与实际返回的 investigationRef 只统计该轮；不得仅扫描当前活动轮、接受局部名作为别名或跨轮合并

#### Scenario: 调查包含摘要
- **WHEN** 父 workflow 包含调查的 answer attempt 及该调查的 summary attempt
- **THEN** 父输入与调查范围各可看到对应两次调用，session 仅计这两个 attempt；purpose 分组分别归 answer 和 summary，不额外加 child 小计

输入范围 SHALL 包含原外部 submission 的监督子项，即使其拥有不同 child turn；原主 turn 的已纳入关系仍可形成重叠输入视图。ask SHALL 使用目标角色的锁定模型身份，并归发送方 conversation、原输入及调查树；其上下文来源不是计量接收者。

workflow/loop 的 investigationRef SHALL 仅接受程序调查实际返回的无 parent 根引用，并包含该 conversation 及按冻结父关系属于它的监督后代。摘要沿被服务请求归属。内部 child key、生命周期 conversationId 和局部调查名 SHALL NOT 作为统计查询别名；interactive 的 investigationRef 查询仍返回 404 usage-scope-not-found。

#### Scenario: 不同 child turn 与发送方 ask
- **WHEN** 父调查创建两个子项，其中一次 ask 使用目标的另一个目录模型
- **THEN** 输入和父调查分别包含整个监督树的唯一 attempt，ask 按目标 selected key 分组、归发送方，不能归目标调查或因 child turn 不同漏计

#### Scenario: 内部 child 身份不能扩展查询入口
- **WHEN** 查询者用内部 child key 或生命周期 conversationId 作为 investigationRef
- **THEN** 返回 404 usage-scope-not-found；既有公开根调查查询仍包含其后代用量

#### Scenario: 后续输入与 rewind 不改变旧消耗
- **WHEN** 主 conversation 进入另一 turn，或 rewind 到没有当前主 turn 的初始点
- **THEN** 旧 child 和 ask 的已提交用量仍可按原输入和物理 session 读取，不要求父项仍在当前活动 turn，不重绑新输入


### Requirement: 固定模型与用途分组

byModel 和 byPurpose SHALL 分别把同一范围的 attempt 完整且不重叠地划分；每组沿用相同统计值。模型使用冻结的完整 provider/model，禁止用 wire 响应 model 或当前目录改名；用途使用原请求保存的实际用途。每个维度的分子、分母及计数先求和再算比率，不平均各组比率，也不把两个维度相加。

#### Scenario: 相同 wire model 的两项目录
- **WHEN** a/shared 与 b/shared 分别消耗 300、150 个完整 token，响应均为 same-wire-model
- **THEN** byModel 保留两行和各自消耗，totals=450，不出现响应别名组

#### Scenario: 摘要与主请求用量
- **WHEN** answer 与 summary 使用相同模型
- **THEN** byModel 是一行，byPurpose 是两行，两个分组各自汇总都等于 totals；summary 不冒充额外业务输入或主 turn

#### Scenario: Ask 的模型和用途
- **WHEN** 发送方选用 model/parent，向选用 model/worker 的目标发出一次 ask
- **THEN** ask 计入 byPurpose.ask 及 byModel.model/worker，各维度分别仍等于同一唯一 attempt 总量，模型来源与发送方执行归属不混淆
