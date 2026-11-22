# usage-statistics Specification

## Purpose
定义原 attempt 上的逐字段确认、token 与缓存覆盖统计、scope 和当前授权读取。

共同 Schema：`usage-statistics@0.2.0`。

## Requirements

### Requirement: 完整 token 与可选分项

归一 usage SHALL 使用五个可选非负安全整数：input 为完整输入，output 为完整输出，cacheRead/cacheWrite 为输入的读缓存/写缓存分项，reasoning 为输出内推理分项。总 token SHALL 仅计算 input+output，不再相加分项，不采用供应商含义不明的 total。字段缺失表示未知，明确报告的零才是已知零；估算、可见正文长度、缓存配置及请求耗时均不得代替实测计量。持久 attempt 的可选 usage 或 finalFields 整体缺失或为 null 时，读取均按没有已观测字段或新增确认处理；usage 对象中存在但为 null 的计量值仍属非法计量，不得当作已知零。

#### Scenario: 总量含缓存和 reasoning
- **WHEN** 最终 input=100、output=20、cacheRead=60、cacheWrite=30、reasoning=5
- **THEN** 总量为 120，缓存与 reasoning 单列，不算成 215；上下文输入仍为 100

#### Scenario: 不同 wire 协议口径
- **WHEN** 某协议的原 input 只包含未缓存部分，另一协议已经报告完整输入
- **THEN** 适配器按已确认协议规则归一前者，后者不重复加缓存；无法确定完整值时保持未知，不凭字段相似推断

#### Scenario: Chat Completions 报告缓存写入
- **WHEN** usage.prompt_tokens_details.cache_write_tokens 有明确合法数值
- **THEN** 映射为 cacheWrite；缺失时保持未知，不因为模型支持缓存或字段未出现而补零

### Requirement: 冻结请求携带执行归属

冻结的模型请求记录 SHALL 携带两个正交归属字段及所有权字段。`origin` 取 `interactive-turn`、`investigation`、`generation`、`loop-round`、`child-<kind>` 或 `manual-compaction`，表明采样的执行类别。`purpose` 取 `answer`（主回答）、`summary`（阻塞或空闲手动压缩）、`ask`（委派问答）或 `recall`（宿主启用的历史证据合成）。业务请求的 `owner` 关联发起请求的输入 requestId，委派后代沿 child 创建输入链取最近的业务输入。空闲手动摘要的 owner 关联当前会话的 operationId 与主 conversation，无所属业务输入。`origin` 与 `purpose` 不得合并。统计与活动视图 SHALL 按这三个字段和所选范围关联。

历史合成 SHALL 使用独立 requestRef，关联原 ToolCall、发起它的 answer、conversation、turn/调查及输入 owner，继承调用方冻结的完整 provider/model。session 与父子、输入、调查、loop 轮次的既有归属规则均包含该真实 attempt。各维度只计原 attempt 一次。`byPurpose` 仅在实际登记过该类 attempt 时产生 `recall` 行。模型额度按首次冻结逻辑请求在同一提交中扣除，额度查询、精读、确定性搜索、恢复再读配对结果均不得伪造模型调用。已知失败、格式拒绝、取消和结果未知仍按原逐字段统计，不能将未知消耗计为零。

手动摘要 SHALL 冻结 `origin=manual-compaction` 和 `purpose=summary`。其真实 attempt 计入 session 的 totals、byModel、byOrigin 的 `manual-compaction` 行及 byPurpose 的 `summary` 行，独立于输入树的模型额度；单输入用量不得包含该操作。

#### Scenario: 按 input 范围聚合用量
- **WHEN** 读取方以某 requestId 为范围查询用量，该输入发起过多次采样且其委派 child 也发起过采样
- **THEN** 结果只包含 owner 为该输入的记录；child 自身份发起的采样按 child 的 owner 链归属，不并入父输入除非归属链如此声明

#### Scenario: 同一输入查找两次只合成一次
- **WHEN** 一次确定性召回与另一次有辅助 attempt 的召回属于同一调查；后者发生格式错误，随后冷开再次读取已提交回执
- **THEN** 两次各占一次工具调用，逻辑模型额度只扣该次辅助请求一次；`byPurpose.recall` 只含一个 attempt，正常加入相同输入、调查和 session，保留供应商已报字段；重开不增加消耗或业务 step

#### Scenario: 操作与业务输入同名
- **WHEN** 已完成输入的 requestId 与之后空闲手动压缩的 operationId 相同，摘要产生一次 attempt
- **THEN** session 的 `manual-compaction` 和 `summary` 分组各计该 attempt 一次，查询同名输入仍返回其原用量且其剩余模型额度不变

### Requirement: 逐字段最终确认

每个 attempt SHALL 保存已观测 usage 和 finalFields，替换当前单一 usageFinal。finalFields 是五个计量字段的集合，重复名称不增加确认次数；只能标记本次事件带值且由协议确认最终的字段，不得按字段齐全、result/stop、传输成功或业务完成推断。已保存的字段更新与确认信息 SHALL 同批提交；缺省 finalFields 表示本事件没有新增确认，不清除既有确认。

跨字段确认只约束最终值；临时分项可以等待较晚快照修正。不得用相减公式补造缺失字段。

#### Scenario: 最终总量未再次报告临时缓存值
- **WHEN** 临时 usage 为 input=100/cacheRead=60，最终事件只带 input=100/output=20 并确认这两个字段
- **THEN** 总量可最终确定为 120，cacheRead=60 保留为临时观测，不进入最终缓存命中率样本

#### Scenario: 输出断流但输入已确认
- **WHEN** 协议已明确最终确认 input/cacheRead，之后输出中断
- **THEN** 保留其最终确认，output 按已有观测状态保存；不因业务失败抹掉输入或将缺失输出补零

#### Scenario: Chat Completions 最终用量块
- **WHEN** 流包含 choices 为空且 usage 有效的用量块，无论此前是否出现 finish_reason
- **THEN** 适配器仅为该块实际报告的字段标记最终；仅有 finish_reason、DONE 或业务结果不确认此前临时值

#### Scenario: 临时分项大于最终总量
- **WHEN** 已保存临时 cacheRead=200，随后只确认最终 input=100
- **THEN** 允许 input 完成而 cacheRead 仍临时；合法较晚值可以修正这个尚未确认的分项

### Requirement: 累计快照更新

同一 attempt 的 usage SHALL 按字段更新累计快照，省略字段保留，不逐事件相加、不强制取最大值。JSON 数字 1、1.0 与 1e0 表示同一整数，不按序列化形式区分。非法计量不允许改写已有业务终态。

#### Scenario: 重复流快照与最终修正
- **WHEN** 同一 attempt 先报告临时 output=12、再次报告 12，最终确认 output=10
- **THEN** 该 attempt 最终只计 10，不计 34，不用 max 保留 12

### Requirement: 原 attempt 是唯一统计事实

统计 SHALL 按 session 内 requestRef/attempt 身份各计一次，使用原请求冻结的 provider/model、purpose 和执行归属。重发建立新的 attempt；重复读取、回执丢失后重开和同一累计事件重报不新增消耗。失败、取消、截断或业务校验失败仍保留已提交计量。登记数量不证明 provider 收到或收费，缺失计量不得自动补零或触发重发。

#### Scenario: 重试与重新查询
- **WHEN** 第一次 attempt 失败并有用量，第二次成功，随后重复查询和重启
- **THEN** 聚合两次真实登记的各自已知值，查询和恢复重放不产生第三次消耗；未报字段继续未知

#### Scenario: 完整写入后响应丢失
- **WHEN** usage 批次已保存但进程在发布或返回前退出
- **THEN** 重开只读取原 attempt 的一次已提交值；半行未完成时按原只读边界保留此前事实，不为统计修复或执行

#### Scenario: 停止等待及时结束但没有协议终态
- **WHEN** 原模型驱动在取消后的等待期内退出，但原 attempt 尚未提交协议终态
- **THEN** 停止所有者结算该原 pending attempt，保留已观测计量与原身份；不得因驱动及时退出而遗留仅在内存中的计量，也不得将取消后返回的正文采用为成功。未报告字段继续未知，不补零或重采样

#### Scenario: rewind 保留实际消耗
- **WHEN** session 在已消耗的分支上 rewind 并在新分支执行，随后查询 session 总量
- **THEN** 包含所有物理分支已登记的 attempt，祖先继承不新增消耗，旧分支冻结不减少消耗；不只统计当前分支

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

### Requirement: 字段覆盖与精确总量

每个统计值 SHALL 包含 attempts、incompleteAttempts、tokens、cache。tokens 的 input/output/cacheRead/cacheWrite/reasoning 各为 `{observed,reportedAttempts,finalAttempts}`；observed 为所有已报告值之和，可能包含临时值。attempts>0 而某字段从未报告时 observed=null；空范围为 0。finalAttempts 只统计最终确认的该字段；未知和临时数量分别由 attempts-reportedAttempts 和 reportedAttempts-finalAttempts 得到。

incompleteAttempts SHALL 统计 input 或 output 尚未最终已知的 attempt。tokens.total 仅在其为零时返回 input+output，否则 null；可选分项未知不使完整总量失效。所有数字求和 SHALL 保持非负安全整数精度；超出 9007199254740991 时返回 503 usage-overflow，不舍入、饱和或忽略部分记录。

#### Scenario: 空范围与全未知范围
- **WHEN** 范围没有 attempt，或有一个 attempt 但未报告任何计量
- **THEN** 前者所有 observed 和 total 为 0、计数为 0；后者所有 observed 和 total 为 null、attempts=1、incompleteAttempts=1

#### Scenario: 总量完整而缓存未知
- **WHEN** 所有 attempt 的 input/output 最终已知，但没有 cacheWrite
- **THEN** total 返回完整值、incompleteAttempts=0，cacheWrite.observed=null 且 finalAttempts=0，不伪造写缓存为零

### Requirement: 缓存命中率及覆盖

cache SHALL 返回 eligibleAttempts、eligibleInputTokens、hitTokens、hitRate、attemptCoverage、inputCoverage、nonReadInputTokens。样本仅包含 input/cacheRead 同时最终已知的 attempt；eligibleInputTokens 与 hitTokens 为该样本的 input/cacheRead 总和，hitRate=hitTokens/eligibleInputTokens。eligibleInputTokens=0 时 hitRate=null。

attemptCoverage=eligibleAttempts/attempts，attempts=0 时为 null。inputCoverage 仅在全部 attempt 的 input 最终已知且其总和大于零时返回 eligibleInputTokens/全部 input，否则 null。比率为 0–1，不在服务端格式化百分比。nonReadInputTokens 只在全部 input/cacheRead 最终已知时返回 input-cacheRead 总和，空范围为 0，否则 null；它包含缓存写入。读写未知独立处理，cacheWrite 未知不抹掉可计算 read 比率。

#### Scenario: 未知缓存不能稀释命中率
- **WHEN** 两次最终 input 分别为 100 和 900，第一次最终 cacheRead=90，第二次未报告
- **THEN** hitRate=0.9、attemptCoverage=0.5、inputCoverage=0.1、eligibleAttempts=1、eligibleInputTokens=100、hitTokens=90，nonReadInputTokens=null

#### Scenario: 明确报告零命中
- **WHEN** 上例第二次也最终确认 cacheRead=0
- **THEN** hitRate=0.09，两种 coverage 均为 1，nonReadInputTokens=910；零命中仍是完整观测

#### Scenario: 已知零输入
- **WHEN** 唯一 attempt 最终 input=0/cacheRead=0
- **THEN** eligibleAttempts=1、attemptCoverage=1，hitRate 和 inputCoverage 为 null，不用零除结果或任意默认百分比

### Requirement: 固定模型与用途分组

byModel、byOrigin 和 byPurpose SHALL 分别把同一范围的 attempt 完整且不重叠地划分；每组沿用相同统计值。模型使用冻结的完整 provider/model，禁止用 wire 响应 model 或当前目录改名；执行类使用原请求的 origin，用途使用原请求的 purpose。每个维度的分子、分母及计数先求和再算比率，不平均各组比率，也不把不同维度相加。

#### Scenario: 相同 wire model 的两项目录
- **WHEN** a/shared 与 b/shared 分别消耗 300、150 个完整 token，响应均为 same-wire-model
- **THEN** byModel 保留两行和各自消耗，totals=450，不出现响应别名组

#### Scenario: 摘要与主请求用量
- **WHEN** answer 与 summary 使用相同模型
- **THEN** byModel 是一行，byPurpose 是两行，两个分组各自汇总都等于 totals；summary 不冒充额外业务输入或主 turn

#### Scenario: Ask 的模型和用途
- **WHEN** 发送方选用 model/parent，向选用 model/worker 的目标发出一次 ask
- **THEN** ask 计入 byPurpose.ask 及 byModel.model/worker，各维度分别仍等于同一唯一 attempt 总量，模型来源与发送方执行归属不混淆

### Requirement: 共同 session usage 读取接口

三语言 SHALL 提供同义 SDK 读取，以及 `GET /channels/{channel}/sessions/{sessionId}/usage`。可选参数为 requestId、investigationRef；investigationRef 必须同时提供 requestId。未指定时统计整个 session。不得接纳 from/to、branch、任意 groupBy 或其他未定义参数，也不为本增量实现全局 `/report`。

响应 SHALL 为 `{scope,snapshot,totals,byModel,byOrigin,byPurpose}`：scope 含 channel、sessionId 及实际指定的 requestId/investigationRef；snapshot 为 `{commitSeq}`；totals 使用本规格的统计值；byModel 为 `{model,usage}` 数组，byOrigin 为 `{origin,usage}` 数组，byPurpose 为 `{purpose,usage}` 数组，usage 与 totals 同形。只返回实际存在的组，按 key 的 UTF-8 字节序升序排列；空范围三个分组均为空数组。tokens 包含五个 Metric 和 total，cache 包含上述七个字段；不可知值显式为 null。

#### Scenario: 四种 channel 查询同一统计形态
- **WHEN** generation、workflow、interactive 或 loop session 已有调用，SDK 查询同一范围
- **THEN** 使用相同字段和数值口径，只由真实执行结构决定分组与计量；无调用的纯程序流程返回空范围统计

#### Scenario: 查询范围错误
- **WHEN** 未给 requestId 却给 investigationRef，或请求不存在/不属于指定输入的调查
- **THEN** 前者返回 400 invalid-usage-scope，后者返回 404 usage-scope-not-found，不扩大到整个 session 作为兜底

### Requirement: 统计读取的快照与当前授权

服务 SHALL 一次固定完整 session 的已提交快照及 commitSeq，并在该快照中定位范围、请求与 attempt。读取和交付前检查当前主体归属与基础 session 读取权，基础 read 使用空 sources 且不附带 model；调查范围还须验证所属关系。该接口只投影身份、计量和关联，不展开/交付对话正文、解引用证据或额外读取附件、密钥，不要求旧业务实现或 BYOK 可运行，也不因统计而修复日志、resume 或调用模型。基础 JSONL 打开仍遵守原完整性校验，不跳过损坏行。

权限拒绝 SHALL 返回 403，暂不可确认、归属/引用损坏或存储不可用 SHALL 沿既有 503；计量缺失按未知，不把损坏记录静默排除。查询中发生新提交不得混入该响应或升级它的 snapshot.commitSeq。

#### Scenario: 授权等待期间计量更新
- **WHEN** 已固定 seq=10 的快照，授权等待期间另一次提交把用量更新到 seq=11
- **THEN** 本次所有行仍来自 seq=10 并标记 10；下一次查询可以读取 11

#### Scenario: 缺少旧执行配置或正文附件
- **WHEN** session 的统计记录完整、读取权成立，但旧实现不可运行或正文附件不可用
- **THEN** 仍返回数字统计，不尝试恢复、加载正文或解析当前模型目录

#### Scenario: 交付前撤权
- **WHEN** 聚合完成后交付前当前 session 读取权被撤销
- **THEN** 拒绝交付，不返回之前已计算的聚合，也不修改原业务状态

### Requirement: 同轮失效采样与续采的计量

服务 SHALL 按原 `requestRef/attempt` 身份独立计入已经登记的旧采样和新采样，保留冻结的模型身份、`origin=interactive-turn`、`purpose=answer` 及同一业务根输入、conversation、turn 所有权。打断操作本身不登记模型调用。旧 attempt 的 `cancelled` 结算不得撤销已消耗的模型次数或抹去已观测 usage/finalFields。有界排空期间合法到达的计量仅可更新对应旧 attempt，按原字段累计快照规则结算；本地结算封口后丢弃残留回调。不得按取消、出字数或缺失最终块补零或推算最终值。`incompleteAttempts` 仅在 input 或 output 缺少最终确认时为该 attempt 增一，两项都最终确认则不因取消而增一。

服务 SHALL 从 session 实际 attempt 集合派生 `totals/byModel/byOrigin/byPurpose`。按 `requestId` 查打断输入，`pending` 或未纳入即 `discarded` 的执行范围为空；`included` 后沿既有共享 turn 归属规则可与原输入看到重叠的旧、新 answer 用量。子调查和辅助请求各按原归属链计量，不因输入认领复制 owner。冻结、重开、重复认领检查、重投或跨分支继承均不增加计数。

#### Scenario: 旧输出只有临时值

- **WHEN** T 的旧 attempt 已最终确认 input=10、仅临时报告 output=2，局部取消后新 attempt 最终确认 input=15、output=3
- **THEN** 仅考虑这两个 attempt 的 session 范围得到 attempts=2、incompleteAttempts=1、input.observed=25、output.observed=5、tokens.total=null，两次均归 answer。认领前按打断输入查为 0 次，认领后可见这两个 attempt；不将两份输入查询小计再相加

#### Scenario: 取消与最终计量分别判断

- **WHEN** 旧 attempt 的 input 和 output 均有协议最终确认后被打断，且输入树只剩零次模型额度
- **THEN** 旧 attempt 仍为 cancelled，原计数与最终字段保留，对 incompleteAttempts 贡献 0；不能以打断返还的额度派发，触发输入树共享限制时原轮按 `model-call-limit` 收尾
