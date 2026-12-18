# usage-statistics Specification

## Purpose
定义原 attempt 上的逐字段确认、token 与缓存覆盖统计、scope 和原子快照读取。

共同 Schema：`usage-statistics@2.0.0`。

## Requirements

### Requirement: 完整 token 与可选分项

归一 usage SHALL 使用五个可选非负安全整数：input 为完整输入，output 为完整输出，cacheRead/cacheWrite 为输入的读缓存/写缓存分项，reasoning 为输出内推理分项。总 token SHALL 仅计算 input+output，不再相加分项，不采用供应商含义不明的 total。字段缺失表示未知，明确报告的零才是已知零；估算、可见正文长度、缓存配置及请求耗时均不得代替实测计量。三语言均 MUST 遵守：持久 attempt 的可选 `usage` 或 `finalFields` 整体缺失或为 `null` 时，读取按没有已观测字段或新增确认处理（绝不误报 `503 corrupt-session`）；`usage` 对象中存在但为 `null`（或非法类型/负数/小数/超安全整数）的计量值仍属非法计量，三语言统一报 `503 corrupt-session`，不得当作已知零。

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
每次模型采样尝试（`attempt`）在冻结落盘时 SHALL 精确记录所属 `sessionId`、`conversationId`、`parentConversationId`、`turnId`、模型身份与用途类别（封闭 4 类：`turn`、`sideband`、`probe`、`compaction`），作为会话与对话两级 Token 计量的唯一权威事实源。

#### Scenario: 子对话与根对话的模型消耗各自独立归属且可汇总
- **WHEN** 根对话与两个子对话各自执行模型请求
- **THEN** 每条 `attempt` 均携带对应 `conversationId` 与用途分类，既支持单对话维度明细查询，也支持整会话精确汇总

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

统计 SHALL 按 session 内唯一 `(requestRef, number)` 尝试身份各计一次（兼容并校验形态冲突，冲突报 `503 corrupt-session`；允许的 `attempt.status` 在三语言统一收敛为 `'pending' | 'succeeded' | 'failed' | 'cancelled'`），使用原请求冻结的 provider/model、purpose 和执行归属。全部符合筛选条件的尝试（含无任何已报告用量的 `failed`/`cancelled`/`pending` 尝试）均 MUST 纳入 `attempts` 与 `incompleteAttempts` 计数，严禁因非 `succeeded` 且无用量而静默丢弃。重发建立新的 attempt；重复读取、回执丢失后重开和同一累计事件重报不新增消耗。失败、取消、截断或业务校验失败仍保留已提交计量。登记数量不证明 provider 收到或收费，缺失计量不得自动补零或触发重发。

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
会话范围用量统计 SHALL 汇总当前 `Session` 内全部已登记 `attempt`（覆盖根对话、各层子对话、`sideband`、`probe` 与 `compaction`），并支持按单个 `conversationId`、指定子树范围或单次 `turnId` 精确筛选；父级或整会话范围直接对唯一 `attempt` 集合去重聚合，SHALL NOT 发生重复累加。未被消费即被回收的排队输入返回零执行消耗。

#### Scenario: 按父对话子树聚合与按单对话聚合互不重复计数
- **WHEN** 根对话消耗 1000 Token、子对话消耗 500 Token
- **THEN** 单查根对话返回 1000 Token，单查子对话返回 500 Token，整会话聚合精确返回 1500 Token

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

byModel、byConversation 和 byPurpose SHALL 分别把同一范围的 attempt 完整且不重叠地划分；每组沿用相同统计值。模型使用冻结的完整 provider/model，禁止用 wire 响应 model 或当前目录改名；对话维度使用原请求的 conversationId，用途使用原请求的 purpose。每个维度的分子、分母及计数先求和再算比率，不平均各组比率，也不把不同维度相加。

#### Scenario: 相同 wire model 的两项目录
- **WHEN** a/shared 与 b/shared 分别消耗 300、150 个完整 token，响应均为 same-wire-model
- **THEN** byModel 保留两行和各自消耗，totals=450，不出现响应别名组

#### Scenario: 压缩摘要与主轮请求用量
- **WHEN** `turn` 与 `compaction` 使用相同模型
- **THEN** byModel 是一行，byPurpose 是两行，两个分组各自汇总都等于 totals；`compaction` 不冒充额外业务输入或主 turn

#### Scenario: Ask 的模型和用途
- **WHEN** 发送方选用 model/parent，向选用 model/worker 的目标发出一次 ask
- **THEN** ask 计入 byPurpose.ask 及 byModel.model/worker，各维度分别仍等于同一唯一 attempt 总量，模型来源与发送方执行归属不混淆

### Requirement: 共同 session usage 读取接口
三语言原生 SDK（TypeScript、Python、Rust）的 `Session.usage(filter?)` 与 `SessionInspector.usage(filter?)` SHALL 提供完全一致的编程级用量读取接口，支持整 `Session` 范围或按 `conversationId` / `turnId` / `purpose` 过滤，统一返回 `{ scope, snapshot: { commitSeq }, totals, byModel, byConversation, byPurpose }`，其中 `totals` 与全部组桶均严格实现 `{ attempts, incompleteAttempts, tokens: { input, output, cacheRead, cacheWrite, reasoning, total }, cache: { eligibleAttempts, eligibleInputTokens, hitTokens, hitRate, attemptCoverage, inputCoverage, nonReadInputTokens } }`；分组数组按确定性 ASCII/UTF-8 码点升序排列（不依赖宿主系统 locale），未知指标显式表示为 `null`，数字求和超安全整数 `9007199254740991` 统一报 **`503 usage-overflow`**；无论暖索引还是删除衍生索引冷开均产出逐字节等价结果。

#### Scenario: 空会话或新建未采样对话返回确定性零值结构
- **WHEN** 宿主对刚创建尚未发起模型请求的 `Session` 调用用量查询接口，另对混合了完整尝试、无用量失败尝试与仅确认 `input` 的尝试执行全量及按 `purpose` 过滤的 `usage()`（并在暖索引与删除侧车索引冷开下比对）
- **THEN** 空会话在三语言均返回 `{ scope, snapshot: { commitSeq }, totals }`（全 `observed`/`total` 为 `0`、`attempts=0`、`cache` 比率为 `null`）与空分组数组；混合会话在三语言及冷暖开下返回逐字段等价的 `incompleteAttempts`、`UsageMetric`、`total: null`、`cache` 7 字段与按码点升序的分组结果

### Requirement: 统计读取的原子快照一致性
调用 `Session` 用量统计读取接口 SHALL 基于同一持久物理快照原子汇总全会话或指定对话范围的 Token 消耗与缓存命中率，直接向宿主返回精确统计结果，SHALL NOT 按业务主体或数据血缘对统计数字执行动态遮罩或拦截。

#### Scenario: 原子读取整会话与指定对话的缓存命中统计
- **WHEN** 宿主调用用量查询接口读取整会话或某子对话的累计用量
- **THEN** 无需传入鉴权回调即可获得与底层 `attempt` 持久记录严格一致的输入、输出与缓存命中 Token 统计

### Requirement: 同轮失效采样与续采的计量
当流式采样因同轮打断（`interrupt`）或重试而中止并启动新采样时，运行时 SHALL 保留旧 `attempt` 实际已确认消耗的计量记录并与新 `attempt` 独立并列登记在同一 `conversationId` 与 `turnId` 名下，SHALL NOT 因采样取消而抹除实际已发生的模型调用成本，也 SHALL NOT 按输出字符数臆测推算未确认的最终 Token 值。

#### Scenario: 打断半截流式输出后重采时两次 attempt 均如实入账
- **WHEN** 第 1 次模型尝试已确认消耗输入 Token 后被打断，随即发起第 2 次采样完成本轮
- **THEN** 该轮统计如实包含两次 `attempt` 的实际消耗记录

### Requirement: maxSessionTokens 确认下界独立核算
当会话配置了 `maxSessionTokens` 水位保护时，三语言运行时 MUST 使用独立的确认下界核算原语（`confirmedSessionTokensLowerBound`），遍历整会话全部物理分支唯一 `attempt`，**仅累加每条尝试中已被 `finalFields` 最终确认的 `input` 与 `output` 字段之和**（未在 `finalFields` 中确认的临时快照或缺失字段按 `0` 计入下界，安全整数求和溢出报 `503 usage-overflow`），SHALL NOT 直接读取 `totals.tokens.total`（避免单次不完整尝试将 `total` 置 `null` 后导致异常崩溃或保护失效），且 SHALL NOT 因未确认的临时流式快照误触发 `quota_paused`。

#### Scenario: 存在不完整尝试或临时流式快照时 maxSessionTokens 仍按已确认下界准确判定
- **WHEN** 会话配置 `maxSessionTokens = 1000`，第 1 次尝试仅上报临时未确认 `input: 1200`（`finalFields` 为空），随后第 2 次尝试失败且无用量（使 `totals.tokens.total === null`），第 3 次尝试最终确认 `input: 700, output: 400`
- **THEN** 第 1 次未确认临时快照不误触发 `quota_paused`；第 3 次尝试落盘后即便 `totals.tokens.total === null`，三语言确认下界精确等于 `1100 >= 1000` 并一致触发 `quota_paused`
