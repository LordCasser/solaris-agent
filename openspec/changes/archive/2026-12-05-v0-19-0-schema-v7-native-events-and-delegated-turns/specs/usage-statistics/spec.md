## MODIFIED Requirements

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

### Requirement: 共同 session usage 读取接口
三语言原生 SDK（TypeScript、Python、Rust）的 `Session.usage(filter?)` 与 `SessionInspector.usage(filter?)` SHALL 提供完全一致的编程级用量读取接口，支持整 `Session` 范围或按 `conversationId` / `turnId` / `purpose` 过滤，统一返回 `{ scope, snapshot: { commitSeq }, totals, byModel, byConversation, byPurpose }`，其中 `totals` 与全部组桶均严格实现 `{ attempts, incompleteAttempts, tokens: { input, output, cacheRead, cacheWrite, reasoning, total }, cache: { eligibleAttempts, eligibleInputTokens, hitTokens, hitRate, attemptCoverage, inputCoverage, nonReadInputTokens } }`；分组数组按确定性 ASCII/UTF-8 码点升序排列（不依赖宿主系统 locale），未知指标显式表示为 `null`，数字求和超安全整数 `9007199254740991` 统一报 **`503 usage-overflow`**；无论暖索引还是删除衍生索引冷开均产出逐字节等价结果。

#### Scenario: 空会话或新建未采样对话返回确定性零值结构
- **WHEN** 宿主对刚创建尚未发起模型请求的 `Session` 调用用量查询接口，另对混合了完整尝试、无用量失败尝试与仅确认 `input` 的尝试执行全量及按 `purpose` 过滤的 `usage()`（并在暖索引与删除侧车索引冷开下比对）
- **THEN** 空会话在三语言均返回 `{ scope, snapshot: { commitSeq }, totals }`（全 `observed`/`total` 为 `0`、`attempts=0`、`cache` 比率为 `null`）与空分组数组；混合会话在三语言及冷暖开下返回逐字段等价的 `incompleteAttempts`、`UsageMetric`、`total: null`、`cache` 7 字段与按码点升序的分组结果

## ADDED Requirements

### Requirement: maxSessionTokens 确认下界独立核算
当会话配置了 `maxSessionTokens` 水位保护时，三语言运行时 MUST 使用独立的确认下界核算原语（`confirmedSessionTokensLowerBound`），遍历整会话全部物理分支唯一 `attempt`，**仅累加每条尝试中已被 `finalFields` 最终确认的 `input` 与 `output` 字段之和**（未在 `finalFields` 中确认的临时快照或缺失字段按 `0` 计入下界，安全整数求和溢出报 `503 usage-overflow`），SHALL NOT 直接读取 `totals.tokens.total`（避免单次不完整尝试将 `total` 置 `null` 后导致异常崩溃或保护失效），且 SHALL NOT 因未确认的临时流式快照误触发 `quota_paused`。

#### Scenario: 存在不完整尝试或临时流式快照时 maxSessionTokens 仍按已确认下界准确判定
- **WHEN** 会话配置 `maxSessionTokens = 1000`，第 1 次尝试仅上报临时未确认 `input: 1200`（`finalFields` 为空），随后第 2 次尝试失败且无用量（使 `totals.tokens.total === null`），第 3 次尝试最终确认 `input: 700, output: 400`
- **THEN** 第 1 次未确认临时快照不误触发 `quota_paused`；第 3 次尝试落盘后即便 `totals.tokens.total === null`，三语言确认下界精确等于 `1100 >= 1000` 并一致触发 `quota_paused`
