# tool-conversations Specification

共同 Schema：`tool-conversations@0.1.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

设计依据：[对话执行与委派](../../../docs/design/runtime/05-conversations.md)、[服务接口](../../../docs/design/service/02-api.md)。

## Purpose
使调查对话能够在固定配置和当前权限内进行有限的模型与工具交互，保存证据和上下文来源，并在工具错误、预算耗尽、取消或进程重启时保持可解释的结果与恢复行为。

## Requirements

### Requirement: 有界调查与工具权限

调查 SHALL 使用固定工具定义，在执行前检查当前权限及完整参数，并受原期限、模型调用次数和工具数量限制。本阶段工具批次 SHALL 串行执行。

#### Scenario: 模型请求未授权工具
- **WHEN** 模型请求不在允许范围内的工具或资源
- **THEN** 服务不得执行该动作，返回有界工具错误；模型不得借改名或重启获得额外权限和额度

### Requirement: 工具证据与结果配对

服务 SHALL 保存工具证据后再准备模型可见结果；所有工具调用获得配对回执且所属工作已收尾后，才可继续模型或提交调查终态。

#### Scenario: 证据已保存后进程重启
- **WHEN** 工具证据已经持久保存，而最终工具消息尚未保存
- **THEN** 服务使用原证据完成剩余处理，不为了格式化再次执行外部动作

### Requirement: 外部结果未知时保守恢复

服务 SHALL 区分尚未执行和可能已经执行的工具动作；未知结果仅在原调用允许安全再次执行、当前权限及原额度期限均成立时才可再次执行。

#### Scenario: 非安全动作响应丢失
- **WHEN** 外部动作可能已执行，结果未保存且该工具未声明安全再次执行
- **THEN** 服务记录结果未知或中断，不因恢复再次发起动作

#### Scenario: MCP 重连后定义变化
- **WHEN** 重新连接的 MCP 工具 schema 与原锁定定义不符
- **THEN** 服务阻止该调用继续，不静默改用新参数或新增工具

### Requirement: 有界正文与来源读取

工具返回给模型的内容 SHALL 有界，完整材料保留受限来源；知道附件标识或属于同一 session 不构成读取授权。

#### Scenario: 巨大工具结果被保存为附件
- **WHEN** 结果超过配置的模型正文上限
- **THEN** 模型取得有界结果及获准引用，后续全文或分段读取重新检查范围和权限

### Requirement: 完整上下文预算

服务 SHALL 在每次模型调用前对固定内容、历史、工具定义和输出预留检查完整预算。conversation 主请求超预算时仅可采用下文规定的 W-05 阻塞压缩；无合法压缩机会、压缩失败或仍超预算时 SHALL 按 context-budget 收尾，不删除约束或截断历史。generation 和 workflow 的无 conversation 直接请求不进入该压缩路径。恢复不得重置原额度和期限。

#### Scenario: 工具结果加入后预算不足
- **WHEN** 工具回执已保存且配对，下一模型请求超预算，且没有合法压缩机会或压缩后仍无法满足预算
- **THEN** 服务保留历史和证据，按预算失败收尾，不继续生成或截断原输入

#### Scenario: 本地估算允许但服务端报告超限
- **WHEN** endpoint 返回明确的 context-overflow
- **THEN** 服务进入下文规定的阻塞压缩判定；无法压缩时以预算错误结束，不按可重试网络错误反复发送相同内容

### Requirement: 停止传播与收尾

调查及工具 SHALL 沿创建归属接受停止，父级等全部收尾后取得结果或结束；已终结记录不因重启或迟到结果被重新执行。

#### Scenario: 调查尚未开始便被取消
- **WHEN** 调查已持久创建但首个请求尚未派发，父流程停止
- **THEN** 服务直接通用收尾，不为完成取消先调用模型，活动名额在收尾后释放

### Requirement: Conversation 主请求按完整预算阻塞压缩

Conversation 主请求 SHALL 按完整输入估值、输出预留和安全余量计算预算。仅当本地输入达到预算，或 endpoint 明确报告 context-overflow 时，服务才可为当前主请求启动一次阻塞压缩。恢复 SHALL 继续同一压缩机会，不得重置主请求剩余额度或 deadline。

#### Scenario: 输入未达到预算
- **WHEN** 完整输入估值 `P` 小于可用输入预算 `B`
- **THEN** 服务可发送冻结的主请求，不创建压缩记录

#### Scenario: 本地输入达到预算
- **WHEN** 完整输入估值 `P` 大于或等于 `B`，且当前主请求有剩余 attempt 和有效期限
- **THEN** 服务持久化一次压缩机会和选定历史范围，使用摘要请求处理；若没有合法历史前缀则按 context-budget 失败并保留原上下文

#### Scenario: endpoint 报告上下文超限
- **WHEN** 本地检查允许发送但 endpoint 返回明确的 context-overflow，且当前请求尚未使用压缩机会
- **THEN** 服务进入同一阻塞压缩路径，不按网络错误重复发送相同 payload

#### Scenario: 同一请求恢复后再次达到预算
- **WHEN** 请求已持久记录本次压缩机会已使用，恢复或后续 attempt 再次触发上下文超限
- **THEN** 服务不得创建第二次压缩，并按预算错误收尾

### Requirement: 摘要只处理闭合的历史前缀

服务 SHALL 只对同一 conversation 中工具调用和回执均已闭合的最老历史前缀生成摘要。选区 SHALL 保留当前 turn 已纳入输入、最近完整交互及至少 `keepRecentTokens` 的近期原文；工具调用及对应结果 SHALL 保持配对。摘要请求 SHALL 使用原主请求的 endpoint、model 和 deadline，不携带工具定义，且最多两次 attempt。摘要输入自身超过上下文预算时 SHALL 失败，不递归拆分或再次摘要。

#### Scenario: 工具批次尚未闭合
- **WHEN** 历史范围内仍有未配对的 assistant tool call 或 tool receipt
- **THEN** 服务不得切分该工具组或准备摘要请求

#### Scenario: 摘要源超出自身预算
- **WHEN** 选定历史范围连同摘要指令超过摘要请求可用预算
- **THEN** 服务不发送摘要请求，保留原有效历史并按 context-budget 失败

### Requirement: 摘要候选通过验证后才可替换上下文

摘要候选 SHALL 正常结束、非空、无工具调用，并包含且仅包含任务与约束、事实与证据、已完成动作、未决问题、当时的工作位置五节。摘要引用 SHALL 只指向源范围登记的既有 ID，并使用 `[ref:ID]` 形式。服务 SHALL 对摘要、程序保留的原始输入及来源说明组成的完整替换块检查缩短，并重新估算完整主请求；仅当新估值严格小于 `B` 时才可采用。候选无效、替换块未缩短或新请求仍超限时，服务 SHALL 保留原上下文且不得追加修复摘要调用。

#### Scenario: 摘要格式或来源引用无效
- **WHEN** 摘要为空、截断、缺少章节、产生工具调用或引用了选区外/不存在的 ID
- **THEN** 服务丢弃候选，不替换历史，并按 context-budget 失败

#### Scenario: 保留原文后完整请求仍超限
- **WHEN** 摘要文本本身较短，但加入必须保留的输入原文和来源说明后，完整请求仍满足 `P >= B`
- **THEN** 服务不采用候选，保留历史与证据并按 context-budget 失败

#### Scenario: 候选通过并采用
- **WHEN** 候选通过结构、引用、缩短和完整预算检查，且源请求仍为 turn 当前请求
- **THEN** 服务在同一提交中保存替换范围、摘要采用事实和新的主 requestRef；新请求继承源请求剩余 attempt 额度，旧请求与 attempt 保持不变

### Requirement: 压缩保留原始输入并隔离冻结请求

服务 SHALL 从不可变 history 和输入记录重建被替换范围内的已接纳输入原文，按原顺序保留其主体与 requestId、submissionId、messageId 和 entry 标识。摘要不得改写输入原文或将它伪装成 system 指令/新 user 消息。历史日志和既有 request payload SHALL 保持不变；仅带有 `History.compaction` 的新请求可投影摘要替换范围，并保留范围外及后续追加的消息。

#### Scenario: 历史用户输入落入压缩范围
- **WHEN** 压缩范围包含已接纳的外部输入或内部调查初始任务
- **THEN** 新请求保留逐字输入及其来源标识，且不重复输入、不覆盖范围外历史

#### Scenario: 既有请求已冻结
- **WHEN** 压缩创建或采用后，日志中仍有引用旧 history 前缀的 request
- **THEN** 旧 payload 仍按原前缀还原，执行切换至原子提交的替代请求，不再重发被替代请求

### Requirement: 取消和恢复不得采用失效候选

服务 SHALL 在摘要采用、错误处理和恢复时核对源 request 仍是 turn 当前有效请求。阻塞摘要只服务于该源请求；源请求取消或失效后，迟到摘要结果和错误 SHALL 只进行有限收尾，不得替换上下文、终结后续请求或启动独立压缩。恢复 SHALL 对未完成摘要沿用已持久化的摘要请求和原期限；已持久化候选 SHALL 先复核后采用，不得重新采样。

#### Scenario: 取消先于摘要采用提交
- **WHEN** 源主请求取消已先持久化，随后摘要候选或摘要错误返回
- **THEN** 服务取消并收尾摘要，不采用候选、不让迟到错误影响后续 turn

#### Scenario: 摘要已在途时进程重启
- **WHEN** 摘要 attempt 已记录但结果尚未持久化
- **THEN** 服务恢复同一 summary request，在原期限及两次 attempt 上限内继续，不创建第二条 compaction 记录

#### Scenario: 候选已持久化后进程重启
- **WHEN** summary request.result 已保存但 compaction 尚无 replacement
- **THEN** 服务校验并采用原候选，不再次调用摘要模型
