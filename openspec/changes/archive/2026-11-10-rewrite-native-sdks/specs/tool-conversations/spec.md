## MODIFIED Requirements

### Requirement: 有界调查与工具权限

调查 SHALL 使用固定工具定义，在执行前检查当前权限及完整参数，并受原期限、模型调用次数和工具数量限制。普通工具批次缺省 SHALL 串行执行；宿主可按下文显式声明有界并行。受监督子 conversation 仍通过 [conversation-delegation](../../../../specs/conversation-delegation/spec.md) 的系统 ToolCall 独立推进，其子项名额不作为普通工具并发额度。

#### Scenario: 模型请求未授权工具
- **WHEN** 模型请求不在允许范围内的工具或资源
- **THEN** 服务不得执行该动作，返回有界工具错误；模型不得借改名或重启获得额外权限和额度

## ADDED Requirements

### Requirement: 显式有界普通工具批并行

interactive、workflow及loop的宿主声明 SHALL 可选提供正安全整数 `limits.maxConcurrentTools`，省略等价于1；generation不支持该字段。该上限随session原配置固定，作用于同一conversation的单批普通工具，不是全服务或委派子项上限。宿主声明大于1表示允许该channel的普通工具相互重叠；服务 SHALL NOT 从 `replay: safe` 推断并行资格，也不得通过运行时配置选择器放大此宿主私有值。

服务 SHALL 按模型原序把连续普通工具分为至多N个声明位置的一组，整组收尾后才开始下一组。`read_artifact`与保留的conversation系统工具 SHALL 作为串行边界；end仍须独占原批。每组每项仍经原schema/parse、字节预算、同prepared与sources的当前授权和停止/原deadline检查。明确拒绝和参数错误仅影响该项；授权未知时本组不得开始外部动作，并沿原blocked收束。调用额度仍先检查整个模型批，不因分组重置。

服务 SHALL 在外部调用前持久保存该组所有准派发调用的原prepared及可能派发事实，保存失败则该组零派发；已声明但尚未进入派发组的调用不得误记为已执行。外部结果允许以任意顺序返回，但模型可见回执 SHALL 按原声明顺序持久配对。全部原批配对前不得派发下一模型或进行历史压缩。已保存证据用于剩余配对，不为了格式化重做外部动作。

#### Scenario: 五个工具受上限二约束
- **WHEN** N=2且模型一次声明五个普通工具，组内第二项先返回
- **THEN** 至多两个普通工具同时等待，先完整提交前两项原序回执再开始下一组，最终仍为原五项顺序，不增加模型调用

#### Scenario: 读取与委派构成串行边界
- **WHEN** 原批为普通工具、read_artifact或conversation系统调用、普通工具
- **THEN** 前项及其回执完成后才执行系统调用，系统调用收尾后才开始后项，不跨该边界重叠

#### Scenario: 派发组被拒绝保存
- **WHEN** 派发前真实Journal拒绝本组prepared和running事实提交
- **THEN** 本组任何外部工具都不执行，较早组的已保存结果保持，恢复区分本组尚未执行

#### Scenario: 取消发生于并行等待
- **WHEN** 一组普通工具仍在等待时输入停止或session关闭
- **THEN** 停止传给所有本地等待并遵循原有界收尾，迟到结果不得改写已闭合调用、派发下一组/模型或复活输入

#### Scenario: 中断时还有未开始的组
- **WHEN** 进程在一组派发事实已提交后中断，而较后组只有模型声明尚未开始
- **THEN** 冷开不隐式派发；显式恢复保留前组结果未知的事实并将未开始组闭合为not-executed，不静默重做unsafe动作、不重置原额度或期限

#### Scenario: 已接纳等待后仍有未开始调用
- **WHEN** 普通工具、observe等待和后方普通工具在同一批声明，服务在已接纳等待处中断后显式恢复
- **THEN** 先按原调用完成等待回执，再按原声明序把后方未派发调用配对为not-executed/result-unknown；不执行这些调用，也不在原批配齐前请求下一模型或压缩

#### Scenario: snapshot 调用不能成为恢复等待
- **WHEN** observe 的 wait 为false或省略，或 wait=true 但无可等待目标，进程在真实声明提交后中断
- **THEN** 冷开保持零派发，显式恢复不得仅凭可能派发标记将其续为等待；仅实际接纳的 wait=true 调用可按原身份续等

#### Scenario: 恢复保留本 conversation 工具额度
- **WHEN** 主 turn 或 child 在已接纳等待处中断，恢复后下一模型声明会使原累计调用数超过上限
- **THEN** 服务在任何新外部动作前拒绝整个新批；已接纳的系统、非法和未派发位置按原额度计费，同一调用的状态修订不重复计费，父子 conversation 分别计数
