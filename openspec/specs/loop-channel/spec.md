# loop-channel Specification

共同 Schema：`loop-channel@0.1.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

## Purpose
定义固定间隔 loop 的持久接纳、每轮独立执行、停止与恢复，以及现有 session/input 接口中的进度与权限边界。

## Requirements

### Requirement: 固定间隔执行有限流程

服务 SHALL 提供 `kind: "loop"` 的 channel 与原生 SDK 装配入口，沿用 workflow 配置，并以正安全整数 intervalMs 表示固定间隔。每轮使用独立 submission、流程检查点及按需 conversation；单轮期限和额度有限，不创建长期 turn 或通用 task/run。流程推进时 SHALL 能读取本轮持久 scheduledAt，其他流程行为遵守 workflow-channel；原生函数和上下文类型由语言层定义。

#### Scenario: 后续轮开始
- **WHEN** 同一 loop 的上一轮已收尾，新时间点获准接纳
- **THEN** 新轮从固定输入及新流程检查点开始，使用独立预算和上下文；同名流程 key 不命中前一轮结果，旧历史不自动进入模型请求

#### Scenario: 配置非法或包含交互控制
- **WHEN** intervalMs 不是正安全整数，或 loop 试图配置交互队列、插入、打断或手动压缩
- **THEN** 装配拒绝，不启动定时器或静默降级

### Requirement: 首次启动和可信定时输入

创建 loop session SHALL 只保存锁定配置。首次外部提交 SHALL 同批保存原输入、解析结果、调度起点、第一轮 scheduledAt、有限期限和流程初始化，提交后立即执行。后续轮 SHALL 由服务生成新的 submission/requestId，沿用原解析输入并记录 schedule 来源；同一时间点最多接纳一次。

#### Scenario: 启动回执丢失后重复提交
- **WHEN** 首次输入已保存，调用方以相同 requestId 再次提交不同正文
- **THEN** 经当前读取授权返回原输入，不再次启动或修改固定输入；另一个外部 ID 返回冲突

#### Scenario: 外部请求冒充定时输入
- **WHEN** 首次外部提交使用保留的 loop- 前缀或在提交参数中伪造 source、scheduledAt
- **THEN** 服务拒绝该新提交，不以其身份创建定时输入；查询已存在 ID 的幂等路径仍只返回原记录

#### Scenario: 空闲接纳初始化失败
- **WHEN** 后续触发的纯 initial 函数在提交前失败
- **THEN** 不产生半初始化轮次或外部动作，保存调度阻塞原因，不在定时回调中无限重试；首次外部接纳失败则不启用调度

### Requirement: 固定节拍和不重叠

调度 SHALL 以首次接纳的 anchorAt 为起点，采用 anchorAt 加整数倍 intervalMs 的时间点，同一 session 至多一个未全部收尾流程。nextAt 只前进，等待不占模型或工具许可。过期时间点不排队补跑；运行中唤醒跨过多个点时只取最近已到点，空闲恢复则跳过所有已到点。

#### Scenario: 工作跨过下一时间点
- **WHEN** 10:00 启动且间隔一小时，本轮在 11:20 才收尾
- **THEN** 11:00 不创建输入，下一轮等待 12:00；不在 11:20 立即补跑或改为 12:20

#### Scenario: 空闲离线后恢复
- **WHEN** 下一时间点为 11:00，服务离线后在 12:10 恢复且没有已接纳活动轮
- **THEN** 保存下一时间点 13:00，不创建 11:00 或 12:00 的输入；重复 resume 不改变正常等待或重复注册唤醒

#### Scenario: 时钟调整
- **WHEN** 运行时钟向前或向后调整
- **THEN** 向前按迟到规则合并为最近已到点，向后等待原 nextAt；不退回已提交调度位置或重复已接纳时间点

### Requirement: 持久提交和轮次隔离

调度和各轮 SHALL 共用 session JSONL 提交序号。接纳 SHALL 同批保存本轮身份、初始化、活动引用及下一时间点；终态 SHALL 在所属工作全部收尾后与清除活动引用、推进 nextAt 同批保存。恢复沿原 submission/key、期限、额度及已保存请求和证据继续，不重新生成已完成结果。

#### Scenario: 本轮接纳后尚未调用模型便重启
- **WHEN** 本轮初始化已经提交，进程在首次实际调用前中断
- **THEN** 恢复原轮，不再次 initial、不再接纳同一时间点；到期则按原期限收尾

#### Scenario: 完成提交前后中断
- **WHEN** 进程在本轮结果与调度推进的原子提交附近中断
- **THEN** 仅依据完整记录恢复原轮或等待后续点，不出现已完成轮重跑、两个活动轮或提前开始下一轮

#### Scenario: 旧回调迟到
- **WHEN** 原轮已结束或因关闭失去执行资格，回调在后续轮接纳后返回
- **THEN** 不能提交到新轮、推进新检查点或重新挂上定时器

### Requirement: 单轮失败和持续调度

普通模型错误、校验失败或单轮到期 SHALL 在有限收尾后等待下一个固定时间点，不立即重试整个流程。后续点是新输入；被跳过的点没有输入、失败结果或耗时样本。工具动作再次执行仍遵守 tool-conversations，不以新轮或定时器承诺远端恰好一次。

#### Scenario: 单轮普通失败
- **WHEN** 一轮因模型错误失败，权限与实现仍有效
- **THEN** 保存失败和原 usage，收尾后按固定节拍继续；不覆盖失败结果，不重置该轮预算后再试

#### Scenario: 工具的远端结果未知
- **WHEN** 本轮工具经有限本地收尾返回外部结果未知
- **THEN** 原记录保留未知事实，恢复不违反原工具重试规则；下一轮不得把该未知动作宣称为已成功或已撤销

### Requirement: 当前授权和锁定版本

每轮 SHALL 使用 session owner、原范围和配置，接纳、执行与读取分别检查当前授权。权限不明、撤权或缺少原实现 SHALL 阻止未来触发，不由定时器自动重试恢复；宿主显式 resume 才重新检查。活动轮继续遵守 session-service 的停止顺序，后续轮不自动采用最新配置或旧材料授权。

#### Scenario: 运行中撤权后恢复授权
- **WHEN** 活动轮已按撤权失败收尾，后来授权恢复
- **THEN** 查询和重复提交不重启调度；宿主 resume 后等待下一未来时间点，失败轮不复活

#### Scenario: 授权不明期间本轮到期
- **WHEN** 调度因权限不可确认而 blocked，本轮原期限随后到达
- **THEN** 本轮仍通用收尾，调度保持受阻，不以 deadline 结果清除授权阻塞或派发下一轮

#### Scenario: 旧内容或实现变化
- **WHEN** 新部署修改默认提示词、间隔或原依赖实现
- **THEN** 旧 session 不自动换配置；原实现不匹配时 blocked，仍允许获准查询和取消，换版本通过停止旧 session 后创建新 session

### Requirement: 每轮可查询的进度

loop SHALL 沿用 session/input 查询、分页和单输入 SSE。session.loop 仅投影调度状态，输入附带可信 source、scheduledAt 与 deadlineAt；active 表示是否仍有本轮未收尾工作。wait/watch 只跟随指定输入，采用 workflow 的持久进度和结果，不流出内部正文、不提供整个 loop 的完成百分比。

#### Scenario: 首轮完成后刷新页面
- **WHEN** 首轮成功且调度仍等待后续点，调用方重新查询
- **THEN** 原输入仍 completed，session.loop 显示 waiting 及 nextAt；单轮观察结束不表示 loop 停止，读取不创建下一轮

#### Scenario: 历史材料权限已撤销
- **WHEN** 调用方有 session 调度读取权，但无某轮结果材料的读取权
- **THEN** 调度元数据不泄露正文，列表或 latestInput 不交付该轮输入视图，明确读取该输入返回拒绝；其他新轮仍必须独立通过实际所用材料的当前检查
