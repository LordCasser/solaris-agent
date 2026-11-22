# session-service Specification

共同 Schema：`session-service@0.3.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

## Purpose
为调用方提供具有稳定身份、可持久接纳和可重新查询的服务入口，使业务处理独立于原网络连接，并在取消、权限变化及进程重启时保持明确的结果和恢复边界。

## Requirements

### Requirement: 可信归属与当前授权

服务 SHALL 从可信认证入口确定 session 主体，并在创建、提交、读取、观察和取消时检查相应当前权限；发送给模型或对外交付正文还须检查所用材料的当前读取权。外部 ID、正文和过去的授权不得提供当前授权。

各语言 SDK 以宿主授权回调的 `action` 字段表达动作面，词汇表为 `{create, submit, read, execute, cancel, rewind, delete, configure}`：`create` 于 session 创建、`submit` 于新输入接纳（含 steer、continuation 新 ID 与忙时打断接纳的新输入；幂等重读为 `read`）、`read` 于查询、观察、打开与列举、`execute` 于模型派发与显式恢复、`cancel` 于取消、`rewind` 于分叉操作、`delete` 于删除静止 session、`configure` 于显式重绑定。三语言 SHALL 保持同一词汇表；裁决为放行、拒绝（forbidden）与不可确认——不可确认时执行类动作保持检查点为 blocked，接纳类动作零写入拒绝。

#### Scenario: 另一主体查询 session
- **WHEN** 主体 B 使用主体 A 的 sessionId 查询或订阅，且没有相应读取权限
- **THEN** 服务拒绝访问，不泄露输入、结果或内部材料

#### Scenario: 执行授权暂不可确认
- **WHEN** 未结束处理无法确认当前执行或材料权限，且没有应先处理的停止或到期
- **THEN** 服务保持检查点为 blocked，不派发新调用；不能因后续授权恢复重置原期限或额度

#### Scenario: 运行中确认撤权
- **WHEN** 运行中的处理确认主体、channel 或必需材料的授权已撤销，且没有更早生效的停止决定或到期
- **THEN** 服务保存授权失败并有限收尾；重新授权不能让该失败处理自动重做

### Requirement: 输入接纳可绑定可信提交者

宿主原生 SDK SHALL 允许在 interactive `followUp` 接纳时独立提供经认证的 `submitter`，形状为两个非空字符串 `{namespace,id}`。身份形状错误返回 `invalid-submitter`（400）。该边界只接受宿主提供的身份，公开 HTTP 请求正文、输入正文、模型与工具参数均不得注入该字段。会话 `principal`、归属与当前权限规则保持原义。提交者作为当前 submit 授权的附加事实和输入在同一批持久接纳时冻结，不进入公开视图或模型材料。

原身份绑定 SHALL 随输入排队、纳入、同 ID 重读与显式恢复保留。携带提交者的重试经原 read 门后，若提交者与首次接纳的身份不同或原记录无身份，则返回 `submitter-conflict`（409），不更新或再执行原输入。未携带提交者时保持原重读语义。其他模式与 channel 的新输入请求携带提交者时返回 `unsupported-capability`。无该字段的既有记录继续可读和恢复。

#### Scenario: 共享会话交替接纳
- **WHEN** 宿主在同一 interactive session 依次接纳 A、B 的两项可信 followUp 输入
- **THEN** 各自的提交者随各自输入持久化，B 的接纳不替换正在执行的 A 的归属

#### Scenario: 不同提交者重试同 ID
- **WHEN** B 经当前 read 有权重试已经绑定 A 的输入 ID，且本次声明 B
- **THEN** 返回 `submitter-conflict`，原输入和执行保持原样

### Requirement: 持久接纳与原 ID 去重

session 创建 SHALL 先保存初始化，再返回成功；同 channel、同 sessionId 重试经当前权限检查后返回原 session，不覆盖归属或重选配置。首次返回 201，已有返回 200。

服务 SHALL 在持久接纳成功后才确认输入和开始处理，同一 session 内相同 requestId 只对应第一次接纳的输入。首次返回 202，重复返回 200 和原输入视图。

通过入口身份格式校验的 requestId SHALL 能按公开长度范围持久接纳；内部记录的命名空间或前缀 SHALL NOT 缩短该范围。普通接纳、组合打断和显式 workflow continuation SHALL 遵循同一身份规则，继续保留原幂等和当前授权顺序。

#### Scenario: 最长合法输入身份
- **WHEN** 调用方通过相应入口提交 128 字符的合法 requestId，且正文、权限、分支、名额与容量均允许接纳
- **THEN** 服务持久接纳原 requestId，不因内部 input 记录前缀报 invalid-change；冷重开后重试同 ID 返回原输入，不重新解析或派发

#### Scenario: session 创建回执丢失后配置变化
- **WHEN** 初始化已保存，调用方以原 sessionId 重试创建，但部署默认配置已经改变
- **THEN** 服务在当前授权成立时返回原 session 的公开视图，保持原配置和归属，不重新初始化或公开内部配置

#### Scenario: 接纳回执丢失
- **WHEN** 输入已经保存但响应丢失，调用方以相同 requestId 再次提交
- **THEN** 服务返回原记录，不重做输入解析或创建第二次业务处理，即使重试正文不同

#### Scenario: 接纳完成后回执尚未返回便关闭
- **WHEN** 输入已经保存，但提交调用尚未返回时宿主关闭 session
- **THEN** 原输入仍可找回；首次成功回执描述接纳时的 accepted 和 commitSeq，不混入关闭后的状态，旧调用不得重新挂上计时器或派发。恢复沿原期限处理，不能重新计时

### Requirement: 查询与观察不改变执行

服务 SHALL 提供 session 和输入的查询、列表及输入状态观察；GET、重连、退出观察和网络断开均不得启动、重做或取消业务处理。观察建立及逐项交付均检查当前读取权限；失权、凭证过期或权限不明时拒绝交付，已建立的观察丢弃缓冲并关流，不改变业务状态。

#### Scenario: 原连接断开后重新观察
- **WHEN** 调用方在输入执行期间断开，再以原输入 ID 建立观察
- **THEN** 服务提供当前提交边界的快照及后续状态，已完成时返回原结果

#### Scenario: 结果保存后观察权限失效
- **WHEN** 结果已经保存，但交付前调用方的读取权失效或无法确认
- **THEN** 服务拒绝交付或关闭已有观察，不泄露缓冲正文，不将原成功改为 blocked、失败或取消；后续获准读取仍取得原结果

#### Scenario: 观察的异步认证期间撤销材料读取权
- **WHEN** 快照已进入观察缓冲，重新认证等待期间材料读取权被撤销
- **THEN** 交付前重新检查读取权限，拒绝正文；首个观察事件尚未写出时拒绝，已建立观察则关流，保存的业务终态不变

#### Scenario: 空闲观察期间凭证或读取权失效
- **WHEN** 已建立的观察流暂无业务事件，到达心跳检查时凭证失效、身份变化或当前读取权不成立
- **THEN** 重新认证并检查读取权限后关流；心跳与业务事件串行检查和写出，不交付缓冲正文、不积压心跳，也不改变 JSONL 或业务执行。断连清理观察和计时器，后续获准重连仍从当前快照开始

### Requirement: 进程恢复与版本固定

服务 SHALL 按持久记录及原配置、内容、期限和实现依赖恢复。先按共享停止顺序处理终态、停止和到期；其余未结束工作因依赖或当前授权不足而保持 blocked，仍允许获准的查询和通用取消。

宿主 SHALL 在启动时或修复条件后显式调用 SDK 的恢复入口（下文简称 resume，具体命名由语言层定义）；该入口负责完整恢复检查，检查通过且没有新停止才继续原工作。读取、重新登录及重复提交不触发恢复，不新增独立的恢复资源。

对话历史 SHALL 以不可变消息记录保存；冻结请求固定准备时的完整历史前缀及停止说明，后续检查点更新不复制历史正文。追加消息 SHALL 与对应的输入、工具回执或终态同批提交。结果、计数和取消状态更新不得重复保存历史正文，也不得通过提高单批上限代替消除重复。

#### Scenario: 长历史请求恢复与后续输入
- **WHEN** 对话已有大量完整历史，冻结请求后接纳排队输入，随后进程关闭并恢复
- **THEN** 服务使用原请求前缀、配置、期限和剩余额度重发；排队输入不能进入原请求，后续轮次才纳入一次，日志不因请求更新重复写入历史正文

#### Scenario: 新消息与终态提交中断
- **WHEN** 新消息与关联检查点所在批次只写入部分字节便中断
- **THEN** 未完成批次不发布任何消息或终态；恢复沿原检查点处理，已经保存的模型结果不重新采样，历史不重复追加

#### Scenario: 授权恢复后继续原请求
- **WHEN** 工作仅因授权未知而 blocked，授权恢复且原期限、额度与实现仍有效
- **THEN** 查询仍只读；宿主调用 resume 后才恢复原检查点。重复 resume 不产生并行处理，也不复活已取消或失败的工作

#### Scenario: 完成后重启并修改部署默认内容
- **WHEN** 已完成输入所在服务重启，部署默认提示词已变化
- **THEN** 原输入返回保存的结果，旧 session 不改用新默认内容重新执行

#### Scenario: 写入结果不明
- **WHEN** 一次提交的写入失败或结果无法确认
- **THEN** 服务停止该 session 派发，重新读取记录判断事实，不以旧内存状态确认成功

#### Scenario: 缺少旧实现时取消未完成工作
- **WHEN** session 因业务实现缺失而 blocked，调用方仍具备当前取消权
- **THEN** 服务保存停止决定并完成通用收尾，不调用旧业务函数或模型；读取和观察本身仍不触发恢复执行

#### Scenario: 恢复检查期间关闭
- **WHEN** resume 正等待存储或授权检查，宿主关闭该 session
- **THEN** 这次恢复不能重新启用执行；之后新的显式恢复重新检查条件，不采用旧恢复的结果。关闭前尚未提交的输入也不能跨过这次关闭继续接纳；已保存的取消或终态不复活

#### Scenario: 停止决定已保存但收尾写入失败
- **WHEN** 已保存失败或取消决定，终态写入失败
- **THEN** 停止该 session 派发并拒绝沿旧内存确认结果；错误不能成为无人接管的后台拒绝，重新打开后沿保存的停止决定收尾，不改成成功或重发模型

### Requirement: 有限取消与关闭

服务 SHALL 持久记录有效停止决定并有限收尾，在收尾后确认业务取消；进程关闭只保留可恢复检查点，不等同于业务取消。四类 channel 的派发、结果采用与恢复 SHALL 遵循下列优先顺序，已保存终态或停止决定不得被迟到结果、校验错误或恢复条件不足覆盖：

1. 已有终态只读；所属未收尾工作仍继续必要清理。
2. 已保存停止决定继续收尾，保留原原因。
3. 尚无决定且绝对期限已到，按 deadline 取消。
4. 处理明确取消；确认撤权则授权失败，授权不明或恢复缺项则 blocked。
5. 检查已保存的明确中断与执行资格，才可继续原工作。

多个停止原因以第一个有效持久决定为准；同次检查发现到期与撤权时期限优先。实现理由见[共同执行架构](../../../docs/design/runtime/05-conversations.md#55-停止有限收尾与恢复顺序)。

#### Scenario: 取消先于成功提交
- **WHEN** 取消已被持久接纳，模型成功结果随后返回
- **THEN** 迟到结果不能成为业务成功；服务完成有限本地收尾并保留停止原因

#### Scenario: 成功先于取消提交
- **WHEN** 结果和成功终态已提交后才收到取消
- **THEN** 服务保留原结果，不将成功改为取消

#### Scenario: 并发关闭及单个 session 清理失败
- **WHEN** 多个调用同时关闭 core，且其中一个 session 的清理失败
- **THEN** 所有关闭调用等待同一次完整清理并得到同一失败结果；其余 session 和 Journal 仍须关闭，再释放卷占用。旧句柄不能查询、重复提交、观察、恢复或取消新服务持有的工作；session.close 也丢弃已有观察尚未交付的终态缓冲

### Requirement: 停稳判定与等待入口

服务 SHALL 提供一个停稳等待入口（`whenIdle`）：当前已提交事实里没有任何未收尾工作时它立即返回，否则它等待这些工作各自的驱动任务结算后再返回。停稳 SHALL 只由已提交事实判定，与 rewind/safe-points 的忙时判据同源：未终结 turn（含 blocked 检查点）、排队输入、无 turn 的活输入、在途工具调用、被活工作拥有的 pending attempt、未收尾 child、未消费 inbox 投递、持有调度的 loop 轮次；已开始且未完成的关闭也算未停稳。没有活动提交任务、只剩孤儿 pending attempt（本地收尾已保存）的 session SHALL 视为停稳——等待入口不因被放弃的迟到调用而挂起。该入口不写任何记录、不触发模型、工具或恢复；对阻塞于授权的 blocked 检查点，它 SHALL 按其已收尾守卫等待对应任务结算后返回（等待 blocked 复活不是它的职责）。

#### Scenario: 空闲 session 立即返回
- **WHEN** 一个 session 已无任何未收尾工作，调用方请求停稳
- **THEN** 等待入口立即返回；日志无任何新增记录

#### Scenario: 取消后等待停稳
- **WHEN** 一条取消已持久提交，其收尾仍在进行，调用方请求停稳
- **THEN** 等待先观察到收尾批已提交、驱动任务结算后返回；迟到的模型结果不能使已返回的停稳失效

### Requirement: 取消的组合语义分解为三个独立参数

取消 SHALL 由三个正交参数表达，不得合并为单一开关：`scope`（`current-turn` 只停当前轮、`session` 含未来触发，loop 的调度停止属后者）；`queue`（`preserve` 保留排队输入待后续 turn、`discard` 同批丢弃全部排队输入）；新输入的位置 SHALL 由投递层决定而不由取消决定。缺省组合 SHALL 保持现行语义（停止当前轮并同批丢弃排队输入），显式参数才可表达保留与插队。`queue` 参数管辖的是 next-turn 排队输入；未被 claim 的 steer 投递（next-step）在 turn 取消的终态批中 SHALL 退化为下一 turn 的排队输入，不适用丢弃。停止决定一旦提交不可回退，取消参数不得隐含"取消失败可重试回滚"。

`queue` 的选择 SHALL 随停止决定一同持久化：恢复或迟到收尾按该选择处置排队输入，不得因为重启或收尾路径重新按缺省值丢弃已被要求保留的输入。取消收尾后队列若仍有排队输入，服务 SHALL 按原接纳顺序继续启动队首，不把保留的输入留在无人推进的状态。

#### Scenario: 保留排队只停当前轮
- **WHEN** 以 `scope=current-turn, queue=preserve` 取消一个有排队输入的 session
- **THEN** 当前轮停止收尾，排队输入保持 queued 且其接纳期限不变，后续 turn 启动时按序晋升；session 不因本次取消进入不可恢复状态

#### Scenario: 新输入不因取消而丢失位置语义
- **WHEN** 取消与新提交并发，新提交在取消提交之前被接纳
- **THEN** 新提交按其 target 与 queue 参数获得确定位置（当前 turn、排队或丢弃），取消不追溯改变已接纳输入的位置

### Requirement: 事务化打断并发送

服务 SHALL 提供组合入口，在同一次提交边界内完成"接纳新输入 + 持久停止决定"：先验证并持久接纳新输入（含幂等键），再发出停止决定；任一步失败则整体不生效，不留下"已取消但新指令未进入"的中间态。同幂等键重放 SHALL 返回原结果。该入口不改变停止优先顺序，也不绕过取消的组合参数。

接纳与停止 SHALL 落在同一批持久事实里（一次追加），而不是两次先后提交：这样部分生效在物理上不可表达，调用方无需依赖回滚。该批的排队丢弃 SHALL 排除本次新接纳的输入本身；新输入按 next-turn 目标登记并在旧 turn 收尾后启动。同幂等键重放只返回原句柄，不再次停止另一 turn。

#### Scenario: 打断并发送的原子性
- **WHEN** 调用方以同一幂等键请求打断并发送，而新输入在验证阶段失败
- **THEN** 停止决定不生效，session 保持原执行状态；重放同一键不产生部分效果

#### Scenario: 打断后新输入成为下一轮
- **WHEN** 打断并发送成功，原 turn 正在收敛
- **THEN** 新输入以 next-turn 目标登记并唤醒，旧 turn 的收敛不受新输入影响；旧 turn 的已提交事实保留

### Requirement: 消息分页的公开形状

消息分页结果 SHALL 使用统一公开形状:`{messages: [...], nextCursor: <不透明字符串或 null>}`,其中 `nextCursor` 恒在、无更多页时为 null;页内消息按物理提交顺序,每条至少含物理下标 `index` 与所属 `turnId`。公开消息 SHALL 按提交原样携带 assistant 的可选 `responseRef` 与工具声明批 `toolCalls`,逐字段与存储形状一致,三种语言实现一致。游标绑定 session、branchId、逻辑 head、物理提交上界及下一物理下标；续读仍使用原快照，不跟随当前分支或新追加。无更多可见消息时返回空页；显式分支/head 与游标绑定冲突、跨 session 复用或游标损坏 SHALL 返回 `invalid-cursor`。语言实现不得以省略键或别名键表达同一事实。

工具回执消息的公开字段集 SHALL 恒为 `{index, role:"tool", content, turnId, callRef, callId, name, isError}`：`callId` 是 provider 的配对身份，必须来自该批 assistant 声明里已提交的 `toolCalls.id`；回执不携带 `createdAt` 或 `requestId`——这两种事实不属于配对身份，且在未持久化它们的实现里只能靠读取时补当前时间或猜值来满足，那等于伪造。其余角色按各自既有字段集投影。纯消息投影函数可继续使用整数下标，公开会话读取由 History 层封装为固定快照游标。

#### Scenario: 末页与续读
- **WHEN** 读取方以缺省游标读取不足一页的历史,再以返回的 nextCursor 续读
- **THEN** 两次结果不重叠且并集等于完整可见历史;末页 nextCursor 为 null

### Requirement: 可追溯执行与用量

服务 SHALL 保存解释接纳、模型调用、结果和终止原因所需记录以及已知 usage。acceptedAt、terminalAt、attempt.recordedAt 与相应事实同批保存，恢复不重置；累计 usage 更新原 attempt，重发另记 attempt，缺失字段保留未知。usage 的逐字段最终确认与数字同批保存，遵循 usage-statistics 的完整总量、缓存分项和确认合同；模型身份与执行归属从原冻结请求取得，不维护另一套持久累计账本。运行日志只记录必要脱敏故障信息，不作为恢复或计费事实。

#### Scenario: 模型断流且未报告 usage
- **WHEN** 已登记的模型调用中断且无法取得完整 usage
- **THEN** 服务记录调用及 usage 未知，不报告已知零消耗或虚构完整计量

#### Scenario: 同一次调用重复报告累计 usage
- **WHEN** 同一 attempt 多次报告累计 usage
- **THEN** 服务更新原 attempt 的已知值，不累加每次报告；进程恢复后也不重新累计原值，最终字段不因较晚缺省确认而降级

#### Scenario: 运行日志输出失败
- **WHEN** JSONL 业务提交正常，但运行 log 输出失败
- **THEN** 服务不因此重发请求或改写业务终态；JSONL 提交失败另按提交不明规则处理

#### Scenario: 只有部分字段最终确认
- **WHEN** input/output 已最终确认而缓存或 reasoning 未报告或仍临时
- **THEN** 保留完整总量及分项各自的未知/临时状态，不用业务成功替代计量确认

### Requirement: loop 取消覆盖未来触发

loop 的 SDK 会话级取消入口（`scope=session`，也是 loop 的缺省）SHALL 在同一 session 提交边界持久停止未来触发并停止当前尚未结束轮，包括空闲及尚未首次提交时。已完成轮保留原结果。有限收尾后返回 `{sessionId, status: "stopped", cancelRequested: true}`，不附带业务正文；会话级取消后不能通过 resume、输入重试或新输入重新启用该 session。显式 `scope=current-turn` 只停止未结束的当前轮并返回该轮结果，不停止未来触发；没有当前轮时按无取消目标拒绝。会话级停止回执不替代各轮 `Submission` 的业务结果。

#### Scenario: 取消与定时接纳竞争
- **WHEN** 定时器准备接纳下一轮，同时收到明确取消
- **THEN** 接纳先提交则该轮进入取消收尾；停止先提交则不创建该轮；两种顺序都不再触发后续轮

#### Scenario: 单轮成功先于整体取消
- **WHEN** 本轮成功已提交但整个 loop 仍在等待，随后收到取消
- **THEN** 保留该成功结果并持久停止调度，取消回执不能仅返回原成功而遗漏停止确认

#### Scenario: 停止时原实现不可用
- **WHEN** loop 已 blocked 或服务缺少原 workflow 实现，主体仍有取消权
- **THEN** 通用取消不调用 initial、advance、模型或外部工具，也能阻止未来触发并完成必要本地收尾

### Requirement: loop 关闭保留调度

本地 session 关闭或服务关闭 SHALL 停止定时唤醒、实际调用和观察并使旧调用资格失效，保留已提交调度与本轮检查点，不记为用户取消。恢复 SHALL 经过原有显式宿主入口，读取和重新认证不触发执行。

#### Scenario: 关闭与恢复授权检查竞争
- **WHEN** resume 正等待授权时宿主关闭 session
- **THEN** 该次恢复返回后不能重新启动定时器或派发，之后新的显式 resume 重新检查并按原记录恢复

#### Scenario: 已取消 loop 重启
- **WHEN** 停止事实已保存，服务在收尾期间中断并重启
- **THEN** 只继续停止收尾，不因未来 nextAt 或授权恢复启动任何新轮

### Requirement: loop 输入使用共同查询合同

loop 的首次外部输入与后续 schedule 输入 SHALL 共享 session 内 requestId 去重、JSONL commitSeq、当前读取授权、输入查询及观察流重连合同。列表包括定时输入，不公开 child 内部输入。调度状态、历次结果和当前轮分别投影，不新增永久等待、调度 CRUD 或另一条事件流。

#### Scenario: 重试已存在自动输入 ID
- **WHEN** 客户端对已保存的定时输入 ID 重复 POST 或重新订阅
- **THEN** 当前授权成立时返回原记录或其快照，不视为新的启动、补跑或用户输入

#### Scenario: 单轮观察断开
- **WHEN** 调用方关闭或该输入的观察流断开
- **THEN** 只清理连接；loop 继续既定调度，下一次认证后通过 session/inputs 查询选择要观察的轮

### Requirement: 结构化服务错误

服务错误 SHALL 保留稳定的 `code` 与 `message`，并可附带可选的结构化 `details`。details SHALL 只描述解释本次错误所需、调用方有权获知的有限事实；不要求所有错误都提供 details。公开 details SHALL 使用 JSON object。SDK 生成的约束诊断以 constraint 标识判定位置，当前增量包括 material-read、target、generation、capacity、conversation-tools 与 observation；按实际关联可含 conversationId、target、tool、sourceTool、sourceCallRef、limit、actual、callRef 或 lastCommitSeq，不返回任意内部对象。相同失败经 SDK、观察流 `result.error` 和历史查询呈现时 SHALL 保持相同字段语义。

#### Scenario: 授权拒绝可定位
- **WHEN** 当前调用因 conversation、source 工具或 delegation target 不在允许范围而被拒绝
- **THEN** 错误保留既有 code，并在适用时提供调用方可见的相关标识或已声明上限，SDK 返回相同 details

#### Scenario: 已接纳请求执行失败
- **WHEN** 已接纳请求在工具或执行步骤失败并提交错误结果
- **THEN** 观察流 `result.error` 与后续历史读取返回同一 code、message 和 details，不创建独立错误记录

#### Scenario: 传输不能表达 details
- **WHEN** 相同服务错误通过另一支持的传输方式返回
- **THEN** details 保持结构化字段并语义一致，不折叠进 message 文本

#### Scenario: 失败细节涉及受限材料
- **WHEN** 错误根因包含 credential、工具参数或结果正文、私有路径，或调用方无权访问的资源
- **THEN** 服务不在 details 中泄露这些值，也不通过错误确认受限资源是否存在

#### Scenario: 旧错误没有扩展信息
- **WHEN** 某类拒绝没有调用方可公开的额外定位事实
- **THEN** 服务仍返回原 code 与 message，details 可省略且不伪造空字段或内部诊断内容

#### Scenario: 上游错误类型是有界的唯一例外
- **WHEN** 模型协议在成功的流内返回结构化 `error` 对象，而既有稳定码不足以区分原因
- **THEN** SDK 可在 details 的 `upstream` 内保留该错误的**受控类型标识**：`type` 必须匹配 `^[A-Za-z0-9_.:-]{1,64}$`，不匹配则整体省略
- **AND** 这是唯一把上游错误字段写入 details 的路径，且只写入上述 token：合同不保留上游 `message`、错误正文、原始帧或未声明扩展字段。上游散文无法被可靠脱敏，也不参与分类，因此不进入持久事实
- **AND** `upstream` 只含该 token 时，其结构上不可能携带会话材料，读取该错误不触发材料授权；`details` 出现任何其它键或其它形状仍按「失败细节涉及受限材料」处理
- **AND** 摘录不参与分类：稳定码只由封闭词表与数值状态决定

### Requirement: 模型失败的公开重试分类

模型协议失败 SHALL 在公开错误面附带派生的 `retryable` 布尔，含义仅为「以同一请求再发一次是否可能得到不同结果」。它 SHALL NOT 表示终态可原地恢复、远端副作用可重做，或 SDK 已自动重试。`retryable` SHALL NOT 进入持久记录：它随公开投影按 `code` 由单一派生函数生成，因此词表调整不会让历史记录与当前分类产生两套结论。派生表 SHALL 覆盖该语言协议层会产出的全部模型码，并由枚举测试与协议层自身的 `(code, retryable)` 映射比对，禁止出现「协议可重试、公开面不写该键」的静默缺口。

#### Scenario: 可重试与不可重试的边界
- **WHEN** 读取一次模型失败的公开错误
- **THEN** `transport`、`rate-limit`、`incomplete-stream` 为可重试；`context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large` 为不可重试
- **AND** 期限到期、逻辑额度耗尽、恢复结果未知、工具参数或执行失败、授权拒绝、存储故障与会话损坏属非模型失败，不写 `retryable`

#### Scenario: 上游 token 的语义歧义不进入可重试桶
- **WHEN** 上游用同一 token（例如 `api_error`）既表示瞬态服务故障，又表示确定性的输出预算耗尽
- **THEN** 该 token 不映射为可重试的 `transport`；它落 `model-error` 并保留 `upstream.type`，由宿主依据稳定码与摘录判定，SDK 不据上游文案或单一 token 承诺可重试性

### Requirement: 工具错误详情沿原调用保存

SDK 产生的工具失败详情 SHALL 随原 ToolCall 保存，公开工具事实可含可选 details。有 details 的模型工具错误回执 SHALL 使用 `{error:{code,message,details}}`，以便调用方定位拒绝；没有 details 的既有工具回执保持原合同。来源读取拒绝 SHALL 只失败本次协调操作，不把它升级为父级执行撤权。第一停止原因与终态 SHALL 保持不可覆盖，取消与迟到失败竞争仍遵循原提交顺序。

#### Scenario: 目标材料读取失败但父级仍可执行
- **WHEN** 已声明目标对交付材料的当前 read 授权被拒绝，父级自身执行权仍成立
- **THEN** 本次创建回执保存 conversation-forbidden 和 material-read 约束详情；父级仍可处理该错误并选择获准目标，未创建的 child 不占容量

#### Scenario: 迟到错误不覆盖取消
- **WHEN** 取消决定已持久提交后，在途调用返回带 details 的失败
- **THEN** 原取消和停止原因保持；后来的错误不得改写已确定终态或重新启动执行

### Requirement: 数据卷单进程独占

服务 SHALL 在访问可写 session Journal、创建/恢复 session 或修复 Journal 尾部之前，取得该数据卷覆盖服务生命周期的操作系统级独占锁。锁 SHALL 由卷 owner 持有至服务关闭完成或进程退出；单次 append 不得重新获取卷锁。若锁被其他进程持有，服务 SHALL 以 volume-already-open/409 和 storage-owner 约束详情明确拒绝成为该卷 owner，且不得以该进程尝试修复或写入卷内容。此合同只保证同一操作系统提供的文件锁语义，不构成分布式锁承诺。

#### Scenario: 第二服务打开同一卷
- **WHEN** 进程 A 已持有数据卷的可写生命周期锁，进程 B 尝试打开同一卷
- **THEN** B 在打开可写 Journal 或执行恢复前明确失败，不静默等待接管、不降级为可写且不修改该卷

#### Scenario: 同一卷的路径别名
- **WHEN** 两个进程通过不同路径表示同一数据卷并分别请求可写访问
- **THEN** OS 锁按同一卷身份阻止第二个 owner

#### Scenario: 独立数据卷
- **WHEN** 两个进程分别打开互不相同的数据卷
- **THEN** 两个卷可分别取得 owner 并独立服务

#### Scenario: owner 正常关闭
- **WHEN** 卷 owner 关闭服务
- **THEN** 服务先完成既有 session/Journals 关闭，再释放卷生命周期锁，之后另一个进程可取得 owner 并恢复

#### Scenario: owner 进程异常退出
- **WHEN** 持锁进程异常终止
- **THEN** 操作系统回收进程锁，后续进程可显式打开并按原恢复合同校验数据；锁不代表未提交内容已持久化

### Requirement: 创建、打开与恢复各自明确

`create` SHALL 按 channel 与 sessionId 幂等创建：首次创建须先持久化初始化再确认；相同 ID 已存在时返回原 session 且不覆盖其归属或初始化。`open` SHALL 只打开已存在 session；不存在时返回 `session-not-found`，不得创建空 session。读取和打开 SHALL 不调度工作；只有宿主显式调用 recover 才可恢复检查并继续原工作。

#### Scenario: 首次创建后回执丢失
- **WHEN** session 初始化已持久化但 create 回执丢失，调用方用相同 channel 与 sessionId 重试
- **THEN** 服务返回原 session，不产生第二份初始化或覆盖当前配置

#### Scenario: 打开不存在的 ID
- **WHEN** 调用方 open 的 sessionId 从未创建或对应 Journal 已缺失
- **THEN** 服务返回 `session-not-found`/404，不新建文件、空 session 或初始化记录

#### Scenario: 打开有待恢复工作的 session
- **WHEN** 已存在 session 含有未完成的持久工作，调用方只执行 open 或 view
- **THEN** 服务返回可读取状态但不派发执行；宿主须显式调用 recover 才可继续既有恢复合同

### Requirement: Session 实现依赖和显式重绑定

实现兼容性 SHALL 按 session channel 对该 session 执行和恢复的实际实现依赖计算；无关 channel 或无关装配变化不得使其不兼容。检测到实际依赖变化时，服务 SHALL 保持 session 可查询并允许既有通用取消，不得自动用新实现恢复。rebind SHALL 使用当前 configure 权限，成功返回更新后的 session 视图并记录 binding 变更。请求 SHALL 为 `{expectedHead:{branchId,head},implementationHash}`，显式确认原分支头与当前部署目标标识；分支头或目标标识不匹配时返回 409，不能误接纳并发更新。`rebind` SHALL 仅在同一串行提交边界确认无在途调用、排队/待执行工作、待提交辅助工作、父级回调及活动 loop 调度后接受当前实现；rebind 只影响其后新接纳的输入，不更改任何既有 input、历史消息、冻结 request、结果或 workflow 检查点。首版 rebind SHALL 仅开放 interactive 的初始或 turn 已收尾边界；其他 kind 返回 unsupported-capability，workflow checkpoint（包括 continuation 使用的旧检查点）不隐式迁移。全局实现标识 SHALL 按 channel 提供，不能因另一 channel 的标识变化拒绝本 session。视图 SHALL 提供 implementation:{boundHash,availableHash,compatible}，与存储损坏错误分开。旧输入、请求模型、工具事实和材料读取 SHALL 从其原绑定解析；新绑定只影响后续输入，并重置其默认选择为当前宿主默认。

#### Scenario: 其他 channel 的实现发生变化
- **WHEN** 当前部署中某个 session 未依赖的 channel 或装配代码变化
- **THEN** 该 session 的兼容性不因此改变，仍按自己的实际依赖检查恢复

#### Scenario: 依赖实现变化后显式 rebind
- **WHEN** session 依赖的实现变化，且 session 完全空闲、无待执行工作、无活动 loop，调用方具有当前管理权限并显式 rebind
- **THEN** 服务记录当前实现绑定；已有历史和 request 不变，只有之后新接纳的输入采用新实现

#### Scenario: rebind 与待执行工作竞争
- **WHEN** rebind 检查时存在在途模型/工具调用、排队输入、待执行输入、父级回调、待提交辅助工作或活动 loop
- **THEN** 服务返回 409 `session-busy` 拒绝 rebind，不隐式取消、等待或迁移这些工作

#### Scenario: 历史冻结请求在 rebind 后读取
- **WHEN** 日志中存在 rebind 前冻结的 request 或历史记录
- **THEN** 其 payload、实现归属和恢复决策保持原值；新实现不得改写或重新解释该请求

#### Scenario: 未完成 workflow 的实现已不可用
- **WHEN** 未完成 workflow 依赖旧实现，且服务没有 workflow 迁移能力
- **THEN** 服务不以 rebind 将其从头重跑，保留可读取/通用取消能力并明确保持不可恢复状态

### Requirement: 绑定切换与输入冻结

rebind SHALL 保留初始记录、conversation 身份与历史，追加当前部署绑定的快照及标识。未来 input SHALL 固定接纳时绑定，原 input 继续引用原绑定；配置更新、恢复、错误及 usage 读取不得把新配置套用到旧调用。新绑定的工具范围须重新检查当前授权，原 child/输入上限不得扩大。rewind SHALL 继承截点的绑定；不可用实现不得因 rewind 自动换成新代码。

#### Scenario: 输入授权等待期间接受新绑定
- **WHEN** 输入按旧绑定等待授权，rebind 先提交，随后该输入继续接纳
- **THEN** 接纳重新核对新绑定与当前权限，再固定新配置；不能沿用旧模型或旧工具授权

#### Scenario: 新绑定移除历史工具
- **WHEN** 新部署移除旧输入用过的工具，用户在安全边界 rebind
- **THEN** 旧工具证据和来源仍按原快照及当前 read 权限读取，不要求重新执行旧工具；新输入只获得新绑定的工具

#### Scenario: 新绑定后读取旧输入与 rewind
- **WHEN** 用户查询旧输入、用量或回退到 rebind 前安全点
- **THEN** 读取沿原绑定，回退也继承原绑定，不重算或重复执行历史；需要新实现时再次显式接受

### Requirement: Session 活动投影与范围观察

服务 SHALL 从原持久 Journal 事实派生活动 snapshot 和增量，不维护第二份活动账本。既有输入范围观察继续使用原观察入口。快照 SHALL 为 `{sessionId,commitSeq,conversations,requests}`；conversation 项包含 conversationId、parentConversationId（根为 null）、turnId、generation、status、activity、modelCalls、toolCalls、lastEventAt，使用原创建归属关联 submission/call。程序调查根 SHALL 额外返回可用于 usage 与工具事实 scope 的不透明 `investigationRef`；引用不通过拼接内部 key 获得，不为 child 或主 conversation 合成调查引用，也不改变 investigate 的业务 candidate。无 conversation 请求使用 requests 项的 requestRef、purpose、status、conversationId:null 表达。增量事件 SHALL 使用 `type:"activity"` 或 `type:"tool"` 并携带原身份和 commitSeq；同一 session 的活动观察 SHALL 可选缩小到一个 conversation。无 conversation 的直接 request SHALL 如实标记为不属于 conversation，不得合成虚假 conversation。公开活动 SHALL 不含 role 字段。查询与观察只读，不启动或恢复工作；快照和增量交付均检查当前读取权限。

#### Scenario: session 活动快照
- **WHEN** 调用方具有 session 当前读取权并请求 activity snapshot
- **THEN** 服务返回同一提交边界的活动投影，并可从持久事实重建

#### Scenario: 缩小到一个 conversation
- **WHEN** 调用方请求 session 内某 conversation 的活动
- **THEN** 返回投影只包含该 conversation scope 的活动，不改变其他活动或执行状态

#### Scenario: 直接 request 未创建 conversation
- **WHEN** session 通过不创建 conversation 的 channel 执行 request
- **THEN** 活动投影保留 request 状态并明确无 conversation 归属，不创建占位 conversation

#### Scenario: 活动观察连接断开并重连
- **WHEN** 观察者断开后以当前合法 scope 重连
- **THEN** 服务提供当前快照及之后已提交增量，不丢失执行事实、不触发重复执行

#### Scenario: 读取权限撤销
- **WHEN** activity snapshot 或增量交付前调用方读取权失效或无法确认
- **THEN** 服务拒绝/关闭观察且丢弃未交付缓冲，不改变 session 执行

### Requirement: 观察缓冲有界且结束后可续订

观察 SHALL 使用有界缓冲，不因消费端落后而无限保留。缓冲预算 SHALL 同时约束待交付的已提交通知与本地预览唤醒，二者共用同一上限且计数口径一致（当前增量：最多 32 条待交付项、正文与材料副本合计 1 MiB）。超出预算时服务 SHALL 结束该观察并返回 `slow-observer`（503），丢弃未交付缓冲，不阻塞写入方、不改变 session 执行。

结束观察的错误 SHALL 携带 `details:{constraint:"observation", lastCommitSeq}`，标明该观察实际交付到的提交边界；`lastCommitSeq` 是调用方有权获知的既有事实，不引入新账本。

观察不重放历史：续订按「活动观察连接断开并重连」从当前快照开始并交付之后的增量。因缓冲耗尽而结束的观察 SHALL 可按同一规则续订；调用方据 `lastCommitSeq` 与快照 `commitSeq` 判定缺口，并用既有有界读取入口（activity、消息分页、工具事实、InputView）补齐所需事实。SDK SHALL 不承诺逐条重放已丢弃的增量。

#### Scenario: 消费端落后于写入
- **WHEN** 观察者的待交付项超过 32 条或保留正文超过 1 MiB
- **THEN** 该观察以 `slow-observer` 结束，`details.lastCommitSeq` 为其已交付边界；写入方与 session 执行不受影响

#### Scenario: 缓冲耗尽后续订
- **WHEN** 调用方以同一 scope 在 `slow-observer` 之后重新观察
- **THEN** 服务先交付当前快照，再交付该时点之后的新增量；不重放已丢弃的增量，也不重复执行任何工作

#### Scenario: 预览唤醒计入同一预算
- **WHEN** 观察者在同一观察中同时接收已提交通知与模型增量预览
- **THEN** 两类待交付项计入同一 32 条上限，不各自拥有独立预算

### Requirement: Input 进度的稳定读取路径

服务 SHALL 允许调用方通过 `find_input(request_id).progress` 获取该 request 所属 input 最近一次已提交的 progress；输入完成后仍返回最终已提交值。查询 SHALL 只读，不额外累计或持久化进度账本，并遵循既有当前读取授权。

原生 find 返回公开 InputView 或空值，不返回内部 input 记录或创建新的运行句柄；未知 ID 仍须先通过当前基础 read。InputView SHALL 包含 sessionId、requestId、commitSeq、原绑定的 contentVersion、status、cancelRequested 和 progress；适用时附原 branchId／historyHead、delivery／turnId、调度来源／时点／原期限，以及已提交 output 或结构化 error。progress 为 `{phase,details?}`，不得把内部 checkpoint 或未采用候选作为 details。interactive 的 queued／included／discarded 投递身份与 turn 结果分开；共享 turn 保留各输入身份。冷开后尚未恢复的已接纳工作 SHALL 不声称本地正在执行，排队输入仍保持 queued 阶段。

输入列表 SHALL 按首次持久接纳顺序包含各分支输入及 loop 各轮，使用默认50、范围1–200的固定上界分页；后续提交或分支切换不改变原游标集合。每页与单项交付均复核当前原材料读取权。原 progress 与结果不得从当前另一分支、最新 input 或下一 loop 轮重算。

#### Scenario: 活动 input 查询进度
- **WHEN** input 尚未终结且存在已提交 progress
- **THEN** 查找该 input 后的 progress 返回对应 request 最新已提交进度

#### Scenario: 已完成 input 查询进度
- **WHEN** input 已完成且不再变化
- **THEN** 相同读取路径返回最后已提交 progress，而不要求查询者定位内部 projection 字段

#### Scenario: progress 尚未产生
- **WHEN** 该 input 未提交任何 progress
- **THEN** progress.phase 继续反映既有输入状态，业务 progress.details 在没有已提交业务投影时可省略或为 null，不伪造空步骤或零进度

### Requirement: 已提交模型响应的受控读取

服务 SHALL 按原 requestRef 提供只读 response 读取，返回 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`。它是原 request.result 的投影，不创建新的响应执行实体。尚未接纳完整响应时返回 response-not-found/404，不把临时 preview 当作已提交结果。读取 SHALL 检查该请求原输入绑定、来源材料与当前 read 权限；不需要旧执行实现仍可用，不调用 provider、工具、宿主业务函数或触发恢复。正常 text 与 reasoning blocks SHALL 保持 adapter 接收顺序，text 仅为普通正文。

#### Scenario: generation 完成后读取 reasoning
- **WHEN** generation 的完整响应已接纳且含真实 reasoning_content，调用方按该 requestRef 读取 response
- **THEN** 返回原已提交 text/reasoning blocks，不要求该 channel 存在 conversation

#### Scenario: attempt 预览尚未接纳
- **WHEN** provider 正在流式返回 reasoning，但完整响应尚未持久接纳
- **THEN** response 读取返回 response-not-found，不能将未完成内容确认为历史结果

#### Scenario: 旧响应在 rebind 后读取
- **WHEN** 新绑定已经生效，调用方读取旧 requestRef 的完整 response
- **THEN** 返回原响应和原模型身份，经原材料的当前 read 授权检查，不用新实现重算旧内容

### Requirement: 会话范围的模型内容预览

已有 session/conversation 观察 SHALL 交付对应范围内真实请求的内容 delta，包括并行 child 和直接请求。事件 SHALL 携带 requestRef、attempt、kind、blockIndex、sequence 与原 conversationId/turnId；无 conversation 的请求使用 null，不创建占位会话。session snapshot/activity 的 partials SHALL 反映当前进程实际持有的预览，retry/取消/失败/close 后移除；input watch 沿原 partial 清除语义，仅提供 interactive 主 conversation 正文。session activity 读取与事件可含当前 partials，每项 SHALL 为 {requestRef,attempt,conversationId,turnId,blocks}，身份缺省为 null，不重复正文或 chunk 序号。读取 SHALL 先固定原 records 和投影，再授权该边界。预览 SHALL 不构成已接纳业务结果，不维护永久 token 事件日志。

#### Scenario: 并行子会话流交错
- **WHEN** 两个子会话的 reasoning/text chunks 交错到达
- **THEN** 客户端可按原 conversationId、requestRef、attempt 分别归并 blocks，不把不同请求内容拼接

#### Scenario: 无 conversation 的 generation 预览
- **WHEN** generation 的真实模型请求流出 reasoning/text
- **THEN** session 观察流提供 conversationId:null 的临时 delta，业务 output 仍在完整校验提交后确认

#### Scenario: 预览失败后重新观察
- **WHEN** 含预览的 attempt 已取消、失败或因 retry 被替换后观察者重连
- **THEN** snapshot 不保留该 attempt 的预览，也不将其放入已提交 response 或历史

### Requirement: 请求预算查询授权

按 requestRef 读取预算快照 SHALL 首先从指定 session/input 内定位实际模型请求，并使用其既有当前读取权限和归属规则。不得通过未授权 requestRef 判断受限 session 是否存在或读取其上下文内容。

#### Scenario: 获准读取 request 预算
- **WHEN** 调用方当前具有对应 session/input 的读取权
- **THEN** 服务可返回该 request 的只读预算投影

#### Scenario: 未授权读取其他主体 request
- **WHEN** 调用方对 request 所属 session 没有当前读取权
- **THEN** 服务拒绝且不返回窗口、估值、输入正文或可确认资源存在性的细节

### Requirement: Session metadata 原子创建与读取

session create SHALL 可携带 JSON object metadata，首次省略时保持缺省；显式非 object metadata SHALL 返回 invalid-metadata/400；SDK 惯用拼写及 create 请求均使用 metadata，并 SHALL 在首次 session 初始化持久提交时与 session 身份、归属原子保存。相同 channel/sessionId 的幂等 create SHALL 返回首次保存的 metadata，不以重试参数覆盖。metadata 中的业务 ID SHALL 作为普通值处理，不隐含唯一约束或重复创建拒绝。授权的 session view 与 list SHALL 读取已保存的 metadata；它们 SHALL 不恢复或调度 session。

#### Scenario: 首次创建携带 metadata
- **WHEN** 主体在创建新 session 时提交 metadata
- **THEN** 服务在确认创建前将 metadata 与初始化同批持久化，后续获准 view/list 返回相同值

#### Scenario: 创建写入中断
- **WHEN** 初始化与 metadata 批次未完整提交便发生存储中断
- **THEN** 服务不确认创建，也不暴露只有 session 或只有 metadata 的半成品；恢复按原 Journal 原子性处理

#### Scenario: 相同 ID 使用不同 metadata 重试
- **WHEN** 首次创建已保存 metadata M1，调用方以相同 sessionId 及 metadata M2 重试 create
- **THEN** 服务返回原 session 和 M1，不覆盖为 M2

#### Scenario: 业务 ID 重复
- **WHEN** 两个获准创建的 session metadata 含相同业务 ID
- **THEN** 服务按各自 session 身份保存并返回该值，不自动判重或合并 session

#### Scenario: 未授权枚举或读取
- **WHEN** 主体请求其无权访问的 channel/主体 session list 或 view
- **THEN** 服务不返回 metadata，也不泄露被隔离 session 的存在性

### Requirement: 授权的 Session 列举

服务 SHALL 提供获准调用方按可访问 channel 与主体列举 session 的只读入口。列表仅含当前可读取的 session 和公开 metadata；列举不触发恢复、调度或创建。

#### Scenario: 列举调用方可读 session
- **WHEN** 调用方在 channel 上具有当前列举/读取权限
- **THEN** 服务只返回该授权范围内的 session 标识与公开视图，包括已保存 metadata

#### Scenario: 枚举期间权限变化
- **WHEN** 列表生成或逐项交付时读取授权撤销或无法确认
- **THEN** 服务拒绝或停止交付受限条目，不改变 session 执行状态

### Requirement: 仅删除静止 Session

SDK 提供对应操作并检查当前 delete 权限。服务 SHALL 仅允许删除没有在途调用、排队或待执行输入、活动 loop 调度/轮次、未收尾子工作及待提交事务的 session。检查与删除 SHALL 在原 session 串行提交/生命周期边界内完成。忙碌时服务 SHALL 返回 409 session-busy 明确拒绝且不得隐式取消、停止或修改其工作。删除接受后，session SHALL 先从可见集合移除，再清除 Journal 与关联 session 文件；已移除的 session 不得因删除中断而由 list/open/recover 作为有效 session 重新呈现。

#### Scenario: 删除静止 session
- **WHEN** 当前主体有删除权限，且 session 无活动、排队、调度或待提交工作
- **THEN** 服务先将 session 从可见集合移除，再清除持久 Journal/文件，成功返回删除完成

#### Scenario: 删除活动 session
- **WHEN** session 存在在途请求、排队/待执行输入、活动 loop 或未收尾子工作
- **THEN** 服务拒绝删除，不隐式取消、停止调度或丢弃输入

#### Scenario: 删除与新输入竞争
- **WHEN** delete 与输入接纳同时到达
- **THEN** 串行边界只允许一个先完成：若输入先接纳则 delete 按忙碌拒绝；若 delete 先将 session 移出可见集合，输入不得重新创建或接纳到被删除 session

#### Scenario: 文件清理中断
- **WHEN** session 已从可见集合移除，但文件清理中断或部分失败
- **THEN** 服务报告删除未完成/存储错误，但 list/open/recover 不得把该 session 作为有效对象复活

#### Scenario: 删除后显式重建同一 ID
- **WHEN** 静止 session 已被移出可见集合，调用方随后显式 create 同一 channel/sessionId
- **THEN** 服务创建新的 session 对象；原句柄、迟到授权或旧清理只能影响旧对象，不能修改或删除新对象

#### Scenario: 已停止 loop 删除
- **WHEN** loop 的未来调度已明确停止且所有轮次及子工作已收尾
- **THEN** 服务允许获准调用方删除，不因 kind 为 loop 而一概拒绝

#### Scenario: 删除与服务关闭竞争
- **WHEN** 已接受删除仍在清除移出可见集合的文件，宿主关闭 server
- **THEN** 关闭等待该受控 I/O 完成后才释放存储卷所有权，旧对象不恢复为有效 session

### Requirement: 恢复不得重建已移除对象

recover SHALL 在任意修尾或写入前确认对象具有有效初始化且未删除。ID 枚举后对象消失或被删除 SHALL 跳过，不建目录、空 Journal 或新 session，不以 panic 中断恢复。检查 SHALL 与原生命周期边界协调；旧对象不得写入同 ID 新对象。其他真实损坏/存储错误不得当作不存在静默忽略。

#### Scenario: 枚举后并发删除
- **WHEN** recover 已取得 A/B 的快照，在恢复 A 时 B 被合法删除
- **THEN** 放行 A 后恢复跳过 B，不重建文件；关闭后再次 cold recover 仍成功

#### Scenario: 未初始化的孤立目录
- **WHEN** 扫描遇到没有有效初始化的目录
- **THEN** 不将它作为 session 修尾、创建或调度

### Requirement: 请求定位前的基础读取检查

response/context SHALL 在按 requestRef 定位前检查当前基础 session read、归属和句柄生命周期。基础 read 被拒绝时，已知、未知或尚未完成的 ref SHALL 得到相同授权拒绝，不泄露请求存在/完成状态。基础 read 通过后，response 的原 request 模型、材料和绑定仍独立授权，模型使用原完整目录 key，不能改用当前部署的同名模型。context 只交付数值预算和身份元数据，核对原输入绑定后沿基础 read 交付，不读取或授权材料正文，也不附带 model/tool；该元数据许可不能用于 response 或预览。未知 ref 保留 404，请求来源拒绝保留 403，权限不可确认保留 503，不聚合无关历史来源。

#### Scenario: 完全撤销基础读取权
- **WHEN** 调用方持有旧句柄但当前所有 read 均被拒绝
- **THEN** response/context 对已知和随机未知 ref 均拒绝，不以 403/404 差异确认存在性

### Requirement: 合法模型正文可持久完成

服务 SHALL 在原模型正文和协议限制内保存和完成响应。模型结果、历史与终态对同一正文的内部重复表示不得造成 `record-too-large`；不得提高 Journal 单批上限或降低既有输出上限替代消除重复。公开 text、顺序 blocks、终态 output 和后续冻结上下文 SHALL 保持同一响应内容。

#### Scenario: 默认协议接受大正文
- **WHEN** 默认协议接受低于其 wire 上限且符合 core 输出限制的 300,000 bytes 正文
- **THEN** 输入完成成功，response、assistant 消息和 output 完整一致，持久批次保持既有上限

#### Scenario: 转义正文与 reasoning
- **WHEN** 合法响应含需要 JSON 转义的正文及交错 reasoning/text blocks
- **THEN** 持久表示保留字节和顺序，不因 text 与 blocks 的重复或 JSON 封装导致合法响应提交失败

#### Scenario: 大正文完成后冷读与下一轮
- **WHEN** 大正文完成后服务冷打开，随后读取旧分支并提交下一轮输入
- **THEN** 原响应、消息和 output 不变，下一轮采用正确历史且不重复采样原请求

#### Scenario: 正文保存后提交中断
- **WHEN** 不可变正文已保存，但关联模型结果或最终消息批次只写入部分字节便中断
- **THEN** 未提交批次不发布，孤立正文不构成成功；恢复沿原已提交检查点执行，已提交模型结果不重新采样

#### Scenario: 正文文件写入失败
- **WHEN** 模型已返回合法响应，关联 Journal 尚未提交，正文文件写入失败、Journal 仍可用且没有优先的停止或到期
- **THEN** 原 attempt 记录不可重试的 storage-failed，原输入或所属 child 以 storage-failed 失败，不将本地存储错误当作网络重试重新采样；Journal 追加本身失败或不明仍沿原存储故障边界停止，不能假确认

### Requirement: 输出正文与传输流各自有界

服务 SHALL 分别约束**语义输出量**与**传输流字节**,二者独立计量,不得用其中一个替代另一个。

语义输出量 SHALL 按解码后的正文、推理与工具参数文本的 UTF-8 字节累计,尺度取自该请求所用模型声明的上下文与输出上限:语义上限为 `min(maxOutputTokens, contextTokens) × 4` bytes,下限 1 MiB、上限 8 MiB。超过语义上限时以 `model-output-too-large` 结束,不自动重试,保留已观测 usage。

传输流字节 SHALL 按传输层实际读取的字节累计(含帧、JSON 封装、usage 与工具增量),上限为 `max(4 MiB, 语义上限 × 8)`,上限 64 MiB,并可由 provider 模型声明覆盖(`streamByteLimit`,只覆盖传输上限)。超过传输上限时以 `model-stream-too-large` 结束,不自动重试,保留已观测 usage。单帧仍受独立的小上限保护,不得因放宽整条流而上不封顶。

#### Scenario: 逐帧网关的长输出
- **WHEN** 模型声明 1M 上下文与 8192 输出上限,网关逐帧推送使传输字节达到语义输出的数十倍
- **THEN** 只要语义正文与传输流分别在各自上限内,该轮正常完成;不因帧开销被判 `model-output-too-large`

#### Scenario: 传输流被灌爆
- **WHEN** 传输字节超过传输上限而语义正文仍在上限内
- **THEN** 以 `model-stream-too-large` 结束并保留已观测 usage,不谎报为语义超限

### Requirement: 恢复扫描固定原对象身份

recover SHALL 固定本次扫描的原session对象；扫描/加载与创建初始化、删除的生命周期顺序 SHALL 协调，授权及执行等待 SHALL 位于扫描边界外。原对象被删除后，本次恢复 SHALL 跳过它，不按原ID恢复同ID新对象，不越过新对象的close。新对象仍可由宿主新的显式resume正常恢复。

#### Scenario: 授权等待期间删除并同ID重建
- **WHEN** recover已固定A/B，在A的execute授权等待期间，旧B被删除，同ID新B接纳输入并在第一次模型请求后被close
- **THEN** 放行A只恢复原快照中的有效对象，新B不新增模型调用且Journal字节不变；新的显式resume后新B可继续原输入

#### Scenario: 扫描等待受控I/O时关闭
- **WHEN** 扫描/冷加载受控I/O尚未结束，宿主关闭server
- **THEN** 关闭等待该I/O收尾后释放卷所有权，旧扫描不得在关闭后重新注册、修尾或派发

#### Scenario: 工具来源装配失败不回显启动参数
- **WHEN** 声明的 MCP 工具来源在**任一**公开错误路径上被标识：连接、握手或列举工具失败，装配时发现来源未连接，或把已连接来源的工具转换为工具定义时失败
- **THEN** 公开 details 只以宿主声明的 `name_prefix` 标识来源，并附一个稳定的失败分类标识；不回显启动命令、命令行参数、环境变量值或子进程输出
- **AND** 原始异常文本留在宿主可自行接入的诊断渠道，不进入公开 details：它的长度与内容不受 SDK 控制，可能包含路径、凭证或宿主本不打算公开的参数
- **AND** 该约束不改变"多个来源要能区分"这一要求——`name_prefix` 就是区分标识；若两个来源共用同一前缀，它们的工具名本已冲突，属声明错误

### Requirement: 同轮打断投递与公开说明

对 `mode=interrupt`，`InputView.delivery` SHALL 从 `pending` 直接迁移到 `included` 或 `discarded`；`pending` 既不代表已写用户消息，也不代表 turn 已停止。`find`、输入列表及输入观察保留原 `requestId/branchId/turnId/historyHead` 的固定范围。pending 时公开目标 `turnId`、`status=accepted`、`progress.phase=pending`，没有 `output`、`cancelRequested=false`；认领后采用原 included 的进度与共享终态。`pending` 计入未结工作，不占 queued 容量（`maxQueuedInputs`），整轮停止的 `queue=preserve` 也不将其晋升。认领前丢弃仍带原 `turnId`、`delivery/status=discarded` 及原原因，无回答。读与交付沿用现有授权，原输入的 `cancelRequested` 不因局部抢占而变为 true。冷开不得将 pending 显示为本地采样中。

生效批 SHALL 在全卷连续的物理消息序列写入下一 `message:<index>` 控制槽，并与失效决定双向校验。公开 `messages` 页和 watch 均从该槽投影 `{index,role:"system",kind:"interrupt",content:"本轮回答采样已被打断。",turnId,requestId}`，其中 requestId 为新输入。后续物理消息占下一序号，分页、重连和观察共用原 index；认领、结算及重试均不再追加。模型历史入口须先统一滤除控制槽，再建立 `sourceMessages` 原消息与 wire 消息的对应；请求构建、摘要、召回及压缩的来源与内容均排除说明。说明先于认领产生的用户消息，丢弃亦保留说明。其正文仅描述控制事实；续采可见的外部新指令只来自 included 用户消息。说明不计业务 step，不作为模型指令或单独的 assistant、工具回执、模型完成事件。被打断 attempt 的 `responseRef` 不作为可读的已接受响应公开。

输入 watch 的模型 delta 除已有授权与 request/attempt 身份门外，SHALL 仅向投递 `status === 'included'` 的输入发布；pending 和 discarded 可观察其投递变化，不接收原轮模型 delta。活动与输入观察沿已有 `commitSeq` 与 request/attempt 身份清除旧预览；续采仍关联同一个活 turn 与原子树。终止本地采样后旧 attempt 不再计入在途活动。`activity.modelCalls` 与用量按真实登记计数，认领和说明均不计采样。已向客户端交付的临时 delta 通过原 partial 清除语义撤下。断线读固定消息页与当前活动快照可重建公开状态，无需重放失效的临时流。

#### Scenario: 客户端在失效与认领之间重连

- **WHEN** 已预览旧 reasoning 的客户端重连，先读固定快照、再读晚于认领的快照与消息页
- **THEN** 首份快照可见 pending、目标轮及单条说明，旧 partial 已清除；后份可见 included 用户消息，说明的 index 恒定。业务正文没有旧 reasoning，原轮仍为唯一主轮

#### Scenario: 局部取消后主轮失败

- **WHEN** 打断已生效，随后主轮在认领前被整轮停止
- **THEN** 可读输入为 discarded，messages 保留一次控制说明，不含该输入的用户消息、失效采样的助手正文或任何伪工具回执

### Requirement: 打断后显式恢复与未知结果

服务 SHALL 只从完整持久事实恢复。冷 `open`、查询、观察、同 ID 重投均不写业务事实、不认领、不发信号、不派发。`recover` 先处理整轮终态、原停止与到期，通用收尾不依赖可运行的旧模型或 `execute` 许可。其余续行动作要求原实现/选择可用，当前主体获准 `execute`，发送或采用前通过原材料当前 `read` 与执行资格复核；授权未知或缺恢复依赖保持 blocked、零出站，恢复入口自身的 `execute` 被拒时不得启动驱动或写 `result-unknown`，仍可在授权恢复后按原检查点裁决；执行中确认撤权按原授权失败收尾。认领与派发通过同一原轮的持久位置串行取得一次资格；并发/重复 recover 与存活驱动不能产生两份认领、消息或新请求。

| 最后完整提交 | 显式 recover 的唯一处置（此前冷开均为零派发） |
|---|---|
| 接纳未生效，只有内存 pending 意图或半条尾批 | 按原日志处理旧轮，零打断认领。若原普通 answer 已可能发出而无可采信结果，依原合同 `result-unknown`。完整记录只含 pending 却缺同批失效决定，或其 turn、branch、attempt 对不上，为 503 `corrupt-session`，不得猜补或派发。 |
| 已生效但未认领，含信号尚未发出、旧驱动未结算 | 从决定补齐旧 attempt 的 `cancelled` 结算、保留计量；同轮唯一认领并继续。冷进程没有旧本地流可等。不得重发旧采样。 |
| 认领批半写／认领已提交但新请求尚未冻结 | 前者回到未认领；后者沿持久的同轮续采位置冻结一次，只读已纳入消息。不得重复纳入或重新选择归属。 |
| 新请求已冻结，零已登记 attempt（可证未发） | 复核原绑定、材料 `read`、`execute` 与期限后，以原 `requestRef` 和冻结 payload 登记首个 attempt 并首次派发。该逻辑名额在冻结时已扣，不重冻、不重复扣额。W-05 若需摘要，沿其既有检查点与额度续作。 |
| 续采 attempt 已登记，无权威结果且无新的失效决定 | 获准 `recover` 后按 `result-unknown` 有限收尾、零重发，不能猜测工具调用。入口 `execute` 被拒时保留该检查点，不写 `result-unknown`。若有新的完整失效批，按已生效未认领或其后的认领检查点继续。 |
| 新响应已存、工具声明未写，或声明／终态已存 | 响应成功批须私存工具候选的原顺序及每项的 provider 调用 ID、名称与参数。声明未写时从已存候选经正常资格校验按原序声明一次，零重采样。已有声明按原调用身份配对，不能重做可能已有外部副作用的调用；已存终态直接返回。 |

原驱动在线时可自行完成合法认领与派发；冷开后的显式恢复只续有检查点可证的工作。已有终态只读，已停止优先于到期，同次尚无决定而到期按 deadline。未认领者随整轮终态 discarded，已认领者随原轮收尾；零重复投递。无主轮在途的旧工作仍受各自既有恢复规则约束。

#### Scenario: 失效已落盘、回执和取消信号均未发出

- **WHEN** 写入打断批后进程退出；重开、读取并同 ID 重投，随后两个调用方同时 recover
- **THEN** 前三次操作均零采样；recover 只结算一个旧 attempt、提交一次认领和一个新冻结请求。已经到期则直接按原期限收尾，两个 recover 均不得发送

#### Scenario: 新请求已冻结、首次派发尚未登记

- **WHEN** 续采冻结已花掉树的最后一个模型名额，零 attempt 时退出，再以有效绑定、当前读权和 execute 恢复
- **THEN** 以原 requestRef 和 payload 首次发送一次，新增冻结数与重复扣额数均为零

#### Scenario: 发送不确定时恢复入口被拒

- **WHEN** 新 attempt 已登记，无权威结果或新失效决定，首次 recover 被拒 execute，随后获准 recover
- **THEN** 首次保留未决检查点且不写 `result-unknown`，获准后才按 `result-unknown` 收尾，两次均零重发

#### Scenario: 新响应已存但工具声明未写

- **WHEN** 成功批已保存两个有序工具候选，尚未写声明时冷开并获准恢复；另一断点中声明与可能的外部派发已存在
- **THEN** 前者零重采样，按原序、原 provider 调用 ID、名称与参数各声明一次，再按原资格配对。后者沿既有调用恢复，可能有副作用且结果未知的调用按原合同配对 `result-unknown`，不重新执行外部写入
