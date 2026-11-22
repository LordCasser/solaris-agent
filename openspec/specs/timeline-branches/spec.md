# Timeline 分支

共同 Schema：`timeline-branches@0.2.0`。

## Purpose
规定 interactive/workflow 在同一 session timeline 内从安全边界分叉、冻结原分支、显式接纳后续执行，以及固定历史、上下文投影、授权、幂等和恢复的共同合同。原生数据结构由各语言实现规格规定。

## Requirements

### Requirement: 不可变历史上的分叉

服务 SHALL 将 rewind 定义为从同一 session 的安全点建立并选中新分支，同时冻结原当前分支。原路径、消息身份、输入终态、调用事实及用量 MUST 保留；所选分支的有效历史包含截点及其祖先，排除截点之后的旧路径。冻结分支只读，沿它继续须再建立新分支，不提供直接重新激活或合并。

#### Scenario: 从 A3 分叉
- **WHEN** 原路径为 A1、A2、A3、A4，调用方从安全点 A3 建立 B 并随后产生 B4
- **THEN** B 的有效历史是 A1、A2、A3、B4，A 的历史仍为 A1、A2、A3、A4；共享前缀保留原身份，A4 不进入 B 的模型上下文或业务进度

#### Scenario: 再次从冻结分支选择安全点
- **WHEN** 当前为 B，调用方选择冻结 A 上仍可访问的安全点
- **THEN** 冻结 B 并创建新的 C，A 保持冻结；不删除 B 的结果，也不复活 A 的原执行

### Requirement: 完整的父子安全边界

服务 SHALL 只公布可由已提交事实重建的安全点：interactive 的空历史或已终结并完成本地收尾的 turn；workflow 已持久保存的初始检查点或下一阶段检查点。workflow 安全点 SHALL 包含父级已处理的子结果引用及同批进度，相关直接请求、调查、工具配对和所属辅助工作均已收尾。局部 end、未校验最终候选、单条消息或时间戳 MUST NOT 单独成为安全点。本增量不引入新的委派或后台执行能力。

#### Scenario: child 已结束但父级尚未采用
- **WHEN** 调查 end 和工具回执已经保存，父流程尚未保存处理结果后的检查点
- **THEN** 该位置不出现在安全点列表；原先已存在的安全点仍可查询

#### Scenario: 调查包含已闭合的工具失败
- **WHEN** 调查中的某个工具失败或结果 unknown 已配对并完成本地收尾，调查仍按既有合同通过有效 end 完成，父级处理候选后保存下一检查点和进度
- **THEN** 该完整提交可成为安全点；安全不要求每个工具成功，不因此新增调查失败后继续父流程的执行分支

#### Scenario: 候选或工具配对尚不完整
- **WHEN** 只有最终 candidate，或工具已有执行/证据但尚无完整配对和本地收尾
- **THEN** 不发布该位置为安全点，不把未完成工作复制到新分支

### Requirement: 当前分支收尾后切换

服务 SHALL 在同一个串行提交边界核对当前分支没有未终结输入、排队输入、在途调用、父流程回调或待提交辅助工作，并比较调用方提供的当前分支及 head。忙时 SHALL 拒绝 rewind；rewind 不隐式取消、等待自动恢复或派发工具。blocked、连接关闭和查询不等于业务收尾。

#### Scenario: 有排队输入或正在收尾的调用
- **WHEN** 目标历史点合法，但当前分支仍有 queued 输入、活动调查或取消后的本地收尾
- **THEN** 返回 rewind-busy，不创建分支；调用方可通过原取消和查询入口完成收尾后重新请求

#### Scenario: 新输入与 rewind 竞争
- **WHEN** 两者都检查了同一空闲分支，随后竞争提交
- **THEN** 新输入先提交则 rewind 被拒绝；rewind 先提交则绑定旧 branchId 的新输入被拒绝，不转移到新分支

### Requirement: 分叉的持久原子性与幂等

服务 SHALL 在一次持久提交内完成原分支冻结、新分支起点、当前标记及 rewind 回执，提交确认后才发布 surface。operationId 在 session 内唯一并绑定 pointId 与 expectedHead；相同 ID 和相同参数 SHALL 在当前授权成立时返回原回执，不再次切换，相同 ID 不同参数 SHALL 冲突。两个不同操作竞争同一 expectedHead，至多一个成功。

operationId SHALL 与 requestId 使用相同的身份格式：1–128 个 ASCII 字符，首字符为字母或数字，后续允许字母、数字、`_`、`.`、`:`、`-`，即 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`；非法值 SHALL 在控制入口返回 `invalid-request-id`/400，且不追加事实、不发布新分支或回执。内部回执键前缀不得缩短该范围。该格式只约束身份编码，客户端仍不得从其内容推断路径。

#### Scenario: 操作身份边界与冷重试
- **WHEN** 调用方用合法的 128 字符 operationId 完成 rewind 后冷重开，以原 ID 和相同 pointId/expectedHead 重试，或以 129 字符、空串或不符合字符格式的新 ID 操作
- **THEN** 原 ID 在当前 rewind/read 权成立后返回原回执，不再次切换；非法 ID 返回 invalid-request-id/400 且零事实发布

#### Scenario: 回执丢失后当前分支已经推进
- **WHEN** 创建 B 的完整提交已保存，B 已推进或已切到 C，调用方重试原 operationId 和参数
- **THEN** 返回原 B 的回执，不新建分支、不回退 B 的 head、不切走 C；回执表示原提交结果而非此刻 current

#### Scenario: 写入中断
- **WHEN** rewind 写入在完整批次之前失败，或完整批次保存后进程在返回前退出
- **THEN** 前者不发布切换，重开按原尾部修复规则保留旧状态；后者重开得到同一新分支和原回执，不出现部分冻结或部分切换

### Requirement: 分支准备与执行接纳分离

rewind SHALL 只准备分支，不创建活动模型请求或复活输入。interactive SHALL 通过显式新输入创建新 turn；workflow SHALL 通过显式续行接纳创建新 submission，固定引用目标点的原输入、已解析值和 checkpoint/progress，不重新调用 initial 或重新解析原业务正文。续行接纳 SHALL 经统一投递层登记（target 为已选中新分支的 next-turn 并唤醒执行，与 followUp 同机制），投递定位以 rewind 回执的分支与 head 为依据；不存在绕过投递层直接写入新分支历史的接纳路径。新分支不继承旧队列、截点之后的候选或活动调用。

#### Scenario: 切换后仅查询或 resume
- **WHEN** 新分支尚未接纳任何输入，调用方查询、重连、重试 rewind 或调用原 session.resume
- **THEN** 分支仍等待输入，不启动 advance、模型或工具

#### Scenario: workflow 显式续行
- **WHEN** workflow 新分支从已提交阶段建立，调用方使用全新的 requestId 接纳续行
- **THEN** 新 submission 从该 checkpoint 推进，已采用结论按原事实继承；原 submission 终态不变，新的调用具有新的身份

#### Scenario: 续行接纳后进程退出
- **WHEN** 新 submission 的接纳已经保存而执行尚未完成，服务重启后宿主显式 resume
- **THEN** 恢复该新 submission 的原检查点、期限和剩余额度，不再占一次输入名额、不执行旧分支

### Requirement: 身份与实际消耗不回退

requestId SHALL 在整个 session 内去重，原输入的查询、重复提交及终态保持原身份和分支。新续行使用新的 submission/turn/请求/调用身份及自己的接纳时间、期限和有限预算；同一新执行恢复时不得刷新。真实 attempt、usage 和旧额度记录 MUST 保留，不因分叉减少累计用量，不将共享历史计为再次调用。

#### Scenario: 在新分支重试旧 requestId
- **WHEN** 调用方在 B 提交已属于 A 的 requestId
- **THEN** 在当前读取权成立时返回 A 的原记录，不占 B 的名额、不在 B 执行，也不改变 A 的期限或终态

#### Scenario: 从已过期的原流程建立新续行
- **WHEN** 原 submission 已过期并收尾，调用方从其合法历史点建立分支并显式接纳新 requestId
- **THEN** 新执行按新接纳时刻计算有限期限与预算，原过期状态、调用计数和已知 usage 保留

### Requirement: 当前分支的会话摘要

interactive/workflow 的会话摘要 SHALL 返回 `branch` 与布尔 `active`：已有已提交 current 时，`branch` 为真实 `{branchId,head}`；尚未首次接纳且未创建 timeline/current 时为 null，不因读取而创建占位分支。`status` 与 `active` SHALL 只从该分支自己接纳的输入及其主 turn 派生，不把继承前缀的输入或终态当作新分支的执行结果。没有本分支输入时 SHALL 返回 `status:open`、`active:false`；本分支存在排队、已接纳且未终结的输入，或 running/blocked 的主 turn 时，`active` SHALL 为 true，全部终结后为 false。摘要读取不接纳、恢复或推进执行，不持久保存另一份 branch/status/active 状态。generation/loop 的既有摘要保持原形状。

#### Scenario: 空新分支读取摘要
- **WHEN** A 已完成，调用方从 A 的安全点建立 B，但 B 尚未接纳新输入
- **THEN** 摘要返回 B 的 branch/head、open 与 active:false，A 的原 Submission 仍返回原终态

#### Scenario: 业务终态已提交但本地驱动仍在收尾
- **WHEN** 取消已保存本分支终态，原工具回调尚未完成本地收尾
- **THEN** 摘要的 active 为 false；rewind 继续按开放工作与本地收尾判据拒绝，调用方可沿原 whenIdle 等待停稳

### Requirement: 路径固定的读取与来源授权

历史、工具事实、材料和程序状态 SHALL 按所选分支的可达事实闭包读取，固定分支、逻辑 head 及物理提交上界。继承引用不改变原调查、submission、turn 或 callRef 的归属，不使未继承的兄弟分支事实可用。读取与执行 SHALL 重新检查当前权限及该闭包必需来源，不能使用整文件来源集合替代分支范围，也不能遗漏共享前缀。

rewind SHALL 在当前操作权之外，复核目标 point 固定历史的 read 与原产出资源读取权；interactive 使用目标主 conversation，workflow 使用目标 checkpoint 已采用调查的原历史闭包。操作不得把当前 head 的较晚来源混入目标授权。相同 operationId 的原回执重试也 SHALL 复核该目标当前读取权；授权后在最终提交边界重新核对幂等记录、完整 expectedHead 及开放工作，不能用授权前的 current 覆盖回调期间已提交的结果。

`read_artifact` SHALL 在读取证据字节前确认引用由所选路径、目标 conversation 的实际调用拥有；作为唯一跨对话例外，若该引用为 `p1.<64位小写十六进制>` 且已在同一 session、同一分支路径、同一输入归属树内经 [conversation-delegation](../conversation-delegation/spec.md) 的显式 `send(artifactRef)` 提交并由该目标 conversation 消费，则目标 conversation 可按其受信绑定的真实原生产者寻址该引用。未消费（`pending` 或 `discarded`）的交接、裸 64 位旧引用、以及跨输入归属树或兄弟分支的引用均不在该例外范围内，统一按不可寻址返回 `artifact-not-found` 且零授权问询。对可寻址引用，先以原读取参数进行 `read_artifact` 操作读取授权，再以原产出工具的 prepared 参数复核该具体材料的读取权；两项均只携带该产出的声明来源。操作授权不能被产出工具授权替换，产出工具授权也不能被系统工具的空来源替代。操作授权拒绝或不明时不得读取证据；通过后，仅可为构造资源授权解开既有 prepared 参数快照，不向模型交付该快照。产出资源授权拒绝或不明时不读取证据结果正文、不交付请求切片，沿用原拒绝或 blocked 语义；不因共享文件里存在引用而取得兄弟分支材料。

#### Scenario: 兄弟分支包含已撤权材料
- **WHEN** 只有 A3 之后的 A4 依赖已失权材料，B 在 A3 分叉且不依赖该材料
- **THEN** 不因 A4 留在同一 session 中而阻塞 B；若失权材料属于共享前缀的必需来源，则拒绝交付或阻塞执行，不删去该来源后继续

#### Scenario: 跨分支工具证明
- **WHEN** B 的父流程尝试使用 A4 的工具成功事实满足当前阶段
- **THEN** 拒绝该引用；安全点明确继承的较早事实可按原身份只读访问，不能伪装成 B 的新工具调用

#### Scenario: 仅消费后的同树同分支交接可读
- **WHEN** 子对话在同一分支、同一输入归属树内通过 `send(artifactRef)` 提交交接给父轮；在父轮消费前、跨分支 rewind 至交接前安全点后、以及在原分支完成消费后分别尝试 `read_artifact`
- **THEN** 消费前与跨分支/分叉后均返回 `artifact-not-found` 且零宿主问询；仅在原分支完成消费后可进入两道 `read` 门并按真实原生产者续读

### Requirement: 提交历史与模型上下文分开投影

服务 SHALL 从固定分支路径及目标 conversation 的历史引用构造模型上下文。压缩 MUST NOT 删除原消息、修改提交前驱或将摘要作为被替换历史的新前驱。只在该请求的上下文投影中替换合法原始范围；同一原消息可在不同冻结请求中以原文或摘要来源出现，不能由全局可见性标志决定。公开历史、工具事实、程序状态及安全点仍按原路径和固定记录解释。

已纳入消息、固定材料及运行时说明按原准备合同进入上下文；工具完整证据、attempt/usage、checkpoint、控制记录及摘要请求的私有消息 MUST NOT 仅因同在一个 timeline 就直接成为业务对话消息。摘要候选只有经采用才能形成替换块；历史输入保留块与运行时反馈不得冒充新的外部接纳。

#### Scenario: 中间消息被摘要替换
- **WHEN** 固定路径上的原消息为 m1、m2、m3、m4、m5，合法摘要覆盖 m2 至 m3
- **THEN** 本次模型上下文使用 m1、该摘要替换块、m4、m5；原提交前驱和消息身份不变，公开历史仍保留原消息，从该范围内合法安全点分叉仍能重建原始前缀

#### Scenario: 路径经过不产生模型消息的提交
- **WHEN** 两组消息之间有保存工具证据、usage 或父级状态的完整提交，旁边还有摘要辅助请求的私有历史
- **THEN** 这些完整提交仍保留在路径关系中，模型上下文只提取目标 conversation 所引用的内容；允许从已校验的固定版本直接定位，不因过滤非消息记录而断链，也不混入辅助请求的 prompt

### Requirement: 索引读取等价于固定历史版本

服务 MAY 使用由持久记录派生的索引直接定位历史、范围和上下文，无需每次逐节点重放完整分支。索引结果 SHALL 与所选分支、head、conversation 及完整状态版本的原始路径语义一致，不能以消息数量、共享消息内容或当前索引代替冻结身份。共享历史上的新追加、摘要采用及分叉 MUST NOT 改变旧请求、安全点或分页快照。

索引 SHALL 只发布完整持久提交所对应的状态，并能从原日志重建；缺失原始前驱、消息或来源仍按损坏处理，不因存在派生索引而忽略。直接读取摘要及未压缩尾部时，覆盖范围内必须保留的输入原文、说明归属和全部必需来源/具体资源的当前授权仍 SHALL 按原合同处理。保存的来源定位不能替代本次授权。

#### Scenario: 共享前缀后在新分支追加
- **WHEN** B 共享 A3 的历史版本，A 已有 A4，B 随后追加 B4，旧请求及游标仍引用 A3 或 A4
- **THEN** B 只见继承前缀与 B4，旧读取仍返回各自原内容；不得通过修改共享末块或复用较长范围的聚合结果泄漏 A4/B4

#### Scenario: 消息相同但摘要采用状态不同
- **WHEN** 两个完整状态引用同一组原始消息，其中一个尚未采用 S1，另一个已采用 S1 或新增停止说明
- **THEN** 各请求按各自冻结状态形成上下文，不因消息索引相同而共用最新摘要、说明或父检查点

#### Scenario: 压缩范围内仍有必要输入和资源权限
- **WHEN** 服务跳过被摘要替代的 assistant/tool 原文，但范围内包含必须保留的用户输入及工具资源，其中某项当前读取权已撤销
- **THEN** 用户原文不能因快速读取丢失；具体资源仍按原依据重新授权，拒绝或阻塞越权交付，不能仅检查摘要引文、来源 ID 或旧 allow 结果

#### Scenario: 候选索引与持久提交失败
- **WHEN** 新历史索引已在内存中准备好，但对应批次未完整写入
- **THEN** 不将候选内容暴露给当前 surface、请求或分页；重开后从已完整保存的日志恢复相同逻辑历史

#### Scenario: 丢弃索引后重开
- **WHEN** session 关闭，进程内索引全部丢弃，随后按同一完整日志重新打开
- **THEN** 旧请求、历史分页、safe point 和分支引用得到相同内容与来源范围；原始链损坏仍被拒绝，不能重建为空历史继续

### Requirement: 压缩范围使用原始历史身份

压缩 SHALL 固定源路径、目标 conversation、原始消息范围及摘要来源，范围内工具调用与全部配对回执必须闭合。范围与停止说明的位置 SHALL 依附原始消息或其间隙，不依赖提交序号、渲染后的消息数量或数组下标。摘要可引用的工具事实和附件 SHALL 由该范围内的真实调用归属确定，不能从全文件调用顺序截取。

本增量 SHALL 保留现有滚动压缩最老合法闭合区间的范围。一次冻结请求只采用一个生效摘要；后续压缩覆盖同一起点至更晚的原始边界，之前摘要只提供来源和摘要输入，不作为另一个重叠替换块输出。被覆盖的外部已接纳输入原文及来源 SHALL 按原身份、原顺序保留一次。固定约束、end 完成义务、当前输入及原合同要求保留的近期内容不因压缩消失。

#### Scenario: 连续压缩不叠加旧摘要
- **WHEN** S1 覆盖原始 m2 至 m3，随后 S2 使用 S1 投影和新增原文扩展为覆盖 m2 至 m5
- **THEN** 新请求只用 S2 替换原始 m2 至 m5，不另输出 S1 或已替换原文；必须保留的历史输入原文从原记录重建一次；冻结使用 S1 的旧请求仍还原其原 payload

#### Scenario: 一个摘要块产生多条上下文消息
- **WHEN** 摘要块包含摘要及多条带来源的历史输入原文，使渲染后的条目数与原始条目数不同
- **THEN** 后续范围、工具配对和停止说明仍定位原始消息身份及间隙，不以渲染后的下标选错范围或漏掉尾部

#### Scenario: 工具批次跨越拟压缩边界
- **WHEN** 拟选范围只含工具调用而缺少某个配对回执，或仅含回执而调用在范围外
- **THEN** 不采用该范围；沿原选择规则寻找闭合边界，无合法范围则按既有预算合同处理，不生成残缺的工具历史

#### Scenario: 停止说明位于摘要边缘
- **WHEN** 说明分别锚定在首条被替换消息之前、范围内部、最后一条被替换消息之后或固定历史末尾
- **THEN** 前两者按原语义进入摘要的历史材料；后两者留在范围外并在原间隙呈现一次，不能随摘要块长短漂移到另一 turn

#### Scenario: 兄弟分支的工具回执在文件中更早出现
- **WHEN** A4 与 B4 的调用在同一文件且属于同一主 conversation，但摘要固定在 B 的历史范围
- **THEN** 摘要来源、可引用事实及附件只由 B 路径范围内的原调用身份确定，不能因 A4 回执更早写入而取得它

### Requirement: 冻结请求与压缩不跟随 current

已准备的模型 payload SHALL 永久绑定原分支路径、历史边界、材料及摘要引用。继承的摘要 SHALL 在截点当时已经采用，且其完整源区间及来源都属于所选路径；原始历史保留。分叉本身不采样摘要，不自动复用截点之后生成的摘要；未来压缩仍使用原上下文预算与阻塞压缩合同。

阻塞压缩采用摘要 SHALL 与新的替换请求及相应状态在同一持久提交生效，不能修改旧请求的冻结 payload。历史消息边界可以早于采用提交，替换请求的冻结状态必须包括该采用。空闲手动压缩 SHALL 在同一批次提交 `adoptedOp` 标记的采用与该操作的 adopted 回执，无 replacement，不移动 head、不生成安全点。分支可见性 SHALL 沿安全点及其后继的创建分支链判定。候选保存但采用未提交时不改变业务上下文；采用完成后恢复同一引用。冻结请求必需的前驱、原消息或摘要来源缺失或不属于其固定范围时 SHALL 拒绝还原与派发，不能跳过、借用兄弟记录或静默替换 payload。

#### Scenario: 摘要跨过分叉点
- **WHEN** A 的摘要覆盖 A2 至 A4，而 B 从 A3 分叉
- **THEN** B 不采用该摘要，也不截取摘要文字冒充前半段；使用截点当时已采用的合法摘要或保留原文，需要压缩时重新按既有机制处理，A 的冻结请求仍可还原原 payload

#### Scenario: 相同消息数量对应不同分支
- **WHEN** A 和 B 的历史数量相同但后缀不同
- **THEN** 请求与摘要按路径身份区分，不凭 count 或 conversationId 复用另一条分支的后缀

#### Scenario: 较晚摘要只总结较早原文
- **WHEN** A3 之后才生成或采用摘要，源区间虽仅为 A1 至 A3，B 从 A3 分叉
- **THEN** 该摘要不属于截点状态，不自动继承；B 从原文或截点已采用的合法摘要开始

#### Scenario: 分叉继承截点已采用的摘要
- **WHEN** 安全点 C 已包含 S1 的完整采用，S1 的源范围属于 C 的历史，B 从 C 分叉
- **THEN** B 可继承 S1，未来采用 S2 不影响 C、旧请求或 S1 的原始范围；S1 不是新的分支前驱

#### Scenario: 摘要采用提交中断
- **WHEN** 摘要候选已保存，但采用批次未完整写入，或完整写入后回执丢失
- **THEN** 前者恢复后仍使用原投影并按原恢复合同处理候选；后者还原同一摘要引用及同批的替换请求或手动操作回执，不半采用、不重复插入摘要

#### Scenario: 摘要存在但原始链已损坏
- **WHEN** 冻结请求需要的原始前驱或消息缺失，即使摘要文本仍然存在
- **THEN** 按持久数据损坏拒绝读取或执行，不声称可以完整重建，不让摘要掩盖断链或丢失的来源

#### Scenario: 手动采用前后的两个安全点
- **WHEN** 分支在 P2 收尾，随后空闲手动采用，再完成一轮形成 P_next
- **THEN** 从 P2 直接分叉的创建链不含手动采用；从 P_next 分叉继承该采用，两个分支均保留原始消息

### Requirement: 冻结分支拒绝迟到提交

每次异步结果采用 SHALL 核对原执行的分支、输入/turn 和调用资格。失效的模型、工具、摘要或父流程回调 MUST NOT 修改冻结分支，也不得借当前分支标记写入新分支。资格核对不替代切换前的本地收尾。

#### Scenario: 旧回调在切换后返回
- **WHEN** 一个已失效的旧调用在 B 选中后尝试提交 A 的结果
- **THEN** 拒绝该业务提交，A 的终态与 B 的历史、进度均保持不变，不把该返回值标成新执行成功

### Requirement: 共同控制与读取字段

三语言 SHALL 在既有 `/channels/{channel}/sessions/{sessionId}` 下提供以下协议；SDK 通过同一 core 实现相同语义。branchId、head、pointId、operationId 为不透明字符串，commitSeq/untilCommit 为原物理提交序号，客户端不得从编号推断路径。

| 入口 | 请求与响应 |
|---|---|
| `GET /safe-points` | 可选 branchId、limit、cursor；默认原子捕获当前分支，按固定路径顺序分页。响应 `{items, branch:{branchId,head}, untilCommit, cursor?}`；item 为 `{pointId,branchId,commitSeq,kind,requestId?}`，item.branchId 保留安全点原所属分支，page.branch 表示查询分支；kind 为 `interactive-start`、`interactive-turn`、`workflow-start`、`workflow-checkpoint` |
| `POST /rewinds` | 请求 `{operationId,pointId,expectedHead:{branchId,head}}`；响应 `{operationId,pointId,from:{branchId,head},branch:{branchId,head},commitSeq}`；首次成功 201，同参重试 200 |
| `POST /inputs` | interactive 与 workflow 的新接纳均须 branchId；interactive 或初始 workflow 使用既有 content 形式，workflow 分叉后的续行使用 `{requestId,branchId,continuation:true}`，不得同时带 content/mode；原 requestId 重试优先找回原输入 |
| `POST /cancellations` | interactive/workflow 增加必需 branchId，interactive 保留可选精确 turnId；当前取消权成立且精确 turn 已终结时返回原回执，包括冻结分支；其他请求在提交时目标不是 current 则返回 409 stale-branch，不转向取消新分支。generation/loop 沿用原入口 |
| `GET session` | interactive/workflow 增加 `branch:{branchId,head}`；所有 kind 的 capabilities 增加布尔 rewind，interactive/workflow 为 true、generation/loop 为 false。尚未接纳的新分支 active=false，不把祖先输入终态显示成该分支的新结果 |
| 输入列表、单项输入和观察流 | 输入增加其原 branchId，列表仍保留所有分支接纳；原 ID 及观察流绑定原输入；interactive InputView 增加其固定字符串 historyHead，观察流使用同一 `event.input.historyHead`，用于配套读取该输入边界的历史，不跟随新 turn 或 current |
| `GET /messages` | 增加可选 branchId、head；响应在原字段之外返回 branchId、head。缺省时一次性捕获 current；游标固定分支/head/untilCommit，显式参数与游标矛盾时报 invalid-cursor |

安全点和消息列表 SHALL 沿用既有有界列表规则（默认 50，范围 1–200），每页重新授权；不返回内部 checkpoint 或 child 正文。显式 head 必须属于指定分支的有效路径，untilCommit 不得早于该 head 的提交或该分支的创建提交，cursor 不得跨 session 或分支使用；head 缺省而给定合法旧 untilCommit 时，选该分支在该物理上界以内的路径前缀。新控制和读取操作不得隐式 resume。

服务 SHALL 对状态竞争返回 409（`stale-branch`、`rewind-busy`、`rewind-id-conflict`），对不存在或不属于本 session 的安全点返回 404 `rewind-point-not-found`，对不支持的 channel 返回 400 `unsupported-capability`。无效参数沿用 400，当前授权拒绝沿用 403，依赖/存储不可用沿用既有 503 语义；不以错误回退为普通输入。新的 rewind 操作使用独立的授权 action `rewind`，按目标路径的来源范围检查该操作及 `read` 权限，并以原 prepared 参数检查具体工具资源读取权；不把截点之后或兄弟分支的来源混入目标范围。它不授予工具执行权限，后续新输入仍按原接纳授权执行。

#### Scenario: 两个操作使用同一旧 head
- **WHEN** 两个不同 operationId 都请求从 current A/head=A4 分叉，第一项已经提交
- **THEN** 第二项返回 409 stale-branch，不创建第二个当前分支；原操作的同参重试仍可按幂等规则返回 200

#### Scenario: 新旧分支暂时共享同一个 head
- **WHEN** A 的 head 为 A3，第一次 rewind 从 A3 创建空 B，B 的 head 仍为 A3，第二个不同操作携带旧 `{branchId:A,head:A3}`
- **THEN** 因 branchId 已变化而返回 stale-branch，不能仅比较 head 后允许第二次切换

#### Scenario: 翻页期间发生切换
- **WHEN** 第一页绑定 A 的 head，读取第二页前 current 已变为 B
- **THEN** 第二页仍属于原 A 快照，不混入 B；调用方要查看 B 时重新取得分支快照，不合并两个分支的 surface

#### Scenario: 续行格式或 channel 不适用
- **WHEN** 对 interactive 使用 continuation、对分叉 workflow 提交新 content，或对 generation/loop 请求 rewind
- **THEN** 明确拒绝，不隐式新建输入、恢复旧执行或改变调度状态

#### Scenario: 旧分支取消等待期间发生切换
- **WHEN** 取消 A 的请求尚在等待授权，A 已收尾并切换到 B，B 随后接纳新输入
- **THEN** 未指定精确已终结 turn 的原取消在提交时返回 409 stale-branch，不停止 B，也不修改 A 的终态

#### Scenario: 冻结分支精确取消回执丢失
- **WHEN** interactive 的 A/turnId 已终结，current 已切换到 B，调用方重试该确切 turn 的取消
- **THEN** 当前取消权成立时返回 A 该 turn 的原回执，不修改日志或停止 B；turnId 与 branchId 不匹配则拒绝，不按 current 重新解释

### Requirement: 分支操作不撤销外部效果

服务 SHALL 保留工具副作用与本地历史选择的区别。rewind 不承诺撤销远端动作、文件变化、模型消耗或未知结果；新分支主动发起的工具调用是新的业务动作，既有不安全动作恢复规则继续成立。

#### Scenario: 旧分支已经执行外部动作
- **WHEN** A4 已执行工具而调用方从 A3 建立 B
- **THEN** A4 的事实和费用仍可追溯，服务不自动补偿或重发该动作，不把 B 的选中解释成外部状态已经回滚

### Requirement: 召回范围属于声明调用的冻结请求

召回 SHALL 绑定本次 ToolCall 对应 answer 的 session 实例、分支、目标 conversation、固定 history head/提交上界及该 answer 实际使用的单一已采用压缩。replacement 使用其同批提交的采用关系及源请求冻结的真实历史端点，其他 answer 使用其准备版本。候选仅含该范围内已被替换的公开 assistant 正文和已配对的 tool 模型可见回执。语料按完整工具交换核对闭合性，跳过已经逐字保留的输入、系统指令、私有 reasoning、参数、技能正文、合成副本和未配对项；原业务回执所引用的附件按附件合同单独读取。查找、评分、邻居选择、命中数量和按 ref 读取均不得利用其它路径材料。

系统给出的精读引用 SHALL 在同一分支同一已采用范围内跨新请求及冷开保持稳定。发生新的滚动采用、分支切换、其他 session 或对话时，旧范围精读引用报 `recall-not-found`，新请求可以重新按问题定位。摘要中的普通 ID 只有在当前范围内可唯一归到可读正文时才能作为别名。不可达、不能唯一定位或无适用正文的合法 ref 均使用同一不可寻址结果。新记录必需关系损坏为 `corrupt-session`，旧记录缺少可选定位且无法证明材料来源时按 `authorization-unavailable` 收束。

#### Scenario: fork 与采用提交先后不同
- **WHEN** A 的压缩覆盖共同祖先而实际采用在分叉以后，B 请求同一段历史；另有 child 使用父对话的 ref
- **THEN** B 的请求不能借用后来在 A 采用的摘要或 ref，child 不能读取父材料；在分叉截点已经采用的范围可由 B 在其自己的 scope 重新发现

#### Scenario: 两次滚动采用之间冷开
- **WHEN** 已保存 S1 的调用且后续 S2 覆盖更大范围，进程重开读取旧配对回执，同时新请求试用 S1 精读游标
- **THEN** 原回执仍可按原冻结来源重建并依当前授权读取；新请求拒绝旧游标，按问题搜索才返回 S2 的坐标

### Requirement: 检索、合成、再交付均复核原材料

SDK SHALL 在检索所需材料或其派生统计参与可观察决策前，核实 session read、材料来源和原具体资源当前读取权。精读仅展开本条及其必要来源。assistant 正文展开产生它的冻结请求的来源与所消费历史，tool 回执还原原调用的 prepared 参数和冻结 sources，并递归展开对应的附件读取或委派材料。已遮蔽的用户输入若已由主请求保留，不得作为另一个召回项。历史检索和元数据查找均不得凭命中率、摘要文本、旧 allow 或内容哈希授权。已知拒绝返回 `forbidden`，当前无法判定按 `authorization-unavailable` 阻塞，不返回局部结果。

成功回执 SHALL 带可从同一固定提交还原本次实际使用材料的私有定位。查询结果须覆盖影响匹配和排序的语料；若做合成，还须覆盖所有送入辅助请求的材料，包括未列为引文的候选。所有可能再交付正文的路径（模型出站、历史、工具值、ask/observe/send 转交、冷开）须重建原来源并复核当前权限。仅凭来源标签不得把技能正文自动补进辅助请求。后续摘要输入及召回候选 SHALL 按可信系统调用身份剔除 recall 的声明项和回执，原日志、范围端点和同批业务交换继续可验证。冻结请求材料的过滤规则随该请求版本重建。

#### Scenario: 合成看过未引用的工具及技能材料
- **WHEN** 辅助模型看过 A、B、C，答案只引用 A、B，随后 C 的原工具或技能读取权被撤销
- **THEN** 对外读取、再次派发及经子对话转交该回答均拒绝或阻塞，不返回答案、摘录或命中统计；旧使用量仍按其独立授权合同可读

#### Scenario: 召回与普通工具在同一批
- **WHEN** 一条 assistant 决策同时声明系统 recall 和普通工具，两个回执都已提交，后续滚动压缩覆盖整个闭合交换
- **THEN** 后续摘要和候选不重新引入召回页，普通调用和回执仍配对、顺序可核，原提交仍能复原，历史宿主同名工具不会被误删

### Requirement: 同轮打断的分支路径与安全点

服务 SHALL 将打断输入、失效决定、说明位置和续采认领绑定在接纳时的当前分支、同一主 conversation 与精确 turn。`pending`、旧 attempt 的有限收尾、认领与新冻结请求均处在活动轮内，不产生安全点。新 `rewind` SHALL 在授权回调后、创建安全点前最终复核原轮的未结工作及后代。此时仍有 pending、收尾、认领、续采或未结后代时，返回 409 `rewind-busy`，不生成安全点，不自动丢弃、迁移或认领输入。`whenIdle` 仍等待本地驱动与收尾，沿用既有 blocked 检查点的等待语义；`rebind` 和 F 波 `compact` 对开放工作分别返回 `session-busy` 和 `compaction-busy`。

打断说明 SHALL 绑定原路径和生效批分配的全卷连续物理消息位置，可在受权的公开历史和固定游标中读取；后来的用户消息、摘要或新分支不得重新编号或挪动它。从该轮以前的安全点分叉，新的历史排除本轮打断与后缀；从本轮完全收尾的安全点分叉，可读取该截点路径上的已提交说明和已纳入消息。两种情况均不继承运行中的 pending、队列、失效信号或续采义务。物理 session 用量保留，冻结分支上的原输入仍可经当前 `read` 以原 ID 读取或幂等重提。

#### Scenario: 冷开 pending 后请求分叉

- **WHEN** 失效批已提交，重开后未 recover 就从更早的合法安全点请求 rewind
- **THEN** 返回 `rewind-busy`，输入仍为 pending、没有用户消息且零模型派发；该打断的提交点也不会作为新安全点列出

#### Scenario: 从打断轮前后两个安全点分叉

- **WHEN** T 成功认领并完全收尾后，分别从 T 之前及 T 结束的安全点建立分支
- **THEN** 第一条路径排除 T 的说明与用户消息，第二条保留各一次；两条路径均无待认领输入和重发的 attempt；原固定游标、旧请求 payload 和物理用量各保留其原范围
