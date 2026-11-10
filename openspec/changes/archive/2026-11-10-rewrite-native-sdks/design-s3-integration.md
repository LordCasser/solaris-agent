# S3 时间线接线与分支读取（2026-11-04）

本轮实施依据为根 [timeline-branches](../../../specs/timeline-branches/spec.md) 及 [三层控制裁决](design-async-boundaries.md)。基线提交 `6e0387c`。本文收口此前 F9-3 的实现候选；分支语义沿用根合同，并修正消息整数游标与固定快照要求之间的冲突。其余接口为语言内部协作约定。

## 历史版本与提交所有者

`Journal.records` 保留全 session 最新事实，用于持久幂等、累计实际消耗和物理消息身份。storage 另从已提交批次派生历史版本索引，提供 `snapshot(seqs, untilSeq)`：按物理提交顺序，只对选中 seq 且不晚于上界的 changes 做 upsert，返回每 id 在该范围最后一次写入的独立 JSON 值。未指定集合表示全路径，空集合表示空快照。索引不含分支概念，写成功后才发布，并由冷日志重建；JSONL version 仍为 1。快照映射的迭代次序不是业务接纳顺序；需要选最新输入或推进 FIFO 时保留 journal 的原物理插入序并以 snapshot 的键筛选，不按 Rust BTreeMap 的字典序推断。消息顺序直接使用已保存物理 index。

这取代 design-f9 §七之四的“latest records + origins”候选：A3 的 workflow 记录被 A4 覆盖后，仅过滤最后 origin 会丢失 A3 版本。每个 id 的历史版本必须保留。不新增业务数据库、第二消息持久副本或全局可见性标志。

session 负责给 interactive/workflow 的每个业务追加批补一个 node，parent 为当前 head、seq 为同批物理序号，并同批推进 branch/current。模型请求、attempt、工具、child、摘要等辅助批也属于该路径，不能仅为终态建 node 而丢失中间版本。generation/loop 不建 timeline。rewind 是已有控制批，保持冻结/新 branch/current/receipt 的一次提交，不另造业务 node，也不隐式执行。

## node 与 point 分开

node 记录提交，point 标记可分叉边界。interactive 创建主 conversation 的根批可发布 interactive-start；主 turn 终态批只有在该批之后不存在开放 turn、queued 输入、未配对调用、child 或待消费材料时才发布 interactive-turn。保留既有物理批：TS 将成功终态和下一输入启动放同批时只推进 node，不发布中间安全点，不为逐轮发点拆批。

workflow 第一份已解析 initial checkpoint 对应 workflow-start；显式 `save` 产生的 checkpoint 在父级已采用子结果、相关调用与辅助工作收尾后可发布 workflow-checkpoint。`finish` 保存终态并推进 node，本轮不把完成结果冒充新 save，也不新增 point kind。安全点资格由当时提交固定，后来的运行忙态不抹去已提交安全点；查询可列出旧点，rewind 则继续用共同忙时判据核对当前执行和本地收尾。blocked、关闭与读取都不算业务完成。现有 query 把全部点随当前 busy 暂时隐藏的行为须在 safe-points 读取接线项修正，不能将它作为持久点资格的定义。

## 分支快照与物理身份

session 根据 records.timeline 的祖先链取准确 seq 集合，再调用物理 snapshot。连续 seq 窗口不是成员判据。祖先 node 覆盖所有业务/辅助提交，不再用“终结 turn 的 seq”替代每条物理版本的归属。

全 session 物理消息下标只递增；从 A3 建 B 后的新消息使用当前物理末尾，不能覆盖 A4 或重编号。分支视图允许过滤后下标稀疏，物理缺失仍由完整日志校验，不把兄弟分支造成的视图间隙当损坏。模型上下文与公开历史消费同一所选路径；原冻结请求仍使用原已保存 payload。

压缩的 `from/to` 保持物理消息下标半开区间，`fromMessage/toMessage` 继续命名真实物理记录；筛选分支后不能拿数组位置拼物理引用。选段算法可以在可见数组上找边界，但落盘前从边界消息的 index 转回物理下标；取摘要源、保留用户输入和替换块时按物理 index 选消息。读取采用记录只能来自同一分支版本快照，滚动覆盖选择最新可见采用，避免把覆盖重叠的摘要重复装入请求。公开原消息页仍展示原始可见消息，不把摘要冒充新事实。

workflow 续行从所选 point 快照取原正文、解析 state、saved 与已采用请求/调查结果，建立新 submission、新接纳时间、期限和有限预算，不调用 initial。已继承事实维持原身份；后续新调用和调查用新 submission 的命名空间，不能覆盖祖先。旧 requestId 在整个 session 幂等，重试先找回原结果，不占当前分支的新输入名额。新分支未显式接纳时 recover/query 不启动祖先 workflow。

## SDK 读取与接纳接口

S3 修正一个真实合同冲突：裸整数游标不能同时携带固定分支/head/物理上界，禁止字符串的旧消息条款与 timeline 的快照要求不能同时成立。根 session-service 已改为公开 `nextCursor: string|null`，保留物理 `index`；纯 `message_page` 仍用整数。0.1.0 尚未正式发布，本轮明确替换公开消息分页调用，不加 legacy 别名或第二游标登记表，schema/包仍按首次发布规则留在 0.1.0。

- Python：`messages(*, branch_id=None, head=None, cursor=None, limit=50, until_commit=None)`。
- TypeScript：`messages(options = {})`，options 为 `{branchId?, head?, cursor?: string, limit?, untilCommit?}`。
- Rust：`messages(query: MessageQuery)`，公开 query 用可缺省的 branch_id/head/cursor/limit/until_commit 字段，按 Rust 借用/拥有权惯例表达；其职责仅承载这个已存在读取入口的参数。

三语言响应统一 `{messages,nextCursor,branchId,head,untilCommit}`。首读原子捕获 current 或显式 branch/head，以及物理上界；续页从不透明游标取 sessionId/branchId/head/untilCommit/nextIndex，先验证参数类型/limit，再解析和校验 cursor，随后比较显式参数与已绑定值，矛盾用 invalid-cursor（不先查找矛盾的另一分支）；没有 cursor 时未知 branch/head 用既有码。固定边界解析归 session 的 History snapshot 函数：head 省略且传旧 until 时选路径内不晚于该上界的前缀；until 必须在日志范围内且不早于所选 head 提交/branch 创建。裸 until 或 limit 非法用 invalid-input；这些值来自 cursor 且非法则 invalid-cursor。绑定合法但位置耗尽返回空 messages 与 nextCursor:null。游标编码是实现细节，不签名、不引新依赖；每页重新 read 授权，并验证绑定和真实可达路径，不能因曾成功读过而绕过当前权限。

safe-points 另一个读取入口沿用同一个固定边界解析和 cursor 编码模块，以读取种类区分 token；公开 `cursor` 同样绑定 session/branch/head/until，不能只用整数位置在第二页重取 current。三语言 SDK 当前响应明确为 `{items,branch,untilCommit,cursor:string|null}`，耗尽时保留 cursor:null，内部 item 记录形状不变，HTTP item 衍生仍留 adapter；safe-points 行为适配同时验证 busy 时仍能列旧点。

分支读取与模型上下文准备还须对路径内实际携带证据/结果的工具事实调用既有 `check_tool("read", {name, arguments: prepared})`（Rust/TS 同义），沿原来源与资源授权；不按整卷调用表或整声明源集合授权。兄弟 A4 的撤权事实不能阻止 B，前缀 A3 的必需事实撤权则拒绝交付或阻塞执行，不删去该事实继续。child/调查的可寻址性也来自所选 snapshot：全卷 children 表只作物理定位，B 不能因知道 A4 child ID 而自动读冻结 A；继承 child 按 B 截点版本及原身份读取，显式读 A 才走 A 的闭包。必要来源展开沿同 snapshot 的原 prepared/evidence 实际引用，不能把某 child 的全卷最新历史当作结果依赖。generation/loop、未接线的通用 facts/activity/usage surface 不因本轮扩接口；真实消耗累计仍保留全卷事实。

`read_artifact` 不能仅以“同 conversation 的全卷 callRefs”认领引用：执行层在读取证据字节前，用当前路径 snapshot 的可见调用 ownedRefs 核对原产出；不存在本路径来源统一 artifact-not-found，兄弟引用必须零证据读取。对可寻址引用，先保留原 `read_artifact` 操作与原读取参数的 read 授权；通过后才为资源问询解开产出工具的 prepared 参数快照，再授权该原资源。两项只带该产出的 sources。操作拒绝/不明时零证据读取，资源拒绝/不明时不读取证据结果正文或向模型交付切片，沿原失败/blocked 收束；prepared 快照的内部物化只用于向宿主准确描述原资源，不是材料交付。不能把操作问询的工具名替换成 producer 而绕过宿主原有的“禁止 read_artifact”策略。两次问询针对操作和原资源两个不同事实，明确取代这条路径此前仅一次系统工具授权的范围，不新增字段、权限状态或通用授权框架。

History 交付层须从同固定 snapshot 的实际来源闭包复核原产出 call 及其 prepared 资源；不能只对系统 read_artifact 的空 sources 授权。当前 Rust/Python 的完整原历史会包含 reader 之前的 producer，ask 冻结前缀与 observe 累计回执也沿这份闭包授权；该路径已经覆盖原产出时无需再加一次同资源问询。若运行时采用替换块而未保留原消息，才由对应已有引用解释恢复必要产出，不能预建尚无消费入口的压缩兼容。归属与读取复用原引用，不把物理 ToolChain 写入状态换成分支只读映射。

SDK 普通输入采用 Python `submit(*,request_id,content,branch_id=None)`、TS `submit(requestId,content,{branchId}?)`；Rust 保留默认 current 的 `submit(request_id,content)`，并以 `submit_on_branch(request_id,content,branch_id)` 表达显式目标，两者委托同一个接纳实现。这是 Rust 无默认参数的同一操作形式，不维护两套策略。省略目标时在接纳开始捕获 current，并在宿主 staging 回调结束后的最终提交边界复核；新 ID 的非空显式目标与 current 不同返回 stale-branch，旧 requestId 的幂等查找优先于该比较。interactive/workflow 接纳记录持久原 branchId，queued 输入也绑定；后续晋升保持它，不给每条消息再打分支标记。workflow 普通 content 只允许初建 branch 的一次初始接纳，rewind 建出的分支只能走显式 continuation，不再次 initial。generation/loop 不接受显式 branch，原默认行为不变。

HTTP 既有合同的 branchId 必填由未来 adapter 承担，本轮不建 HTTP。workflow 新续行入口分别为 `continue_workflow(request_id, branch_id)` / `continueWorkflow(requestId, {branchId})` / `continue_workflow(request_id, branch_id)`（参数命名遵循语言），仅接纳已选中新分支，不能代替 rewind。续行 checkpoint 保存内部短 `scope`，由现有 UUID helper 生成；继承调查条目保留旧 conversationKey，新调查按 scope 构造新身份，不能借 loop 的 round 冒充。读取事实归属扩至显式继承前缀，兄弟分支仍拒绝，当前工具来源授权复用原路径。

## 续行与控制的后续接线边界

continuation 的 checkpoint 另保存有限长度的不透明 `scope`（用现有 UUID helper，不直接拼接最长 128 字符 requestId），使新调查的物理键仍满足既有 Journal id 上限。继承的已采用 requests/investigations 条目不重写原 conversationKey；只有续行后首次建立的条目使用新 scope。原 state/saved 仍表示业务进度，语言现有 revision 含义保持；本次模型/工具次数由新 submission 的新 turn/调用事实计数，不能从祖先累计次数扣取新预算。当前实现没有的 maxTransitions 等配置不在本轮凭空新增。新接纳按现有 timeout 声明持久自己的 deadlineAt；恢复不重置 scope、时间或额度。

续行通过统一 `next-turn` 投递机制的 locate/accept/wakeup，最终追加与句柄登记沿原 session 提交边界。三语言已有 `core/conversation/inbox` 共享所有者：普通 followUp、内部 send 及消费共用同步 staging/claim，三语言的 continuation 均已作为第三个消费者接入。该共享函数只返回待提交事实与 wakeup 决定，不持锁、不写 Journal、不新增记录类型或公开注入入口。宿主授权保持原调用位置且不在 Rust 状态锁内调用，最终提交由 session 复核定位。

输入持久保存原内容、branchId 与继承边界引用（源输入及固定 head），同批保存续行 checkpoint；执行从此 checkpoint 调 advance，不调用 initial。新分支每次只接纳一次 workflow 输入；recover 只恢复当前分支已接纳的新 submission，query/rewind/recover 均不启动前缀中原来的 accepted 状态。`WorkflowContext` 事实读取只允许当前 submission 树或明确继承前缀的固定事实，两者仍用原 prepared 资源重新授权，不按相同工具名或 callRef 字符串猜归属。已采用调查候选的缓存命中也属于一次材料交付：接纳续行时通过读取检查不能代替随后 `investigate(key)` 返回原候选时的当前检查。该读取复用候选原 conversation 的固定历史闭包，不重采样，不新建调查或改写已采用身份。

TS/Rust 的共享投递函数按本语言类型表达同步的 `locate → authorize → stage`，返回原批次、原 input/inbox 记录以及 `wakeup = target == next-turn`。定位或授权错误直接传播；host 授权已在外层原位置完成时，调用方使用已确立的结果，不再增加一次授权。它不负责幂等表、容量、分支状态、任务登记或 Journal，分别仍归 session 和相应记录 owner。claim 仅组合调用方给出的确定 pending 集、原消息与消费修订，仍由原接收边界一次 append；没有第二个消息队列或后台唤醒器。该抽取应先用现有 followUp/send 的真实用例证明行为未变，continuation 随后作为第三个消费者验收。

取消/组合打断在独立控制任务接线。Python 使用可缺省 `branch_id`、TS 使用既有 options 的可缺省 `branchId`；Rust 在既有 `CancelOptions<'a>` 增加 `branch_id: Option<&'a str>`，保留借用与 Copy 的选择语义，不另开多套取消实现。interactive/workflow 的目标 branch 显式传入或在操作开始时捕获；授权完成后的最终串行提交再次核对该目标仍为 current，过时请求返回 stale-branch，不转向新分支。精确 turn 已终结且其原 branch 与目标匹配时，只读返回原回执，冻结分支也可重试；turn 与 branch 不匹配沿原 unknown-target 语义拒绝。组合打断保留既有的当前 `cancel` 授权；授权后按 requestId 幂等查找，命中时再检查当前 `read` 权限并返回原句柄，不校验本次 branch/content、不再次停止任何 turn。新 ID 随后与原停止决定和排队输入同批提交，输入保存原 branchId。generation/loop 默认接口保持现状，不接 branch 控制。

当前 SDK session view 对 interactive/workflow 增加 `branch:{branchId,head}|null` 与布尔 `active`，两者均从已提交 current 与该 branch 自己接纳的 inputs/turns 派生，不另持久保存。尚未首次接纳且没有 current 时返回 branch:null、open、active=false，不为查询创建占位分支。status 同样只解释本分支新接纳的输入；没有本分支输入时沿现有空 session 的 `open`、active=false，不能把祖先完成结果显示成新结果。输入已纳入且对应 turn 仍 running/blocked，或本分支尚有 queued/accepted 输入时 active=true；终态完成后为 false，关闭/清理是否停稳继续由原 whenIdle 负责。generation/loop 的现有视图保持，loop 不用该新分支字段冒充调度状态。原 Submission.wait 仍绑定原输入与终态，HTTP 的 InputView/historyHead/SSE 由未来 adapter 从同输入提交边界派生，本轮不新建这些尚不存在的读取服务。

## rewind 目标授权接线

根合同要求 rewind 在操作权之外复核目标路径的 read 与原工具资源读取权。命令先从完整 checked timeline 定位 point，选择包含该 node 的已提交 branch 并捕获 `head = point.nodeId` 的 History snapshot（物理上界为本次捕获值）；不能拿当前分支最新正文替代目标点。interactive 授权该快照主 conversation 的既有实际来源闭包；workflow 授权该快照 checkpoint 已采用调查条目的实际闭包，继承身份不改写。截点后的 A4 与其他 branch 的来源不加入。

宿主授权回调在 Rust 状态锁外执行，Python/TS 同样先固定读取边界。授权之后，命令在原最终串行提交段重新核对完整 expectedHead、当前无开放工作及 operationId 幂等记录；它仍只提交冻结/新 branch/current/receipt 四件控制事实，不新建业务 node 或自动执行。原 operationId 同参重试在当前操作权和目标读取权成立时交付原回执，不把后来 current 当作原结果，也不再次切换。来源闭包复核复用 History 所有者，命令不另扫全卷来源、不新增授权状态或恢复动作。

## 实施与验收

按一个模块负责的一项行为派发：物理版本快照 → session 提交接线/安全点 → 分支历史及上下文读取 → 分支接纳与 workflow 续行 → 当前授权与控制入口接线。各项分别覆盖调用链、失败后不发布、冷重放和所属边界；下游只依赖已经验收的接口。三语言保持共同外部语义，内部批数、类型和目录按各语言惯例。

里程碑须由真实入口完成 A1/A2/A3/A4 → rewind A3 → B4，证明 B 请求与历史排除 A4、冻结 A 仍可读、旧 requestId 原结果不变、旧读取固定 head；workflow 从保存点续行不重跑 initial，重启恢复仍只驱动新 submission。阶段完成后按用户要求组织 Opus/Qwen/DeepSeek 独立 review。

自检：本轮不加分支合并、HTTP adapter、后台并行、迁移兼容或假想防护。session 拆分只在承担本次新职责的模块边界发生，不把整个 D-a 重构混入 S3。
