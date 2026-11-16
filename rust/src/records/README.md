# records：已提交事实的解释层

`records/` 是持久记录的语义规则族：归属解析、绑定、校验、timeline 结构，以及各 channel 的记录形状（workflow 检查点与 loop 调度）。这些规则冷重放可重建、不持运行态，被 context（投影）与 surface（用户视图）消费。

## 架构位置与职责边界

职责参照 [arch_example/records](../../../arch_example/records/README.md)。依赖方向固定：从本层流向消费方，不反向。records 不执行 rewind、不接管提交、不做 I/O 或授权裁决——rewind 是 session 命令，物理索引的不可变实现归 storage，本层只定义“这些字节意味着什么”。

本目录的父模块声明在 crate 根相邻的 [../records.rs](../records.rs)，本目录不含 `mod.rs`。每个 `.rs` 在 `arch_example` 中对应一个同名目录（含更细的拆分），Rust 侧按本语言惯例收敛为单文件。

## 当前功能

- F11 `read_sources::tool_sources(records, name)` 纯解释固定快照的 `session.toolSources`：
  - 先验证整个对象的合法 ASCII 工具名、数组与唯一非空来源字符串，再返回原顺序的独立数组副本。
  - 未知名为 `None`，明确空来源为 `Some(vec![])`；整个字段缺失为 `authorization-unavailable` 503，session 或已存在字段损坏为 `corrupt-session` 503。
  - 无 I/O，不依赖 Session、core 或当前定义，不负责授权或公开 facts 接线。
  - 文件内测试通过真实 `AgentServer` 初始化四种 channel，内部读取临时磁盘批次验证来源选择、冷开不改写与真实超大批拒写/较小部署重试；并覆盖纯解释的完整表校验和副本隔离。

- 同一文件另提供 `call_sources(call)`：
  - 校验并复制一条 call 记录上 optional 的 `sources`（去重非空字符串数组），返回 `Option<Vec<String>>` 的独立副本。
  - 缺字段是 `sources` 出现之前的旧记录，调用方据此回退工具声明；字段存在而形状偏离（null、非数组、空串、重复或非字符串项）是 `corrupt-session` 503，不静默收窄材料闭包。
  - 规则同样无 I/O、不读当前注册表，含纯规则单元测试。

- `frozen_sources(records, call)` 供公开历史与模型上下文准备使用：
  - 先按 `tool_sources` 校验整份 `toolSources`（缺失为 `authorization-unavailable`，损坏为 `corrupt-session`），再优先 call 上的 `sources`；缺该字段时回退同名快照。
  - 名字不在快照中是 `authorization-unavailable` 503，不返回空集；不读取当前可执行注册表。
  - 事实页仍直接调用 `tool_sources(records, name)`，系统工具先问自己的声明来源，再递归 producer，不改用 call 上的产出闭包。

- F11 前置迁移：
  - `attempt::select_attempts(records, order)` 从同一固定快照的 `&BTreeMap<String, Value>` 与首插序 `&[String]` 选取每个 `(request reference, number)` 的权威记录，供 session 停止与调查额度共用。
  - 返回 `SelectedAttempt` 借用原 id、request reference 与完整 value，保留 number、usage、`finalFields`；suffixed 形式始终优先，两个不一致的终态或键尾序号与记录 number 不符仍为 `corrupt-session`。
  - 结果沿逻辑 attempt 首次出现的位置，后遇 suffix 只替换该位置，不改顺序；不能以 BTreeMap 字典序替代原 order。
  - 规则不依赖 Journal 或 Session、不复制或修改记录，也不承担停止提交或额度范围判断。

- F6 起 `checkpoint` 承接 workflow 检查点记录：
  - 日志键 `workflow`、调查 conversation 记录 id 前缀 `conversation:investigation:`（可带轮命名空间）、
  - 稳定 key 形状、revision helper（`initial_record`/`with_saved`/`with_investigation`/`with_investigations`/`with_request`）与重放校验（`checked`：字段形状、
  - 调查状态词汇、完成条目必须带候选、请求缓存必须 completed 且有正文、
  - continuation 的 UUID `scope`、
  - loop 轮的 `round`/`schedule` 形状）。
  - `scope_of` 优先显式 scope，其次是 loop 的 `r<轮序>`；继承调查条目的原 `conversationKey` 不改写，新调查才使用当前 scope。

- F11 checkpoint 当前归属 metadata 使用可选非空字符串 `inputRef`；显式 null、空串和非字符串在 `checked` 中均为 `corrupt-session` 503，旧记录缺省仍合法。
- 纯 `bind_input(workflow, request_id, expected_previous)` 先 checked 并完整 clone：普通成功缓存首次设置当前 canonical input，已有值须相同；显式 continuation 只在已有值等于固定 head 实际选中 source input 时重绑，续行对 legacy 缺省不回填。
- 所有未知字段、缓存完整条目和未来引用 metadata 原样保留，不创建 revision 字段、不调用宿主或时钟。
- 实际成功批及 continuation staging 由 [Session](../session/README.md) 持有；`with_request(workflow, key, text, response_ref)` 是纯构造器，显式引用由实际采样 caller 传入，`Some` 保存完整逻辑 `{status,text,responseRef}`，`None` 保持旧条目形状；不检索来源、不写 Journal、不做授权。
- 引用校验及物理正文省略由 [storage](../storage/README.md) 承担。
- 新 loop 轮仍由 `initial_record` 从空 maps 且无 `inputRef` 开始。

- `callback_view` 为 progress 与 advance 返回独立的普通 checkpoint 副本，只剔除顶层私有 `progress`，保留 state/saved/requests/investigations、`inputRef` 及 scope/round/schedule；各 revision helper 与 checked 保留持久投影，冷开与续行不重算。
- 投影求值属于 [session/workflow.rs](../session/workflow.rs)，records 不调用宿主。

- F8 起 `loop` 承接 loop 调度记录：
  - 日志键 `loop`、服务生成轮次 `requestId` 的保留前缀 `loop-`、
  - 固定时点算术（`point`/`passed_point`/`next_after`/`later`——`next_after` 严格晚于给定时点，`later` 让 `nextAt` 只前进）、
  - 轮次登记与收尾（`first_record`/`admitted`/`settled`/`stopped`/`blocked`；`settled` 先去掉轮级 `blocked` 再推进 `nextAt`，调度级受阻不走这里）、
  - 调度状态词汇（`holds_no_wait`/`schedule_status`）与重放校验（`checked`）。
  - 首次接纳前的停止是 `{stoppedAt, rounds:0}`，带锚点或输入身份即损坏。
  - 调度记录的镜像、提交与定时器派生归 [session/loop.rs](../session/loop.rs)：本层只定义"这些字节意味着什么"，不装定时器、不做授权裁决。

- S4 起 `closure::closed_step_ends(records, order, conversation_key, messages)` 从同一固定分支快照解释已闭合 step 的物理排他结束下标，纯函数、无 I/O、不 async，不依赖 Session 或 core。
- `order` 必须是该快照记录 id 的物理首插序，不能用 BTreeMap 字典序；`messages` 是同版本已校验并按物理 index 排序的原始消息。
- 按同 conversation、同 turn 的最近 answer 请求关联随后 assistant；summary/ask 与其它 owner 不覆盖，至多一次 `replaces` 归原请求族，没有 assistant 的 answer 不产生 step。
- 族内任一 attempt pending 使该 step 开放，后续 step 或其它 conversation 的 pending 不重开早 step。
- 工具回执按同 turn + `callRef` 配对，并核对回执 `callId` 与原声明 `id`，错配或缺失 `callId` 保留 `corrupt-session`；无工具的结束位置为 assistant.index+1，有工具为最后配对回执.index+1。
- 第一个开放或无法归属 answer 的决策阻挡后续切点，分支下标间隙保留。
- 结果仅存在于本次调用，不保存 step 或闭合索引；压缩预算、选区和执行接线仍归消费方。
- 十二项文件内单元测试含 running 多 step、开放前缀、请求族 pending、角色/替换、配对错误、稀疏下标、真实 Journal 首插序/冷重放与兄弟快照隔离，定向入口为 `CARGO_TARGET_DIR=/tmp/solaris-s4-rust-target cargo test --lib records::closure`。

- `close-contract-gaps` C 起 `binding` 承接 session 实现绑定记录：
  - 日志键 `binding`、记录形状 `{boundHash, availableHash, boundAt}` 的构造（[`record`](binding.rs)）与回放校验（`checked_bound`:三字段须为非空字符串,形状偏离 `corrupt-session` 503）。
  - 创建批写入首存快照,每次 rebind 在同名键下追加新 revision(`Journal::records` 读最新、`Journal::versions` 保留含初始在内的全部历史);哈希值本身由 server 装配期计算([server/implementation](../server/README.md)),本模块只定义记录形状。

- F4 之后 `queue` 与 `turn` 的语义已有归属，但仍保持占位：
  - interactive 的排队输入与 turn 记录形状落地在 [core/conversation](../core/conversation/README.md)（构造与读取规则）与 [session/state.rs](../session/state.rs)（投影与状态词汇），本目录不复制第二份规则。
  - `binding`、`queue`、`schedule` 与 `turn` 都是叶子占位，只有一行模块 doc 注释，既没有类型/trait/函数，也没有子模块声明；子模块由 [../records.rs](../records.rs) 统一声明。

- F9 起 `timeline` 承接分支记录：
  - 四类时间线记录的形状与构造器（node 出生即固定 `parent.seq < seq`、`depth = parent.depth + 1`、根 `depth = 1`；branch 带 `head`/`baseHead`/`createdSeq`，冻结后 `with_head` 拒绝；点位的四类 kind 由 channel 与位置派生；`current` 是那一次原子切换）、
  - 冷重放校验（`checked_timeline`：逐条形状加四组跨记录关系，任何偏离都是 `corrupt-session` 503）与派生索引（`chain` 根在前的祖先链、`visible` 一次读取能看见的历史）。
  - **分支归属的权威判据是祖先链各 node 的 `seq` 集合，`baseSeq`/`untilSeq` 只是粗界**：从 A3 分叉继续时窗口 `[1, N+2]` 会错含 A4，seq 集合 `{1,2,3,N+1,N+2}` 才能排除它——F9-2/F9-3 的读路径必须判定 `seqs`。
  - 没写过时间线记录的 session 索引为没有分支（`current` 保持 `None`），读取是线性默认、不虚构 `main`；写过却缺 `current` 是损坏。
  - 安全点判定本身是纯函数 `safe_point(point_id, node_id, kind, &OpenWork)`：`OpenWork` 的七项工作事实（未配对调用/排队输入/未终结输入/未收尾 child/待提交辅助工作/活动 loop 调度/关闭已开始）由 [session/read.rs](../session/read.rs) 在同一份快照上取数后传入，本层不读 session 状态、不做授权裁决；
  - 执行 rewind 与 continuation 不在这里（见 F9-2b/F9-3）。
  - F9-2a 已交付查询层 `Session::safe_points`（集成测试见 [tests/timeline_safe_points.rs](../../tests/timeline_safe_points.rs)）。

- 按 `arch_example` 的三份文件（`node`/`branch`/`history_index`）拆分时，Rust 侧落在 `records/timeline/` 子目录：`node.rs`（节点与出生深度）、`branch.rs`（分支、point 与 current 形状）、`checked.rs`（冷重放校验）、`index.rs`（祖先链与可见范围）。
- 记录层先于命令层落地：F9-2a 的 `safePoints` 已在 [session/read.rs](../session/read.rs) 接上 `checked_timeline`/`visible`/`safe_point`/`point_record`，重放校验与派生索引因此有 crate 内读取方。

- 语言差异（记录层测试位置）：
  - 本 crate 的 `records` 是私有模块，
  - crate 根公开面固定为"服务入口、channel/工具工厂、错误"三类，
  - `tests/*.rs` 作为独立 crate 只看得见 `pub` 项，
  - 因此 timeline 记录层的测试按本目录既有惯例留在文件内 `#[cfg(test)] mod tests`（与 `checkpoint.rs`、`loop.rs` 一致），
  - 不新建 `tests/timeline_records.rs`。
  - F9-2/F9-3 的命令与读路径要走公开入口，其集成测试届时另建。

## 文件

文件 | 当前内容

- [`attempt.rs`](attempt.rs)
  - 固定 records 与首插 order 下的权威 attempt 身份选择，保留原键和值；供停止收尾与调查额度共用，不依赖 Session 或 Journal。
- [`binding.rs`](binding.rs)
  - session 实现绑定记录(`close-contract-gaps` C):
  - 日志键 `binding`、快照构造与回放校验,创建批首存、rebind 追加;哈希值由 server 装配期计算。
  - 参见 [arch_example/records/binding](../../../arch_example/records/binding/README.md)。
- [`checkpoint.rs`](checkpoint.rs)
  - workflow/loop 检查点记录：
  - 日志键、带显式 UUID scope 或 loop 轮命名空间的调查记录 id、稳定 key 形状、revision helper（保存/调查条目/请求缓存）、可选 `inputRef` 校验与纯归属绑定、`callback_view` 私有投影隔离与重放校验（含自检）。
  - 参见 [arch_example/records/checkpoint](../../../arch_example/records/checkpoint/README.md)。
- [`closure.rs`](closure.rs)
  - S4 固定快照的闭合 step 解释器：
  - 显式首插序下的 answer 归属、单次 replacement 请求族、pending attempt 与 turn/callRef/provider 工具配对，输出保留稀疏物理 index 的闭合前缀结束位置；含模块单元测试与真实 Journal 冷重放检查。
- [`read_sources.rs`](read_sources.rs)
  - 原初始化 `toolSources` 的完整对象校验与来源副本读取，以及 call 记录 optional `sources` 的校验/副本（缺字段为旧记录，形状偏离 `corrupt-session`）；不依赖当前工具定义，含纯规则与真实初始化持久化测试。
- [`queue.rs`](queue.rs)
  - 空占位；interactive 排队输入的记录规则当前由 [session/interactive.rs](../session/interactive.rs) 与 [session/state.rs](../session/state.rs) 承担。
  - 参见 [arch_example/records/queue](../../../arch_example/records/queue/README.md)。
- [`loop.rs`](loop.rs)
  - loop 调度记录：
  - 日志键、保留 `requestId` 前缀、固定时点算术与轮次登记/收尾/受阻 helper、未接纳停止形状、状态词汇与重放校验（含自检，F8）。
  - 参见 [arch_example/records/schedule](../../../arch_example/records/schedule/README.md)——`arch_example` 把这份规则列在 `schedule/`，Rust 侧按本语言惯例落在与 Python 同名的 `records/loop.rs`。
- [`schedule.rs`](schedule.rs)
  - 空占位；loop 轮锚点的记录语义已落在 [`loop.rs`](loop.rs)（F8）。
  - 参见 [arch_example/records/schedule](../../../arch_example/records/schedule/README.md)。
- [`timeline.rs`](timeline.rs)
  - 时间线记录（F9）：
  - 日志键前缀 `node:`/`branch:`/`point:`/`current`、四类点位词汇、子模块声明与重导出；`node`/`branch`/`checked`/`index` 四部分见 [timeline/](timeline/README.md)。
- [`turn.rs`](turn.rs)
  - 空占位；turn 与 conversation 记录形状已落在 [core/conversation](../core/conversation/README.md)。
  - 参见 [arch_example/records/turn](../../../arch_example/records/turn/README.md)。

- `arch_example` 中同属 records 但当前 Rust 树未设对应文件的规则（`validation`、
- `candidate`、`snapshot`、`request_identity`、
- `tool_pairing`、`branch_integrity`）见 [arch_example/records/README.md](../../../arch_example/records/README.md) 的分工表；此处不预建占位。

[上一级](../README.md)
