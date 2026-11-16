# records:已提交事实的解释层

## 用途:

持久记录的语义规则族:各 channel 的记录形状与 journal 键、回放形状校验、候选登记。

## 架构位置与职责边界:

- 冷重放可重建、不持运行态;被 context(LLM 投影)、surface(用户视图)与 session(恢复协调)单向消费,不反向依赖。
  - 物理索引的不可变实现归 storage,本层只定义"这些字节意味着什么";timeline 的派生索引是记录上的逻辑索引(分支路径与提交窗口),由原记录重建、无独立持久形态。
  - 职责详情见 [arch_example/records](../../../../arch_example/records/README.md)。

## 当前功能(F6+F8+F9-1):

- `checkpoint` 模块定义 workflow 检查点记录——journal 键 `workflow`(每阶段推进在同名键下追加新 revision,重放取最新值)、
  - 调查 conversation 键前缀 `conversation:investigation:<稳定key>`(loop 轮次为 `conversation:investigation:r<轮序>:<稳定key>`,显式续行为 `conversation:investigation:<UUID scope>:<稳定key>`,见 `investigation_key(key, scope)` 与 `scope_of(workflow)`;显式 scope 优先于 round,继承条目仍保留原 conversationKey)、
  - 稳定 key 形状校验(兼作 journal id 片段);
  - 记录形状 `{state(initial 解析产物), saved{"1","2"...顺序键阶段结果}, investigations{key→{conversationKey,status:active|completed|failed,candidate?,code?}}, requests{key→{status:"completed",text,responseRef?}}}`(loop 轮次另带 `round` 轮序与 `schedule{source,scheduledAt,deadlineAt?}`)及其纯函数修订(`with_saved`/
  - `with_investigation(s)`/`with_request`)、
  - `initial_record` 构造与 `checked_workflow` 回放校验(形状偏离即 corrupt-session 503)。
  - `loop` 模块定义调度记录——journal 键 `loop`(每轮接纳与其终态在同名键下追加 revision)、
  - 保留 requestId 前缀 `loop-`、
  - 固定时点算术(`point`/
  - `passed_point`/`next_after`/
  - `later`,以锚点加整数倍 intervalMs 表示,`nextAt` 只前进)与记录形状 `{anchorAt, intervalMs, nextAt, active(未收尾轮次 requestId 或 null), rounds, first, stoppedAt?, blocked?}` 及其修订(`first_record`/
  - `admitted`/`settled`/
  - `stopped`/`blocked`/
  - `stopped_unadmitted`,后者是首次接纳前的 `{stoppedAt, rounds:0}`,无 anchor)、
  - `request_id(时点)`(同一时间点只接纳一次)、
  - `checked_loop` 回放校验(已接纳形状不变;仅两字段的接纳前停止合法,混入 anchor 即 corrupt-session)。
  - `timeline` 模块定义分支记录(F9-1)——journal 键 `node:<nodeId>`(记录 `{nodeId,parent,seq,depth}`,出生即固定:parent 必须已存在且 `parent.seq < seq`、`depth = parent.depth + 1`)、
  - `branch:<branchId>`(`{branchId,head,baseHead,createdSeq,frozen?}`,head/baseHead 必须指向存在的 node、baseHead 在其 head 的祖先链上、frozen 后不可变)、
  - `point:<pointId>`(`{pointId,nodeId,kind}`,kind 取 `interactive-start`/`interactive-turn`/`workflow-start`/`workflow-checkpoint`)、
  - `current`(`{branchId,head}`,切换是一次记录替换);
  - 构造与修订 helpers(`new_node`/`new_branch`/`with_head`/`freeze`/`new_point`/`new_current`)、
  - 从 node 事实与入参事实判定安全点的纯函数(`point_kind(channel, first)`、`safe_point(...)`,turn 状态与委派收尾关系作为入参、不读 session)、
  - `checked_timeline(records)` 冷重放校验(形状与关系偏离即 corrupt-session 503)与派生索引(`chain` 祖先链、`visible` 分支+head 的节点链与粗界 `baseSeq`/`untilSeq`;索引由已提交记录派生、不原地修改,重建得到相等值,记录在提交时整体替换)。
  - **归属判据是祖先链上各 node 的 seq 集合,不是连续窗口**:A1..A4 从 A3 分叉出 B 再产生 B4 时窗口 `[1,N]` 会把 A4 夹进来,集合不会——`visible` 的 docstring 记下这个反例,F9-3 的读路径必须判定 seq 集合。
  - **本层的调用方**:F9-1 的构造/校验由记录层自身测试覆盖;
  - F9-2 起 [session/branches](../session/README.md) 接线 `checked_timeline`(每次查询/切换按已提交记录重建索引)与 `visible`(解析查询分支与回执的起点),并在写侧用 `freeze`/`new_branch`/`new_current` 组装一次切换的批次;
  - `safe_point` 的纯判定由 `safe_points` 传入运行态计数后调用。
  - records 仍是纯函数层:它不认识 session、不写日志、不做授权。
  - ;无 timeline 记录的既有线性 session 索引为空,`visible` 返回线性默认(无 branchId/head、无上界,全部提交可见),不虚构分支。

## 闭合 step 派生(S4 records 单项):

- `closure.closed_step_ends(records, conversation_key, messages)` 接收同一固定快照的首插序 dict 与已校验、按物理 index 排序的原始消息,返回首个开放 assistant 决策之前各闭合 step 的物理排他结束位置。
  - 按首插序把同 conversation、同 turn 的最新 answer 请求归给随后 assistant;summary、ask、无 assistant 的请求不制造 step。
  - 一次 replacement 与原请求共用请求族,只有该族的 pending attempt 保持本 step 开放,后续或兄弟请求的 pending 不影响早先闭合。
  - 工具按 callRef 以及原 turn/provider callId 核对,批内任一未配对则开放,错配回执为 corrupt-session;无工具取 assistant.index+1,有工具取最后匹配回执.index+1,保留稀疏物理下标。
  - 解释只读本次入参,不依赖 Session/core、不做 I/O 或授权,不新增持久状态;设计依据见[闭合 step 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。
  - 此接口本身只交付记录解释,压缩执行由消费者接线。

## 文件

- `__init__.py`:包入口,再导出 binding、checkpoint、loop、timeline 与内部纯函数 `tool_sources`、`call_sources`。
- `read_sources.py`:`tool_sources(records, name) -> list[str] | None` 从固定完整 records 校验原 session 的整个 `toolSources` 对象（合法工具名、无重复非空字符串数组），返回该工具来源的副本；未声明返回 None，声明空来源返回 []。
  - 字段缺失为 authorization-unavailable 503，session 或字段损坏为 corrupt-session 503。
  - `call_sources(call) -> list[str] | None` 校验 call 记录的可选派发来源：缺失返回 None（旧记录，读取方按同一固定 records 的 `toolSources` 解析原声明；
  - 该工具名未声明即无法证明原授权，读取方按 authorization-unavailable 处理而不是空集合），存在时必须是去重的非空字符串列表，坏值为 corrupt-session；
  - 本模块不读当前注册表、不做 I/O、授权或 Session/core 逆向依赖。
- `closure.py`:固定快照的闭合 step 解释器;按物理首插序绑定 answer 请求,核对原请求/replacement 族的 pending attempts 与同 turn/callRef/callId 回执,返回首开放 step 前的稀疏物理结束下标,无状态、I/O 或 core/session 逆向依赖。
- `checkpoint.py`:workflow 检查点记录的键、形状、修订 helpers 与回放校验；可选内部 `inputRef` 是当前 checkpoint 所属 canonical input 的非空字符串，显式坏值为 corrupt-session 503，legacy 缺字段合法且冷开不回填。
  - 纯 `bind_input` 返回独立完整副本：直接成功缓存从捕获的 requestId 首次绑定，已有值必须相同；显式 continuation 仅在原字段存在且等于选定 source.requestId 时重绑定新 ID，legacy 保持缺字段。
  - 它不写入、不修订 progress、不改变缓存条目，后续 `with_request` 仍负责缓存 revision。
  - `with_request(..., response_ref=None)` 的可选 keyword-only 参数接收本次直接采样实际发送的 request ref；缺省保持旧 status/text 形状，非空字符串保存为 `responseRef`，显式非 None 坏值沿既有 corrupt-session 503 拒绝。
  - helper 只构造 owned 缓存形状，不查询来源或按相等 text 推断；Session 负责原 result/attempt/cache 同批采用，storage codec 核对归属与正文并仅在物理缓存省略 text，逻辑副本仍保留完整 text。
  - 续行只重绑 checkpoint.inputRef，继承条目的原 ref/text/status/metadata 保持；legacy 无 ref 条目不回填。
  - 可选私有 `progress` 保存已提交业务投影，`callback_view(workflow)` 返回排除该字段的独立普通 checkpoint，供 initial progress 与 advance 使用，其余字段保持原形状。
  - 含 continuation 的 36 字符 UUID scope、loop 轮序与轮次 schedule 字段、调查 conversation 键；
  - `investigation_turns(records, conversation_key, turn_id)` 从原冻结 answer 请求的 owner 解释同 submission、同 conversationKey 的历次 turn,
  - 供 root workflow、loop 原 round scope 与显式 continuation 恢复后的模型/工具预算复用;
  - 仅接纳 investigation/loop-round 的 answer 归属,排除祖先输入、其他稳定键或轮次、child、ask 与摘要,并保留当前 turn 的工具预算。
  - 模型消费者按既有 snapshot attempt 身份规则去重并计入 pending/stop-unknown,工具消费者累计这些原 turn 及当前 turn 的调用,失败与未派发调用仍按既有上限规则收费。
- `binding.py`:session 实现绑定记录(close-contract-gaps C)——journal 键 `binding`,记录形状 `{boundHash, availableHash, boundAt}`;
  - 创建批写入首存快照,每次 rebind 在同名键下追加新 revision(`records` 读最新、`versions()` 保留含初始在内的全部历史);
  - `checked_binding` 回放校验(形状偏离即 corrupt-session 503)。
  - 哈希值本身由 server 装配期计算([server/implementation](../server/README.md)),本模块只定义记录形状。
- `loop.py`:loop 调度记录的键、形状、固定时点算术、修订 helpers 与回放校验。
- `timeline.py`:timeline 分支记录的键与形状、节点/分支/point/current 构造与修订 helpers、安全点纯判定、冷重放校验与派生索引(祖先链、分支可见范围)。

## 共同合同:

- [根 openspec](../../../../openspec/) ·
  - [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) ·
  - [loop-channel](../../../../openspec/specs/loop-channel/spec.md) ·
  - [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)
