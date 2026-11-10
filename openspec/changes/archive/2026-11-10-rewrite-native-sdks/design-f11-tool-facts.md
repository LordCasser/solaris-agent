# F11：工具事实与值读取

本增量接在 [usage／activity](design-f11-surface.md) 后。共同行为见 [tool-conversations](../../../specs/tool-conversations/spec.md)「工具事实读取的归属范围」「Interactive 工具事实按真实会话读取」和 [workflow-channel](../../../specs/workflow-channel/spec.md)「调查事实和证据读取有界且重新授权」。prepared／evidence 已保存原值及内容地址；当前纯 facts 尚没有可靠的公开范围，来源读取仍扫描当前可执行定义。冷开时工具被移除或同名 sources 改变，不能用当前注册表替代原来源。先保存原读取来源，再接事实页与值分片；F12 继续负责全部执行依赖及授权动作面的统一。

## 原读取来源

当前原生声明只在 ToolDefinition 上提供 sources，没有 channel 级材料选择或 rebind；同一 session 的输入使用建立时的同一部署绑定。因此在原初始化批保存可派发用户工具面的 `toolSources`：键为工具名、值为原声明来源字符串数组。包括主 channel、workflow 各 configuration、delegation 各 target 的工具，不包括仅注册却未被任何实际工具面选择的工具。六个保留系统工具明确登记空数组。

这是原绑定中供材料读取的最小持久部分，不保存 callable、凭证或模型目录，不增加调用账本。来源与初始化在同一真实 Journal 批提交，拒写零采用。冷开不以当前工具覆盖、不为旧日志补写。`records` 提供纯解释函数：验证完整对象、合法工具名和无重复非空来源字符串，交付原数组副本。名字不在有效对象中时返回未声明，与已声明空来源区分。整个字段缺失表示旧记录不能证明原来源，返回 authorization-unavailable；字段存在但损坏返回 corrupt-session。usage 和无 preview 的 activity 不依赖它。

本保存增量只交付初始化与纯解释。现有执行、history 与 ctx 的授权暂保持；随后新公开事实读取显式消费原来源，F12 再统一全部动作面。不新增公共 schema 或版本，语言私有 JSONL 可采用本语言实现。后续若实现 rebind 或输入级材料选择，须在该行为中保存原绑定引用；本轮不预建 bindingId、revision 或迁移框架。

## 公开接口

接收者均为 Session，现有 WorkflowContext 按 callRef 的定点方法保留。

- Python：`tool_facts(*, request_id, conversation_id=None, investigation_ref=None, until_commit=None, cursor=None, limit=50, max_bytes=65536)`；`read_tool_value(*, request_id, call_ref, field, conversation_id=None, investigation_ref=None, until_commit=None, offset=0, max_bytes=65536)`。
- TypeScript：`toolFacts(query: ToolFactsQuery): ToolFactPage`；`readToolValue(query: ToolValueQuery): ToolValuePage`。query 使用对应 camelCase，requestId、callRef、field 为必填字段。
- Rust：`tool_facts(query: ToolFactsQuery<'_>) -> Result<Value>`；`read_tool_value(query: ToolValueQuery<'_>) -> Result<Value>`。query 使用对应 snake_case，身份借用字符串，必填身份不以另一个对象猜测。

scope 必须有 requestId，且恰选 conversationId 或 investigationRef。interactive 只接真实 conversationId，workflow／loop 只接实际程序根 investigationRef；generation 没有工具范围，公开 Session 入口在基础 metadata read 通过后返回 unsupported-capability/400；pure 层保持不能成立的 scope 拒绝。conversation scope 精确匹配该输入树内的主或 child；程序根 scope 包含冻结父关系下的后代，每项保留真实 conversationId。恢复替换根生命周期不能重标旧调用。continuation 仅额外接受明确固定前缀中的已闭合原调查，保留原 submission／turn／call 身份；祖先后缀与兄弟事实不可寻址。

参数形状错为 invalid-fact-scope 或 invalid-fact-range/400；未知或跨范围目标统一 investigation-forbidden/403，不发材料问询。基础 read 的拒绝先于定位。游标问题为 invalid-cursor/400，损坏引用为 corrupt-session/503。这沿用旧事实 API 的错误词汇，不把范围不成立与材料拒绝混成成功空页。

## 固定边界与当前授权

Session 捕获原输入所归分支路径、物理提交上界和同边界本地 actual call 集合，再定位范围。已完成旧输入按其原 branch 查询，不借 current 分支改归属；continuation 的继承引用固定在其原 head。显式 untilCommit 不得越过捕获上界。每次交付先基础 metadata read，再对本页实际 producer 以原 prepared 与持久来源做当前 read。每个回调前后核固定 owner、当前 principal 和生命周期，交付前复查。

preparedRef 只在基础 read 和归属成立后，为精确 producer 问询物化；证据正文直到 producer 放行后才读取。新提交不进入本页或后续游标。读取不依赖旧工具仍能执行，不调用 parse、execute、toModel、模型、业务函数或 recover。原来源缺失时不能降为 sources=[]；已保存来源后当前注册表变化不影响 read 描述。

### 系统调用沿原材料闭包读取

`toolSources` 中系统工具的空来源仅说明其声明本身。`read_artifact` 的结果可能来自原用户工具，observe 与 ask 可能携带其他对话的材料；读取这些调用的参数或证据必须沿原固定材料闭包继续检查 producer，不因系统工具名而终止授权。

- `read_artifact`：以原 prepared.artifactRef 在该调用原 conversation 的已提交声明／回执及原 call 的 owned refs 内定位产出者。沿消息物理次序取最先出现的唯一原 producer，不扫描兄弟路径或仅凭磁盘文件。继续对该 producer 的原 prepared 与持久来源做当前 read，链式 artifact 读取按 callRef 去重并拒绝循环。
- `conversation_observe`：仅展开原 evidence.items 实际列出的 conversationId 以及当时 modelCalls／toolCalls 所界定的回执前缀，不导入目标后来完成的调用。先检查该系统调用的当前 read，再准备原 evidence 以定位依赖；整项交付前所有依赖均需放行。
- `conversation_message` 的 ask：按原串行派发窗口定位唯一冻结 ask 请求，在原 historyUntilCommit 和同祖先链恢复闭合来源，再按请求中冻结窗口／原压缩来源解释实际材料。后来的 ask、兄弟事实和原请求准备之后的提交不进入闭包；send、create 与 cancel 不因引用一个 conversationId 而读取其未来正文。

新事实 reader 可复用 session/history 中现有的固定历史与闭合来源解释，但不得调用其扫描当前注册表的授权入口。不得为了读取一项事实授权整段不相干历史。prepared 引用需要物化时，先以原 sources 做一次无正文的 read，再读取并完整验证 digest／bytes，然后以真实 prepared 做 producer read；原参数内联时直接做 producer read。source-only 与 producer read 均执行固定 owner／当前主体／生命周期的前后复核，最终再次检查实际材料闭包，拒绝或 Unknown 不交付已准备正文。无 prepared／evidence 的未解释调用只含活动 metadata，不臆造参数；有效原来源 map 中未声明的工具仅允许这种无材料项，不能将它解释为已声明空来源来交付值。旧来源字段缺失在实际需要材料授权时仍为503。

### 继承与游标的固定路径

首次读取固定完整物理 seq 和查询副本，从该快照定位原 input.branchId，捕获其 branch 当前 head 与路径 records/runtime，再进入可重入授权。若路径或 scope 不成立，先完成基础 read 再交付定位错误；不得在基础 read 拒绝时泄露已知／未知范围差异。授权后不重新取 current 或最新 head。

workflow continuation 的显式 `continuation:{requestId,head}` 只允许该 head 前缀 workflow.investigations 明确保留且 completed 的原程序根。根 turn 闭合按本语言实际持久形态证明：Python／Rust 读取原 turn 终态；TS 没有独立调查 turn 记录，以 completed entry、原 opening 身份及同根／turn 的有效证据和成功配对 end 证明闭合，不新增 turn 记录，也不要求每项普通工具都成功。读取使用原 root turn 的 canonical input 与原 branch，在 continuation.head 的 node.seq 截断；不是把新 branch 的 createdSeq 当原事实下界。响应 untilCommit 为这个原边界，游标同时绑定发起请求和原 branch/head；嵌套 continuation 保留原 root 归属。若显式 untilCommit 越过该固定继承上界则 invalid-commit/400。当前分支后来同 key 的新调查、祖先在截点后的后缀均不加入。

公共游标只编码查询绑定和数值位置，不充当权限凭证；每次按原边界重建事实集合并重新授权。显式 untilCommit 类型／范围错误为 invalid-commit，显式值与游标绑定矛盾为 invalid-cursor。已解析 token 的位置必须指向固定集合中的下一项；超出集合不能伪装合法空页。

## 事实页与值分片

事实页为 `{untilCommit,items,nextCursor}`，nextCursor 为不透明字符串或 null。item 延续现有纯投影的 `{callRef,name,status,turnId,conversationId,investigationRef?,code?,prepared?,evidence?}`；prepared 为有界原值 `{value}` 或引用 `{ref}`，evidence 只交付 `{ref}`。ref 为 `{callRef,field,bytes,sha256}`，field 为 arguments 或 evidence。证据存在不等于成功；成功须原调用与回执已成功配对，另区分未执行、实际执行中、失败、取消与结果未知。

数量默认50、最大100；整页预算默认65536字节、范围256–65536。先将内联参数改为内容地址引用以适配预算；一个完整项仍放不下时报 fact-page-too-small/400，不返回无法前进的空页。Session 游标绑定 channel／session、原 request、互斥 scope、branch／head、untilCommit 和下一位置；跨范围或显式上界矛盾为 invalid-cursor。纯投影只接固定范围事实与普通分页参数，不解析公共 token、不授权。

值分片 field 仅 arguments／evidence；offset 为非负 UTF-8 字节位置，maxBytes 为1–65536。callRef 必须在同一原 scope／固定前缀内，未知或跨范围仍为 investigation-forbidden/403；合法 call 尚未保存所选字段时为 tool-value-not-found/404，不从 rawArguments、receipt 正文或孤立 artifact 补值。失败或 unknown 调用已保存的值仍可在当前 read 成立时读取，读取本身不把它解释为成功。响应为 `{text,nextOffset,done,bytes,sha256}`，bytes／sha256 指向完整原值，所有分片一致；原规范 JSON 字节应可连续还原。起点在字符内部或越界报 invalid-fact-range/400；末端退到完整字符边界，预算不足一个字符时报 fact-page-too-small/400；offset 恰在 EOF 时允许空 text、done:true。原 call、scope、固定上界与原值地址共同绑定读取；孤立 artifact 不能补成已提交成功。参数与结果不进入 activity 或观察事件。

## 分项与验收

纯事实范围解释只在调用方已选定的路径内工作：解析该原输入的 canonical turn 与冻结调查根／后代，产出选定 calls 及真实 turn→conversation 绑定。Session 负责原 branch 和 continuation 继承例外：若读取继承调查，先在 continuation 的原 head 重建闭合前缀，再以原拥有者身份交给纯解释；游标仍绑定发起读取的 requestId，item 不改写原归属。pure 层不读取 Journal 或 Session，不通过过滤得到“合法空范围”来掩盖跨输入目标。

事实排序采用固定范围内 callRef 的 UTF-8 字节序。`running/dispatchStarted:false` 表示尚未实际派发，显示 not-executed；可能已派发但没有本地实际等待为 unknown。result-unknown／stop-unknown 显示 unknown；明确取消显示 cancelled。succeeded 只有原有效持久 evidence 存在、同 conversation／turn／callRef 的原声明与后续成功 tool 回执配对才显示 completed；顶层 evidence 缺失或 null 保持 unknown，`{value:null}` 仍是有效保存的 JSON 证据。已有 evidence 但未成功配对不补成成功。prepared 的原规范 JSON 超过8192字节即引用化，即使写入时仍内联；结果始终引用化。纯投影可给整页参数强制引用化的结果，Session 再结合完整不透明 token 编码检查整页预算，必要时减少尾部项并重算 nextCursor，直到完整页面满足界限；因此预算计入实际公共游标，不使用估算的固定预留量。

来源保存及纯解释冻结后，再实施范围解释、纯事实、Session 事实页；值分片复用已验范围与 producer 授权，单独交付。不得把本保存增量计为公开事实 API 已完成。

真实入口须覆盖主／调查／child、原输入与共享 turn、历史 turn、恢复换根、loop 跨轮、明确继承与兄弟拒绝、零工具空页、混状态及证据未配对、分页固定上界、跨 scope cursor、大参数／结果和 UTF-8 连续还原。当前定义移除／sources 改变后，原事实仍使用持久来源；撤权、Unknown、close 或身份变化不交付缓冲值，也不改业务状态。真实 Journal 拒写不发布来源，读取零模型／工具／凭证／业务回调和零日志写入。三语言全量、实际分发消费与独立 review 仍是 F11 阶段门。
