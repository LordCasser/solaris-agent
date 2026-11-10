## ADDED Requirements

### Requirement: 同一 advance 显式组合不同调查

宿主 MAY 在一次 advance 中通过原生异步组合同时等待不同稳定 key 的 investigate。服务 SHALL 保留每项独立的 conversation、turn、冻结请求、工具及额度身份，并在原 Session 提交边界读取最新检查点、仅合并本 key 修订，不丢失已提交的兄弟候选。同一 invocation 内同 key 的在途驱动 SHALL 唯一，重复调用在第二次外部动作前以 invalid-workflow-call 拒绝；原调用完成后仍可按 key 读取已提交候选并复查来源权限。此能力不新增调查调度器、launch 句柄或并发配置。

save/finish SHALL 在存在本 invocation 在途调查时以 invalid-workflow-call 拒绝；所有宿主授权和输出回调后，真实提交片段 SHALL 再次复查当前 invocation、在途集合、停止与原期限。advance 返回仍有在途调查 SHALL 沿原失败路径收尾为 invalid-workflow-call。正常返回、异常、取消、关闭与期限结束本 invocation 的推进资格；原 driver 撤销并有限收尾在途等待，迟到工作不得派发下一动作、提交候选或覆盖后续 phase。停止与显式恢复 SHALL 覆盖全部 pending attempts，已完成项保留复用，原 scoped 额度及期限不重置，loop 单轮沿用同一消费者。

#### Scenario: 不同 key 逆序完成
- **WHEN** 宿主同时等待 K2 与 K4，K4 先完成而 K2 后完成
- **THEN** 两条调查的外部等待可重叠，候选各按原 key 和 turn 保存，后提交者保留先提交者的检查点项；宿主全部等待后才能保存阶段或完成

#### Scenario: 同 key 第二次在途调用
- **WHEN** 一条调查尚在等待模型或工具，宿主再次调用同 key investigate
- **THEN** 第二次返回 invalid-workflow-call，不创建另一条 turn 或第二个采样/工具驱动；第一条的已提交事实不受改写

#### Scenario: 校验回调中开始调查
- **WHEN** save/finish 的授权或 read_output 回调启动了本 invocation 的调查
- **THEN** 最终同步提交门重新发现该在途工作，拒绝阶段或成功提交，原检查点与输入成功状态不被部分写入

#### Scenario: 提前返回与迟到兄弟
- **WHEN** advance 在调查仍在途时返回或抛错，后者吞掉取消后才交出局部结果
- **THEN** 原 invocation 已失去推进资格，父输入按既定失败或停止原因收尾；迟到结果不提交新候选、阶段或外部派发，冷开零执行、显式恢复沿原事实处理

#### Scenario: 调查持有子项时执行授权不明
- **WHEN** 本 invocation 的调查已创建仍在等待的 child，随后执行资格变为 authorization-unavailable
- **THEN** 父输入保持 blocked 检查点及原子项持久事实，本 invocation 及其后代的本地等待有限退出；迟到结果不追加请求、反馈、证据或候选，冷开零执行，显式恢复不复用旧进程资格

## MODIFIED Requirements

### Requirement: 程序控制的单次流程

workflow SHALL 每个分支只接纳一次外部输入，由程序决定阶段推进；仅调查需要时创建 conversation，不创建主 conversation，不接纳中途用户输入。初始分支接纳业务正文；timeline 新分支只允许显式续行。程序调查可创建受监督后代；同一 advance 可由宿主原生异步组合等待不同稳定 key 调查，各自独立推进、Session 串行提交，父调查只有在后代收尾与候选校验后交付。

#### Scenario: 工作流执行中追加输入
- **WHEN** 调用方对已接纳业务输入的同一分支提交不同的新 requestId
- **THEN** 服务拒绝该输入，不将其解释为后续 turn 或新增阶段；原 ID 重试仍按共享幂等规则返回原视图

#### Scenario: 分支续行不复活原结果
- **WHEN** 原 workflow 已收尾，调用方 rewind 后显式接纳新分支的续行
- **THEN** 新 submission 从所选检查点推进，原 submission 的成功、失败或取消状态保持不变；不重新调用 initial 或重写原输入

#### Scenario: 同阶段多项调查
- **WHEN** 宿主组合多个不同稳定 key 的 investigate
- **THEN** 各自拥有独立对话与额度，外部等待可重叠，候选按最新检查点合并；不会为此新增业务输入或主 conversation

### Requirement: end 独占批次并保留全部配对

end SHALL 独占一个工具批次。服务 SHALL 在该批次任何工具派发前识别混合或多个 end，为每个已接纳调用提交明确未执行的错误回执，不执行该批次的外部动作，也不静默遗漏调用；后续纠正仍消耗原额度。其他工具批次缺省串行，宿主显式声明 `limits.maxConcurrentTools` 时按 [tool-conversations](../../../../specs/tool-conversations/spec.md) 的有界分组、持久派发和原序回执合同执行。

#### Scenario: end 与取证工具出现在同一批次
- **WHEN** 模型同时请求 end 和一个普通本机或 MCP 工具
- **THEN** 两个调用均取得未执行错误回执，不产生候选成功或外部工具副作用，模型可在原额度内纠正

#### Scenario: 同批提出多个 end
- **WHEN** 模型在同一批次提交多个 end 候选
- **THEN** 全部按无效批次配对收尾，不选择第一个或最后一个候选作为成功
