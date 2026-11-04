<!-- 2026-11-02 口径裁决:本文件为会话外独立审查,不知悉会话内已确认的三层模型(projection=LLM 上下文/surface=用户视图)、LLM 实现零库约束与 skill 占位否决;凡与冲突处以会话内口径为准,相关回退已执行。 -->
# 独立补盲审查

审查基线为用户完成重整后的 arch_example，依据当前文件、共同合同、既有 Python 实现及本对话明确的目标。先前评审票数和临时目录材料作为历史参考，不作为推翻用户要求或新增合同的依据。本轮只调整示例和文档。

## 发现与处置

| 优先级 | 独立发现 | 风险与本轮处置 |
|---|---|---|
| P1 | SDK/宿主边界写在首段，但根图仍把 HTTP/SSE 画为内部交付层，公开错误与观察说明仍以 POST/连接为主语 | 统一为原生方法、异常与异步流。宿主负责认证、网络包装、监听和部署生命周期。SDK 内 authorize、当前来源检查、取消与显式恢复继续保留 |
| P1 | 根树声称唯一 driver 已归 execution，实际没有 driver.py；session 文档仍引用删除的文件 | 补 execution/driver 空文件和说明，明确主工作驱动与独立 child 任务的关系。admission、timer 和恢复仅在持久资格成立后请求推进 |
| P1 | definitions 声称持有作者合同，四类 definition 与 Tool/Conversation 声明仍散在执行目录 | 移到 definitions，包根导出必要类型。WorkflowContext 的方法仍归执行模块。分开公开定义与行为的实现依赖 |
| P1 | 最终确认 usage 的写入规则仍放只读 projection | 移到 core/model/usage_confirmation，projection/usage 仅聚合原 attempt。数值与 finalFields 仍按同一批次采用 |
| P1 | 先前评审将系统 SKILL 目标降级并恢复 knowledge 方向 | 按用户授权恢复 skill 与系统 ToolCall 的空占位。恢复与快照合同尚待设计，不能宣称已有交付，也不能用旧合同否决已确定的新目标 |
| P2 | 总图混用 surface/projection，声明字节级 KV 前缀为已实现跨语言不变量 | 使用实际 projection 命名。冻结请求不变是正确性要求，稳定提示顺序是优化方向；provider KV 命中不作保证 |
| P2 | records/turn 与运行态 turn、checkpoint 与执行 checkpoint 有同名但未解释的所有者 | 文档区分持久形状与当前运行资格/采用方法。records 不持异步任务，execution 不持第二份 Journal |
| P2 | 68 篇文档含共 179 条失效本地路径，缺模块入口，并依赖 /tmp 的唯一评审材料 | 修复迁移引用，补模块 README，重新生成目录索引，相关评审结论在本文件可读 |
| P2 | 四个 Python 占位含注释，违背此前要求的空文件形态 | 确认无可执行实现后清空，继续逐文件旁置 Markdown |
| P2 | llm 文档把当前未使用官方模型 SDK 写成“零第三方 SDK”架构约束 | 恢复依据协议保真度选择标准 runtime 或官方 SDK 的边界 |

## 需实施前澄清，当前未修改 SDK

现有根合同及语言包仍暴露或描述 HTTP 适配。新定位要求 SDK 提供原生入口，需在下一共同 change 中调整公开导出、HTTP 专属依赖、测试分层和消费方迁移。HTTP 状态不应在目标 SDK 的错误决策中承担核心语义，当前实现仍有 status 字段，不能把目标文档误当作已删除该字段。

steer 的接纳、幂等、目标已结束的竞争策略，系统 SKILL 的字段和目录变更策略，以及 extra model 协议均不得由此审查自行补成公开 API。两类输入队列的参考边界继续用于目标设计，followUp 的现行 FIFO 和已接纳输入身份仍以合同为准。

## 反例检查

1. 使用方不建立网络连接，直接创建 runtime、session、submit、wait/watch，仍应得到完整的执行和恢复能力。
2. 消费方取消某个观察任务，只结束该迭代，业务仍继续；明确 session.cancel 才记录停止。
3. child 等待期间模型/工具许可为一，observe 释放派发许可，child 仍可完成。
4. 相同 requestId 并发提交返回原工作，迟到结果不能覆盖取消，close 等待受控 I/O 再释放卷。
5. 同一个 call 已有 evidence 而 receipt 缺失，恢复只补原回执，不发第二次外部动作。
6. usage 未最终确认或字段缺失时，统计保留未知，查询不补写账本。
7. 同一技能已加载的事实和当前是否可继续向模型发送其正文，是两个不同判定。

以上为文档与结构审查，SDK 运行验证没有在本轮执行。

## 本轮检查结果

调整后 147 个 Python 占位全部为 0 字节，1,422 条本地文档链接及现有章节锚点通过检查。目录索引按磁盘重建。仅 arch_example 内有写入，未执行 SDK 测试、构建或发布。此数字表示文档和骨架校验，不替代运行时验证。
