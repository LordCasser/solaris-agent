# Pi Durable：提示词、扩展与运行契约的源码笔记

研究日期：2026-10-15；固定提交：`9a3ca68bda4db67efc506ec114bffe64635e8569`。当前 package.json 标示 1.2.0。本文是静态源码阅读，未运行测试；不要把它与历史报告的 42705224 快照混为一版。

## 1. 对象与依赖先分清

Pi Durable 是独立 harness 包；它使用 pi-ai 接模型，并引用 `@earendil-works/chord`。它自己的 extension registry 不等于 Cordis 插件框架。入口依赖见 [packages/durable/package.json](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/package.json)，包定位见 [packages/durable/README.md](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/README.md#L1-L20)。

`defineExtension` 是返回传入对象的类型辅助函数，本身不执行插件或建立隔离。实际安装与组合分别在 RegistryImpl 和 resolveAgent。见 [packages/durable/src/harness/define.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/define.ts#L5-L43)。

## 2. 提示词的完整组装路径

1. conversation 的 AgentState 保存扩展选择、工具过滤、instructions、model 等配置；resolveAgent 从 registry snapshot 取得实现。
2. 先按扩展顺序收集工具与 section。同名工具/section 后出现者替换前者；Map 的值替换不自动把该 key 移到末尾。
3. 再应用所有选中扩展的 wraps，装饰已胜出的工具或 section。wrapper 改名或抛错时，目标从本次组合删除并报告；没有目标则不做事。
4. 对工具应用过滤，并区分给模型暴露的工具、工具内部可调用项与 deferred 工具。最后追加 conversation instructions section。

实现：[packages/durable/src/harness/agent.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts#L182-L314)。这说明“安装”“选中”“模型可见”“内部可调用”不是同一个集合。

Generation 的 prepare 阶段读取当前 context，重放之前的 system sections，取得 env，再渲染新的 desired sections，计算需写入的 SystemEntry。模型请求准备时固定的 agent/settings 不在同一次请求途中任意重组。实现：[packages/durable/src/harness/generation.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L120-L180)。

### Section 是什么

一个 section 包含 key、render 和可选 tag。render 可以按当前会话、环境、已显示内容与只读状态计算文本。默认输出 XML 风格标签；tag=false 直接用文本。返回 undefined 表示不贡献此段。渲染抛错且并非取消时，保留之前显示的段落并报告；取消则继续传播错误。实现：[packages/durable/src/harness/prompt.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/prompt.ts#L8-L48)。

### 如何记住提示词变化

planSystemEntries 对 replay 后的内容与目标内容作差异：值变化、null 删除、工具声明增删；如果只做最小更新无法维持目标顺序，则删后重加。遇到 context head 后尚无 system baseline 时会建立完整 baseline。变化成为 transcript 的系统事实，不是仅覆盖一个内存字符串。实现：[packages/durable/src/harness/prompt.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/prompt.ts#L54-L158)。

**边界**：这证明了 harness 的变更记录与重放机制，不证明所有模型 provider 都原生支持中途 system/tool patch，也不证明任意改动都保留 KV cache。实际请求编码和缓存效果应另核对所选 provider；官方博客也把缓存描述限定于支持该能力的模型。

## 3. Registry 可插拔到底到哪一步

RegistryImpl.install 同名扩展替换原位置，新扩展追加；uninstall 按扩展名移除。先构造/校验新的 RegistryState，成功后同步发布并通知 listener。已经取出的 snapshot 是独立发布状态。一个 extension 内的工具名和 section key 必须唯一；section key 有格式约束且 instructions key 保留。所有自定义 task 名必须全 registry 唯一，内建 generation/tool/compaction task 不可替换。

实现：[packages/durable/src/harness/registry.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/registry.ts#L9-L114)。

因此，Pi 的主要热替换原语是**实现注册表的原子替换和运行边界选择**，不是任意重写执行栈。删除扩展也不能被解释成自动完成全部外部资源清理；需要核对正在执行的工具、缺失 task definition、存储恢复和自定义外部资源的各自合同。示例定位：[packages/durable/test/examples/10-registry-reload.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/10-registry-reload.ts)、[packages/durable/test/examples/31-reload-and-restart.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/31-reload-and-restart.ts)。

## 4. Hooks 与恢复

Hooks 挂在有名字的 task 定义上；beforeTool 可改参数或阻止调用，第一项 block 生效，异常也阻止调用。afterTool 可变换结果；onYield 可使运行继续；普通观察型 hook 的执行方式不同，不能统一概括为一个 middleware 函数。

接口：[packages/durable/src/harness/types.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L744-L812)；实际工具入口：[packages/durable/src/harness/tool.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/tool.ts#L108-L185)。

工具的 intent 在 execute 前记录；恢复是否可重跑要遵守工具 replay 合同。审批类 hook 可用 task memo 保存决定，但“审批回答被记住”与“外部部署恰好一次”没有逻辑等价关系。付款/部署一类外部操作仍需自身幂等键或查询对账。

## 5. Plan 与 Document 的具体实现

当前 27-plan-mode 示例：PlanDoc 为 conversation scope，数据只有 steps:string[]，history=rewindable、fork=asOf。submit_plan 在事务里写 steps，并返回 terminate；进入计划模式只给 read 与 submit_plan，离开模式清除扩展/工具覆盖，宿主再提交 Go ahead。没有内建 step owner、依赖图、批准版本或执行进度状态机。见 [packages/durable/test/examples/27-plan-mode.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/27-plan-mode.ts#L26-L110)。

Document 的定义、地址、scope、版本与 materialization 在 [packages/durable/src/documents.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/documents.ts)；可运行示例见 [packages/durable/test/examples/01-documents.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/01-documents.ts)。写 Doc、将 Doc 投影为模型 section、将 Doc 订阅给 UI 是三个接线动作，不能省略后两个就声称“模型/UI自动共享状态”。

## 6. 主 Agent / Subagent / Task

Subagent 示例用一个工具 task 创建拥有的 child conversation，再向它投递输入并等待；Task 不是 Subagent，Plan step 也没有自动变成 Task。前台例子：[packages/durable/test/examples/22-subagent-foreground.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/22-subagent-foreground.ts)。长期后台示例把子会话生命周期与消息回报拆开：[packages/durable/test/examples/23-subagent-background.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/23-subagent-background.ts)。

必须分别读 ownership（生命周期与取消传播）、waiting.on（当前阶段依赖）和应用授权（谁能发消息/改配置/停止）。拥有但未等待的工作是否必须收尾，与当前 wait 子集不同；后台工作不应被理解成“忘记 await 即可”。底层实现入口：[packages/durable/src/harness/task-graph.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/task-graph.ts)、[packages/durable/src/harness/scheduler.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts)；历史深析另见原报告，本文不宣称把新版 scheduler 全量重新审计过。

## 7. 可复核材料与未验证项

建议执行（本轮未执行）：15-system-prompt、10-registry-reload、27-plan-mode、30-tool-override、31-reload-and-restart 示例及相关测试。需要独立复验的故障：渲染错误/取消、wrapper 错误、卸载在途工具、缺 task definition 后恢复、旧实现对新 state 的兼容、provider 不支持 system patch。

对 Solaris 的启发是“能力贡献可追溯、模型输入可重建、工具实现可按边界替换”，不是已决定直接采用此 TypeScript runtime。
