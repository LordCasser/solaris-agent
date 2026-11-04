# 异步 ReAct Harness 完整架构设计

基于 DeepSeek Harness 源码 · 包含三层控制、Turn/Step 生命周期、异步推理、并行工具调度、Subagent 协作与故障恢复

## 一、总体设计原则

我建议保留 DeepSeek Harness 的核心思想，但要明确区分两种架构：

- DeepSeek Harness 已实现的架构：单 Agent 顺序推理、多个 Agent 并发运行、同一 Step 内安全工具并发执行。
- 可进一步扩展的架构：允许同一任务中的多个推理分支异步执行、独立产生结果，最终通过依赖关系和确定性的合并机制汇总。

两种架构共享一个基本原则：

执行可以并发，历史提交必须受控；消息可以随时到达，但不允许任意修改正在运行的模型请求。

### 1.1 总体架构

\#chatgpt-mermaid-\_r_106\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_106\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_106\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_106\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_106\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_106\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_106\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_106\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_106\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_106\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_106\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_106\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_106\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_106\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_106\_ p{margin:0;}#chatgpt-mermaid-\_r_106\_ .label{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_106\_ .cluster-label text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_106\_ .cluster-label span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_106\_ .cluster-label span p{background-color:transparent;}#chatgpt-mermaid-\_r_106\_ .label text,#chatgpt-mermaid-\_r_106\_ span{fill:rgb(237, 237, 237);color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_106\_ .node rect,#chatgpt-mermaid-\_r_106\_ .node circle,#chatgpt-mermaid-\_r_106\_ .node ellipse,#chatgpt-mermaid-\_r_106\_ .node polygon,#chatgpt-mermaid-\_r_106\_ .node path{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_106\_ .rough-node .label text,#chatgpt-mermaid-\_r_106\_ .node .label text,#chatgpt-mermaid-\_r_106\_ .image-shape .label,#chatgpt-mermaid-\_r_106\_ .icon-shape .label{text-anchor:middle;}#chatgpt-mermaid-\_r_106\_ .node .katex path{fill:#000;stroke:#000;stroke-width:1px;}#chatgpt-mermaid-\_r_106\_ .rough-node .label,#chatgpt-mermaid-\_r_106\_ .node .label,#chatgpt-mermaid-\_r_106\_ .image-shape .label,#chatgpt-mermaid-\_r_106\_ .icon-shape .label{text-align:center;}#chatgpt-mermaid-\_r_106\_ .node.clickable{cursor:pointer;}#chatgpt-mermaid-\_r_106\_ .root .anchor path{fill:rgb(175, 175, 175)!important;stroke-width:0;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_106\_ .arrowheadPath{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_106\_ .edgePath .path{stroke:rgb(175, 175, 175);stroke-width:1px;}#chatgpt-mermaid-\_r_106\_ .flowchart-link{stroke:rgb(175, 175, 175);fill:none;}#chatgpt-mermaid-\_r_106\_ .edgeLabel{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_106\_ .edgeLabel p{background-color:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_106\_ .edgeLabel rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_106\_ .labelBkg{background-color:rgba(14, 14, 14, 0.5);}#chatgpt-mermaid-\_r_106\_ .cluster rect{fill:rgb(48, 48, 48);stroke:rgba(255, 255, 255, 0.15);stroke-width:1px;}#chatgpt-mermaid-\_r_106\_ .cluster text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_106\_ .cluster span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_106\_ div.mermaidTooltip{position:absolute;text-align:center;max-width:200px;padding:2px;font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:12px;background:rgb(48, 48, 48);border:1px solid rgba(255, 255, 255, 0.15);border-radius:2px;pointer-events:none;z-index:100;}#chatgpt-mermaid-\_r_106\_ .flowchartTitleText{text-anchor:middle;font-size:18px;fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_106\_ rect.text{fill:none;stroke-width:0;}#chatgpt-mermaid-\_r_106\_ .icon-shape,#chatgpt-mermaid-\_r_106\_ .image-shape{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_106\_ .icon-shape p,#chatgpt-mermaid-\_r_106\_ .image-shape p{background-color:rgb(14, 14, 14);padding:2px;}#chatgpt-mermaid-\_r_106\_ .icon-shape .label rect,#chatgpt-mermaid-\_r_106\_ .image-shape .label rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_106\_ .label-icon{display:inline-block;height:1em;overflow:visible;vertical-align:-0.125em;}#chatgpt-mermaid-\_r_106\_ .node .label-icon path{fill:currentColor;stroke:revert;stroke-width:revert;}#chatgpt-mermaid-\_r_106\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_106\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_106\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_106\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_106\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_106\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_106\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_106\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_106\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_106\_ .node text{font-size:14px;font-weight:600;letter-spacing:normal;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_106\_ .edgeLabels text{font-size:13px;font-weight:600;letter-spacing:-0.08px;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_106\_ .node tspan[font-weight="normal"],#chatgpt-mermaid-\_r_106\_ .edgeLabels tspan[font-weight="normal"]{font-weight:600;}#chatgpt-mermaid-\_r_106\_ .edgeLabel .label rect{opacity:1;rx:13px;ry:13px;fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-width:1px;}#chatgpt-mermaid-\_r_106\_ .node rect,#chatgpt-mermaid-\_r_106\_ .node circle,#chatgpt-mermaid-\_r_106\_ .node ellipse,#chatgpt-mermaid-\_r_106\_ .node polygon,#chatgpt-mermaid-\_r_106\_ .node path{fill:rgb(0, 40, 77);stroke:rgba(255, 255, 255, 0.1);stroke-width:1px;}#chatgpt-mermaid-\_r_106\_ .node rect{rx:16px;ry:16px;}#chatgpt-mermaid-\_r_106\_ .mermaid-decision .label-container{fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-dasharray:2,2;}#chatgpt-mermaid-\_r_106\_ .edgePaths .flowchart-link{stroke:rgb(175, 175, 175);stroke-width:1px;stroke-linecap:round;stroke-linejoin:round;}#chatgpt-mermaid-\_r_106\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_106\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}异步 Agent Runtime控制平面Agent DriverTurn / Step 状态机LLM Request SchedulerTool ExecutorBounded Pool + BarriersSubagent ManagerChild Agent Drivers① Execution ControlStart · Cancel · Quiescence② Delivery ControlFollowup · Steer · Inject③ History ControlEvent Log · Projection ·SnapshotUser / SDK / Hooks / OtherAgentsControl APISession Persistence独立 Agent / Session

这三个控制层不是三个必须独立部署的服务，而是三个职责独立的逻辑边界。在单进程实现中，可以由同一个 Agent Runtime 组合。

同时要区分两个层面：

- Control Plane：管理什么时候执行、怎样接收任务、哪些状态可以提交和恢复。
- Execution Plane：实际调用模型、运行工具、启动 Subagent、管理并发。

这样不会把任务调度、模型推理、消息队列和历史持久化全部塞进一个 ReAct `while` 循环。

## 二、三层控制架构

### 2.1 第一层：Execution Control（执行控制层）

职责：控制 Agent 的执行生命周期，而不是修改消息内容。

建议提供以下核心操作：

| API                     | 语义            | 作用范围       |
| ----------------------- | ------------- | ---------- |
| `start()` / `wake()`    | 启动或唤醒 Driver  | Agent      |
| `cancel(cause, policy)` | 取消当前活动执行      | 当前 Turn    |
| `whenIdle()`            | 等待 Agent 完全停稳 | Agent      |
| `dispose()`             | 关闭 Agent 及其资源 | Agent 生命周期 |

DeepSeek Harness 当前通过 `wakeDriver()`、`cancel()`、`whenIdle()` 实现这些能力。

[源码：agent.ts — Execution Lifecycle](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/agent-loop/src/agent.ts?utm_source=chatgpt.com#L191-L281)

建议状态机保持为：

\#chatgpt-mermaid-\_r_10h\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_10h\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_10h\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_10h\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_10h\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_10h\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_10h\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_10h\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_10h\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_10h\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_10h\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_10h\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_10h\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_10h\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_10h\_ p{margin:0;}#chatgpt-mermaid-\_r_10h\_ defs [id$="-barbEnd"]{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_10h\_ g.stateGroup text{fill:rgb(31, 78, 148);stroke:none;font-size:10px;}#chatgpt-mermaid-\_r_10h\_ g.stateGroup text{fill:rgb(237, 237, 237);stroke:none;font-size:10px;}#chatgpt-mermaid-\_r_10h\_ g.stateGroup .state-title{font-weight:bolder;fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_10h\_ g.stateGroup rect{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_10h\_ g.stateGroup line{stroke:rgb(175, 175, 175);stroke-width:1;}#chatgpt-mermaid-\_r_10h\_ .transition{stroke:rgb(175, 175, 175);stroke-width:1;fill:none;}#chatgpt-mermaid-\_r_10h\_ .stateGroup .composit{fill:transparent;border-bottom:1px;}#chatgpt-mermaid-\_r_10h\_ .stateGroup .alt-composit{fill:#e0e0e0;border-bottom:1px;}#chatgpt-mermaid-\_r_10h\_ .state-note{stroke:rgb(58, 132, 63);fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_10h\_ .state-note text{fill:rgb(237, 237, 237);stroke:none;font-size:10px;}#chatgpt-mermaid-\_r_10h\_ .stateLabel .box{stroke:none;stroke-width:0;fill:rgb(19, 33, 54);opacity:0.5;}#chatgpt-mermaid-\_r_10h\_ .edgeLabel .label rect{fill:rgb(19, 33, 54);opacity:0.5;}#chatgpt-mermaid-\_r_10h\_ .edgeLabel{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_10h\_ .edgeLabel p{background-color:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_10h\_ .edgeLabel rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_10h\_ .edgeLabel .label text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_10h\_ .label div .edgeLabel{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_10h\_ .stateLabel text{fill:rgb(237, 237, 237);font-size:10px;font-weight:bold;}#chatgpt-mermaid-\_r_10h\_ .node circle.state-start{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_10h\_ .node .fork-join{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_10h\_ .node circle.state-end{fill:rgb(31, 78, 148);stroke:transparent;stroke-width:1.5;}#chatgpt-mermaid-\_r_10h\_ .end-state-inner{fill:transparent;stroke-width:1.5;}#chatgpt-mermaid-\_r_10h\_ .node rect{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_10h\_ .node polygon{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_10h\_ [id$="-barbEnd"]{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_10h\_ .statediagram-cluster rect{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_10h\_ .cluster-label,#chatgpt-mermaid-\_r_10h\_ .nodeLabel{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_10h\_ .statediagram-cluster rect.outer{rx:5px;ry:5px;}#chatgpt-mermaid-\_r_10h\_ .statediagram-state .divider{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_10h\_ .statediagram-state .title-state{rx:5px;ry:5px;}#chatgpt-mermaid-\_r_10h\_ .statediagram-cluster.statediagram-cluster .inner{fill:transparent;}#chatgpt-mermaid-\_r_10h\_ .statediagram-cluster.statediagram-cluster-alt .inner{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_10h\_ .statediagram-cluster .inner{rx:0;ry:0;}#chatgpt-mermaid-\_r_10h\_ .statediagram-state rect.basic{rx:5px;ry:5px;}#chatgpt-mermaid-\_r_10h\_ .statediagram-state rect.divider{stroke-dasharray:10,10;fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_10h\_ .note-edge{stroke-dasharray:5;}#chatgpt-mermaid-\_r_10h\_ .statediagram-note rect{fill:rgb(48, 48, 48);stroke:rgb(58, 132, 63);stroke-width:1px;rx:0;ry:0;}#chatgpt-mermaid-\_r_10h\_ .statediagram-note rect{fill:rgb(48, 48, 48);stroke:rgb(58, 132, 63);stroke-width:1px;rx:0;ry:0;}#chatgpt-mermaid-\_r_10h\_ .statediagram-note text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_10h\_ .statediagram-note .nodeLabel{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_10h\_ .statediagram .edgeLabel{color:red;}#chatgpt-mermaid-\_r_10h\_ [id$="-dependencyStart"],#chatgpt-mermaid-\_r_10h\_ [id$="-dependencyEnd"]{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);stroke-width:1;}#chatgpt-mermaid-\_r_10h\_ .statediagramTitleText{text-anchor:middle;font-size:18px;fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].statediagram-cluster rect{fill:rgb(19, 33, 54);stroke:url(#chatgpt-mermaid-\_r_10h\_-gradient);stroke-width:1;}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].statediagram-cluster rect.outer{rx:5px;ry:5px;filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_10h\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_10h\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_10h\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_10h\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_10h\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_10h\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_10h\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_10h\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}IdleRunningMaintenanceCancellingDisposedwake / 有待执行输入setup / restore完成cancel收敛完成没有剩余任务下一 Turndisposecancel + drain + dispose

逻辑状态机：源码中的主要 Phase 是 idle、running、maintenance；Cancelling 作为 `running + aborted signal` 的派生状态，Disposed 属于生命周期终态。并非所有图中状态都是源码独立的枚举值。

这里有四条重要不变量：

1. 一个 Agent 同时至多存在一个活动 Turn Driver。
2. 取消是协作式的，不能假定 `cancel()` 返回时执行已经停止。
3. 已开始的工具需要结算或进入明确的取消结果状态后，才能关闭当前 Step。
4. 一个新 Turn 不得与同一 Agent 尚未收敛的旧 Turn 同时修改 Session 历史。

这里的限制是每个 Agent 的控制权唯一，不是整个系统一次只能运行一个 Agent。

### 2.2 第二层：Delivery Control（消息投递层）

职责：决定新消息何时进入模型上下文，而不是决定当前模型必须立即停止。

DeepSeek Harness 的三个投递 API 正好对应三种语义。

| API                 | 投递位置        | 行为                   | 常见用途       |
| ------------------- | ----------- | -------------------- | ---------- |
| `followup(message)` | `next-turn` | 等待下一个 Turn           | 新任务、排队任务   |
| `steer(message)`    | `next-step` | 当前 Turn 下一安全 Step 注入 | 修改要求、改变方向  |
| `inject(message)`   | `next-step` | 注入但不主动唤醒             | 环境变化、后台上下文 |

对于当前 Turn 已经取消的情况，`steer()` 等具有唤醒语义的投递会退化为下一 Turn 的输入，避免把新消息送入已经中止的计算过程。

这意味着：

Steer 是延迟生效的控制输入，不是 Interrupt。

投递层建议把两个队列作为核心数据结构：

```
interface AgentInbox {
  nextTurn: UserMessage[]
  nextStep: UserMessage[]
}
```

当一个 Turn 开始：

```
claim('next-turn')
```

实际会认领所有待处理的 `next-step` 输入，以及一个 `next-turn` 输入。

当同一个 Turn 继续下一个 Step：

```
claim('next-step')
```

则只认领等待 Step 边界的消息。

这与 DeepSeek Harness 的 `ReactLoopInbox.claim()` 相符。

[源码：inbox.ts — Durable Inbox](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/agent-loop/src/inbox.ts?utm_source=chatgpt.com#L103-L114)

有一个非常关键的设计点：投递成功和模型已经消费消息，是两个不同的事件。

例如：

```
Message Accepted
      ↓
Inbox Queued
      ↓
Inbox Claimed
      ↓
Pre-Step Admission
      ↓
Message Committed to History
      ↓
LLM Request
```

`Inbox Claimed` 不能直接等同于 `Message Committed`。如果中间发生取消，消息可能已经离开队列，但还没有进入模型历史。

DeepSeek Harness 的取消测试已经专门覆盖了这种情况。

### 2.3 第三层：History Control（历史控制层）

职责：维护 Agent 的可重建状态、消息因果关系和模型可见上下文。

建议把 Session 作为逻辑事实源（Source of Truth），不要将内存里的 `messages[]` 作为唯一权威状态。

核心设计为：

\#chatgpt-mermaid-\_r_11j\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_11j\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_11j\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_11j\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_11j\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_11j\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_11j\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_11j\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_11j\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_11j\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_11j\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_11j\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_11j\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_11j\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_11j\_ p{margin:0;}#chatgpt-mermaid-\_r_11j\_ .label{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_11j\_ .cluster-label text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_11j\_ .cluster-label span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_11j\_ .cluster-label span p{background-color:transparent;}#chatgpt-mermaid-\_r_11j\_ .label text,#chatgpt-mermaid-\_r_11j\_ span{fill:rgb(237, 237, 237);color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_11j\_ .node rect,#chatgpt-mermaid-\_r_11j\_ .node circle,#chatgpt-mermaid-\_r_11j\_ .node ellipse,#chatgpt-mermaid-\_r_11j\_ .node polygon,#chatgpt-mermaid-\_r_11j\_ .node path{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_11j\_ .rough-node .label text,#chatgpt-mermaid-\_r_11j\_ .node .label text,#chatgpt-mermaid-\_r_11j\_ .image-shape .label,#chatgpt-mermaid-\_r_11j\_ .icon-shape .label{text-anchor:middle;}#chatgpt-mermaid-\_r_11j\_ .node .katex path{fill:#000;stroke:#000;stroke-width:1px;}#chatgpt-mermaid-\_r_11j\_ .rough-node .label,#chatgpt-mermaid-\_r_11j\_ .node .label,#chatgpt-mermaid-\_r_11j\_ .image-shape .label,#chatgpt-mermaid-\_r_11j\_ .icon-shape .label{text-align:center;}#chatgpt-mermaid-\_r_11j\_ .node.clickable{cursor:pointer;}#chatgpt-mermaid-\_r_11j\_ .root .anchor path{fill:rgb(175, 175, 175)!important;stroke-width:0;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_11j\_ .arrowheadPath{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_11j\_ .edgePath .path{stroke:rgb(175, 175, 175);stroke-width:1px;}#chatgpt-mermaid-\_r_11j\_ .flowchart-link{stroke:rgb(175, 175, 175);fill:none;}#chatgpt-mermaid-\_r_11j\_ .edgeLabel{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_11j\_ .edgeLabel p{background-color:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_11j\_ .edgeLabel rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_11j\_ .labelBkg{background-color:rgba(14, 14, 14, 0.5);}#chatgpt-mermaid-\_r_11j\_ .cluster rect{fill:rgb(48, 48, 48);stroke:rgba(255, 255, 255, 0.15);stroke-width:1px;}#chatgpt-mermaid-\_r_11j\_ .cluster text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_11j\_ .cluster span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_11j\_ div.mermaidTooltip{position:absolute;text-align:center;max-width:200px;padding:2px;font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:12px;background:rgb(48, 48, 48);border:1px solid rgba(255, 255, 255, 0.15);border-radius:2px;pointer-events:none;z-index:100;}#chatgpt-mermaid-\_r_11j\_ .flowchartTitleText{text-anchor:middle;font-size:18px;fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_11j\_ rect.text{fill:none;stroke-width:0;}#chatgpt-mermaid-\_r_11j\_ .icon-shape,#chatgpt-mermaid-\_r_11j\_ .image-shape{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_11j\_ .icon-shape p,#chatgpt-mermaid-\_r_11j\_ .image-shape p{background-color:rgb(14, 14, 14);padding:2px;}#chatgpt-mermaid-\_r_11j\_ .icon-shape .label rect,#chatgpt-mermaid-\_r_11j\_ .image-shape .label rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_11j\_ .label-icon{display:inline-block;height:1em;overflow:visible;vertical-align:-0.125em;}#chatgpt-mermaid-\_r_11j\_ .node .label-icon path{fill:currentColor;stroke:revert;stroke-width:revert;}#chatgpt-mermaid-\_r_11j\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_11j\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_11j\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_11j\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_11j\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_11j\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_11j\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_11j\_ .node text{font-size:14px;font-weight:600;letter-spacing:normal;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_11j\_ .edgeLabels text{font-size:13px;font-weight:600;letter-spacing:-0.08px;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_11j\_ .node tspan[font-weight="normal"],#chatgpt-mermaid-\_r_11j\_ .edgeLabels tspan[font-weight="normal"]{font-weight:600;}#chatgpt-mermaid-\_r_11j\_ .edgeLabel .label rect{opacity:1;rx:13px;ry:13px;fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-width:1px;}#chatgpt-mermaid-\_r_11j\_ .node rect,#chatgpt-mermaid-\_r_11j\_ .node circle,#chatgpt-mermaid-\_r_11j\_ .node ellipse,#chatgpt-mermaid-\_r_11j\_ .node polygon,#chatgpt-mermaid-\_r_11j\_ .node path{fill:rgb(0, 40, 77);stroke:rgba(255, 255, 255, 0.1);stroke-width:1px;}#chatgpt-mermaid-\_r_11j\_ .node rect{rx:16px;ry:16px;}#chatgpt-mermaid-\_r_11j\_ .mermaid-decision .label-container{fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-dasharray:2,2;}#chatgpt-mermaid-\_r_11j\_ .edgePaths .flowchart-link{stroke:rgb(175, 175, 175);stroke-width:1px;stroke-linecap:round;stroke-linejoin:round;}#chatgpt-mermaid-\_r_11j\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_11j\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}Append-only Session EventsEvent LogHistory / Surface ProjectionInbox ProjectionTurn / Step ProjectionModel Selection ProjectionderiveMessages()LLM Request ContextCheckpoint / Resume / CrashRepair

对于历史，应区分三个不同的对象。

| 对象              | 作用                  | 生命周期  |
| --------------- | ------------------- | ----- |
| Event Log       | 记录发生过的事实与控制转换       | 持久、追加 |
| Projection      | 从事件推导当前状态           | 可重建   |
| Request Context | 将历史、提示词和工具声明组装成模型输入 | 单次请求  |

Event Log 不仅记录聊天消息，还应记录 Turn/Step 边界、工具调用、工具结果、队列变更、请求配置与取消结果。

例如：

```
seq=100  agent/inbox/spliced  +message-A
seq=101  turn/start          turn=7
seq=102  agent/inbox/spliced  claim-A
seq=103  step/start          turn=7, step=1
seq=104  user/message        message-A
seq=105  assistant/message   model response
seq=106  tool/call           call-X
seq=107  tool/result         result-X
seq=108  step/end            step=1
seq=109  step/start          turn=7, step=2
seq=110  assistant/message   final response
seq=111  step/end            step=2
seq=112  turn/end            completed
```

这是逻辑示例，实际实现还会记录请求头、流式 Attempt、运行时上下文和其他扩展事件。

第三层不应控制工具究竟何时执行，但必须约束哪些结果能够合法地提交到历史。

这也是后续支持异步 Subagent、并行推理、取消恢复时最重要的基础。

## 三、Turn / Step / Attempt / Tool Call 的精确定义

这是整个架构中最容易设计错误的部分。

我建议将执行层级定义为：

\#chatgpt-mermaid-\_r_12l\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_12l\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_12l\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_12l\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_12l\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_12l\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_12l\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_12l\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_12l\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_12l\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_12l\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_12l\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_12l\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_12l\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_12l\_ p{margin:0;}#chatgpt-mermaid-\_r_12l\_ .label{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_12l\_ .cluster-label text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_12l\_ .cluster-label span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_12l\_ .cluster-label span p{background-color:transparent;}#chatgpt-mermaid-\_r_12l\_ .label text,#chatgpt-mermaid-\_r_12l\_ span{fill:rgb(237, 237, 237);color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_12l\_ .node rect,#chatgpt-mermaid-\_r_12l\_ .node circle,#chatgpt-mermaid-\_r_12l\_ .node ellipse,#chatgpt-mermaid-\_r_12l\_ .node polygon,#chatgpt-mermaid-\_r_12l\_ .node path{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_12l\_ .rough-node .label text,#chatgpt-mermaid-\_r_12l\_ .node .label text,#chatgpt-mermaid-\_r_12l\_ .image-shape .label,#chatgpt-mermaid-\_r_12l\_ .icon-shape .label{text-anchor:middle;}#chatgpt-mermaid-\_r_12l\_ .node .katex path{fill:#000;stroke:#000;stroke-width:1px;}#chatgpt-mermaid-\_r_12l\_ .rough-node .label,#chatgpt-mermaid-\_r_12l\_ .node .label,#chatgpt-mermaid-\_r_12l\_ .image-shape .label,#chatgpt-mermaid-\_r_12l\_ .icon-shape .label{text-align:center;}#chatgpt-mermaid-\_r_12l\_ .node.clickable{cursor:pointer;}#chatgpt-mermaid-\_r_12l\_ .root .anchor path{fill:rgb(175, 175, 175)!important;stroke-width:0;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_12l\_ .arrowheadPath{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_12l\_ .edgePath .path{stroke:rgb(175, 175, 175);stroke-width:1px;}#chatgpt-mermaid-\_r_12l\_ .flowchart-link{stroke:rgb(175, 175, 175);fill:none;}#chatgpt-mermaid-\_r_12l\_ .edgeLabel{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_12l\_ .edgeLabel p{background-color:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_12l\_ .edgeLabel rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_12l\_ .labelBkg{background-color:rgba(14, 14, 14, 0.5);}#chatgpt-mermaid-\_r_12l\_ .cluster rect{fill:rgb(48, 48, 48);stroke:rgba(255, 255, 255, 0.15);stroke-width:1px;}#chatgpt-mermaid-\_r_12l\_ .cluster text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_12l\_ .cluster span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_12l\_ div.mermaidTooltip{position:absolute;text-align:center;max-width:200px;padding:2px;font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:12px;background:rgb(48, 48, 48);border:1px solid rgba(255, 255, 255, 0.15);border-radius:2px;pointer-events:none;z-index:100;}#chatgpt-mermaid-\_r_12l\_ .flowchartTitleText{text-anchor:middle;font-size:18px;fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_12l\_ rect.text{fill:none;stroke-width:0;}#chatgpt-mermaid-\_r_12l\_ .icon-shape,#chatgpt-mermaid-\_r_12l\_ .image-shape{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_12l\_ .icon-shape p,#chatgpt-mermaid-\_r_12l\_ .image-shape p{background-color:rgb(14, 14, 14);padding:2px;}#chatgpt-mermaid-\_r_12l\_ .icon-shape .label rect,#chatgpt-mermaid-\_r_12l\_ .image-shape .label rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_12l\_ .label-icon{display:inline-block;height:1em;overflow:visible;vertical-align:-0.125em;}#chatgpt-mermaid-\_r_12l\_ .node .label-icon path{fill:currentColor;stroke:revert;stroke-width:revert;}#chatgpt-mermaid-\_r_12l\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_12l\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_12l\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_12l\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_12l\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_12l\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_12l\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_12l\_ .node text{font-size:14px;font-weight:600;letter-spacing:normal;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_12l\_ .edgeLabels text{font-size:13px;font-weight:600;letter-spacing:-0.08px;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_12l\_ .node tspan[font-weight="normal"],#chatgpt-mermaid-\_r_12l\_ .edgeLabels tspan[font-weight="normal"]{font-weight:600;}#chatgpt-mermaid-\_r_12l\_ .edgeLabel .label rect{opacity:1;rx:13px;ry:13px;fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-width:1px;}#chatgpt-mermaid-\_r_12l\_ .node rect,#chatgpt-mermaid-\_r_12l\_ .node circle,#chatgpt-mermaid-\_r_12l\_ .node ellipse,#chatgpt-mermaid-\_r_12l\_ .node polygon,#chatgpt-mermaid-\_r_12l\_ .node path{fill:rgb(0, 40, 77);stroke:rgba(255, 255, 255, 0.1);stroke-width:1px;}#chatgpt-mermaid-\_r_12l\_ .node rect{rx:16px;ry:16px;}#chatgpt-mermaid-\_r_12l\_ .mermaid-decision .label-container{fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-dasharray:2,2;}#chatgpt-mermaid-\_r_12l\_ .edgePaths .flowchart-link{stroke:rgb(175, 175, 175);stroke-width:1px;stroke-linecap:round;stroke-linejoin:round;}#chatgpt-mermaid-\_r_12l\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_12l\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}Session：长期会话Turn 1Turn 2Step 1Step 2LLM Attempt 1LLM Attempt 2 / RetryTool BatchTool Call ATool Call BTool Call CLLM Attempt 3

### 3.1 五个概念的边界

| 概念          | 定义                    | 并发约束          |
| ----------- | --------------------- | ------------- |
| Session     | 持续保存上下文和事件历史          | 一个活动写入所有者     |
| Turn        | 一次连续的 Agent 处理过程      | 同一 Agent 不重叠  |
| Step        | 一次接受输入、请求模型、执行工具的决策周期 | 同一 Turn 内顺序   |
| LLM Attempt | 某个 Step 的一次模型请求尝试     | 当前 Step 内顺序重试 |
| Tool Call   | 模型输出的一个具体工具调用         | 满足安全条件时并发     |

另外，建议再定义一个独立的 Task / Goal 概念。

Task 是业务目标，Turn 是执行边界，两者不必一一对应。一个 Task 可能跨越多个 Turn，也可能同时委派多个 Agent 工作。

这是避免后续过度绑定用户输入与 Agent 生命周期的重要约束。

### 3.2 Turn 的语义

一个 Turn 包括：

```
turn/start
    │
    ├── Step 1
    │
    ├── Step 2
    │
    ├── Step N
    │
    └── turn/end
```

Turn 在以下情形结束：

- 模型不再要求调用工具，并且没有需要继续处理的 Step 输入。
- 工具明确结束当前 Turn。
- 达到模型输出上限或其他终止条件。
- 发生取消、拒绝或者不可恢复的错误。

DeepSeek Harness 的 `turn()` 会在开启 Step 前检查 Inbox；因此一个 Turn 也可能已经开始，但没有产生任何 Step。

不要将 `turn/start` 等价于“已经调用模型”。

源码：[agent.ts — turn()](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/agent-loop/src/agent.ts?utm_source=chatgpt.com#L327-L433)

### 3.3 Step 的语义

一个 Step 推荐采用以下流水线：

\#chatgpt-mermaid-\_r_133\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_133\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_133\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_133\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_133\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_133\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_133\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_133\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_133\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_133\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_133\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_133\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_133\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_133\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_133\_ p{margin:0;}#chatgpt-mermaid-\_r_133\_ .label{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_133\_ .cluster-label text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_133\_ .cluster-label span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_133\_ .cluster-label span p{background-color:transparent;}#chatgpt-mermaid-\_r_133\_ .label text,#chatgpt-mermaid-\_r_133\_ span{fill:rgb(237, 237, 237);color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_133\_ .node rect,#chatgpt-mermaid-\_r_133\_ .node circle,#chatgpt-mermaid-\_r_133\_ .node ellipse,#chatgpt-mermaid-\_r_133\_ .node polygon,#chatgpt-mermaid-\_r_133\_ .node path{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_133\_ .rough-node .label text,#chatgpt-mermaid-\_r_133\_ .node .label text,#chatgpt-mermaid-\_r_133\_ .image-shape .label,#chatgpt-mermaid-\_r_133\_ .icon-shape .label{text-anchor:middle;}#chatgpt-mermaid-\_r_133\_ .node .katex path{fill:#000;stroke:#000;stroke-width:1px;}#chatgpt-mermaid-\_r_133\_ .rough-node .label,#chatgpt-mermaid-\_r_133\_ .node .label,#chatgpt-mermaid-\_r_133\_ .image-shape .label,#chatgpt-mermaid-\_r_133\_ .icon-shape .label{text-align:center;}#chatgpt-mermaid-\_r_133\_ .node.clickable{cursor:pointer;}#chatgpt-mermaid-\_r_133\_ .root .anchor path{fill:rgb(175, 175, 175)!important;stroke-width:0;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_133\_ .arrowheadPath{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_133\_ .edgePath .path{stroke:rgb(175, 175, 175);stroke-width:1px;}#chatgpt-mermaid-\_r_133\_ .flowchart-link{stroke:rgb(175, 175, 175);fill:none;}#chatgpt-mermaid-\_r_133\_ .edgeLabel{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_133\_ .edgeLabel p{background-color:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_133\_ .edgeLabel rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_133\_ .labelBkg{background-color:rgba(14, 14, 14, 0.5);}#chatgpt-mermaid-\_r_133\_ .cluster rect{fill:rgb(48, 48, 48);stroke:rgba(255, 255, 255, 0.15);stroke-width:1px;}#chatgpt-mermaid-\_r_133\_ .cluster text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_133\_ .cluster span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_133\_ div.mermaidTooltip{position:absolute;text-align:center;max-width:200px;padding:2px;font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:12px;background:rgb(48, 48, 48);border:1px solid rgba(255, 255, 255, 0.15);border-radius:2px;pointer-events:none;z-index:100;}#chatgpt-mermaid-\_r_133\_ .flowchartTitleText{text-anchor:middle;font-size:18px;fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_133\_ rect.text{fill:none;stroke-width:0;}#chatgpt-mermaid-\_r_133\_ .icon-shape,#chatgpt-mermaid-\_r_133\_ .image-shape{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_133\_ .icon-shape p,#chatgpt-mermaid-\_r_133\_ .image-shape p{background-color:rgb(14, 14, 14);padding:2px;}#chatgpt-mermaid-\_r_133\_ .icon-shape .label rect,#chatgpt-mermaid-\_r_133\_ .image-shape .label rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_133\_ .label-icon{display:inline-block;height:1em;overflow:visible;vertical-align:-0.125em;}#chatgpt-mermaid-\_r_133\_ .node .label-icon path{fill:currentColor;stroke:revert;stroke-width:revert;}#chatgpt-mermaid-\_r_133\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_133\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_133\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_133\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_133\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_133\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_133\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_133\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_133\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_133\_ .node text{font-size:14px;font-weight:600;letter-spacing:normal;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_133\_ .edgeLabels text{font-size:13px;font-weight:600;letter-spacing:-0.08px;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_133\_ .node tspan[font-weight="normal"],#chatgpt-mermaid-\_r_133\_ .edgeLabels tspan[font-weight="normal"]{font-weight:600;}#chatgpt-mermaid-\_r_133\_ .edgeLabel .label rect{opacity:1;rx:13px;ry:13px;fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-width:1px;}#chatgpt-mermaid-\_r_133\_ .node rect,#chatgpt-mermaid-\_r_133\_ .node circle,#chatgpt-mermaid-\_r_133\_ .node ellipse,#chatgpt-mermaid-\_r_133\_ .node polygon,#chatgpt-mermaid-\_r_133\_ .node path{fill:rgb(0, 40, 77);stroke:rgba(255, 255, 255, 0.1);stroke-width:1px;}#chatgpt-mermaid-\_r_133\_ .node rect{rx:16px;ry:16px;}#chatgpt-mermaid-\_r_133\_ .mermaid-decision .label-container{fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-dasharray:2,2;}#chatgpt-mermaid-\_r_133\_ .edgePaths .flowchart-link{stroke:rgb(175, 175, 175);stroke-width:1px;stroke-linecap:round;stroke-linejoin:round;}#chatgpt-mermaid-\_r_133\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_133\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}Claim Next-Step MessagesPre-Step AdmissionAccepted?Reject / Closestep/startAssemble Context + PrepareLLMStream Model ResponseLLM OutcomeTool Batch Executionstep/endCommit Tool ResultsTurn continuation decisionturn/endNoYesRetryable ErrorTool CallsFinal AnswerContinueStop

特别注意：

一个 Step 不一定等于一次模型请求。

模型请求失败后，可以在当前 Step 中重试，产生多个 Attempt。只有模型成功输出并完成对应工具结算，Step 才结束。

因此，监控和日志必须分别记录：

```
turn_id
step_id
attempt_id
tool_call_id
```

这四个 ID 不能混用。

### 3.4 为什么必须保留 Step 边界？

因为 Step 是以下四件事情的共同安全点：

1. 接受新的 Steering 和 Inject 消息。
2. 重新组装模型上下文。
3. 更新模型选择、工具声明和运行时环境信息。
4. 确保上一批工具结果已完成合法结算。

如果取消 Step 边界，让任意工具的完成事件立即修改模型历史，就会引入上下文竞态。

例如：

```
LLM Step 1
    ├── Tool A（查询文件）
    └── Tool B（修改文件）

Tool A 完成 → LLM Step 2 开始分析

与此同时：
Tool B 修改了 Step 2 正在分析的文件
```

此时模型分析所基于的状态可能已经过期。

所以，Step 不只是循环计数器，它还是模型观察世界的一个因果边界。

## 四、异步并发推理架构

这里建议明确分为三种并发级别。

### 4.1 Level 1：单 Agent 顺序推理

DeepSeek Harness 已实现

```
Agent A
  Turn 1
    Step 1 → LLM → Tools
    Step 2 → LLM → Tools
    Step 3 → LLM → Final
```

这是默认模式。

同一个 Agent 只有一个活动 Driver，先前 Step 的工具结果提交后才进入下一次模型推理。

优势是简单、可审计、历史顺序清晰。

代价是不能利用同一推理链内部潜在的异步推理机会。

### 4.2 Level 2：多个 Agent 并发推理

DeepSeek Harness 已实现

这是更实用的并行模型。

\#chatgpt-mermaid-\_r_13p\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_13p\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_13p\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_13p\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_13p\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_13p\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_13p\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_13p\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_13p\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_13p\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_13p\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_13p\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_13p\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_13p\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_13p\_ p{margin:0;}#chatgpt-mermaid-\_r_13p\_ .label{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_13p\_ .cluster-label text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_13p\_ .cluster-label span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_13p\_ .cluster-label span p{background-color:transparent;}#chatgpt-mermaid-\_r_13p\_ .label text,#chatgpt-mermaid-\_r_13p\_ span{fill:rgb(237, 237, 237);color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_13p\_ .node rect,#chatgpt-mermaid-\_r_13p\_ .node circle,#chatgpt-mermaid-\_r_13p\_ .node ellipse,#chatgpt-mermaid-\_r_13p\_ .node polygon,#chatgpt-mermaid-\_r_13p\_ .node path{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_13p\_ .rough-node .label text,#chatgpt-mermaid-\_r_13p\_ .node .label text,#chatgpt-mermaid-\_r_13p\_ .image-shape .label,#chatgpt-mermaid-\_r_13p\_ .icon-shape .label{text-anchor:middle;}#chatgpt-mermaid-\_r_13p\_ .node .katex path{fill:#000;stroke:#000;stroke-width:1px;}#chatgpt-mermaid-\_r_13p\_ .rough-node .label,#chatgpt-mermaid-\_r_13p\_ .node .label,#chatgpt-mermaid-\_r_13p\_ .image-shape .label,#chatgpt-mermaid-\_r_13p\_ .icon-shape .label{text-align:center;}#chatgpt-mermaid-\_r_13p\_ .node.clickable{cursor:pointer;}#chatgpt-mermaid-\_r_13p\_ .root .anchor path{fill:rgb(175, 175, 175)!important;stroke-width:0;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_13p\_ .arrowheadPath{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_13p\_ .edgePath .path{stroke:rgb(175, 175, 175);stroke-width:1px;}#chatgpt-mermaid-\_r_13p\_ .flowchart-link{stroke:rgb(175, 175, 175);fill:none;}#chatgpt-mermaid-\_r_13p\_ .edgeLabel{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_13p\_ .edgeLabel p{background-color:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_13p\_ .edgeLabel rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_13p\_ .labelBkg{background-color:rgba(14, 14, 14, 0.5);}#chatgpt-mermaid-\_r_13p\_ .cluster rect{fill:rgb(48, 48, 48);stroke:rgba(255, 255, 255, 0.15);stroke-width:1px;}#chatgpt-mermaid-\_r_13p\_ .cluster text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_13p\_ .cluster span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_13p\_ div.mermaidTooltip{position:absolute;text-align:center;max-width:200px;padding:2px;font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:12px;background:rgb(48, 48, 48);border:1px solid rgba(255, 255, 255, 0.15);border-radius:2px;pointer-events:none;z-index:100;}#chatgpt-mermaid-\_r_13p\_ .flowchartTitleText{text-anchor:middle;font-size:18px;fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_13p\_ rect.text{fill:none;stroke-width:0;}#chatgpt-mermaid-\_r_13p\_ .icon-shape,#chatgpt-mermaid-\_r_13p\_ .image-shape{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_13p\_ .icon-shape p,#chatgpt-mermaid-\_r_13p\_ .image-shape p{background-color:rgb(14, 14, 14);padding:2px;}#chatgpt-mermaid-\_r_13p\_ .icon-shape .label rect,#chatgpt-mermaid-\_r_13p\_ .image-shape .label rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_13p\_ .label-icon{display:inline-block;height:1em;overflow:visible;vertical-align:-0.125em;}#chatgpt-mermaid-\_r_13p\_ .node .label-icon path{fill:currentColor;stroke:revert;stroke-width:revert;}#chatgpt-mermaid-\_r_13p\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_13p\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_13p\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_13p\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_13p\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_13p\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_13p\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_13p\_ .node text{font-size:14px;font-weight:600;letter-spacing:normal;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_13p\_ .edgeLabels text{font-size:13px;font-weight:600;letter-spacing:-0.08px;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_13p\_ .node tspan[font-weight="normal"],#chatgpt-mermaid-\_r_13p\_ .edgeLabels tspan[font-weight="normal"]{font-weight:600;}#chatgpt-mermaid-\_r_13p\_ .edgeLabel .label rect{opacity:1;rx:13px;ry:13px;fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-width:1px;}#chatgpt-mermaid-\_r_13p\_ .node rect,#chatgpt-mermaid-\_r_13p\_ .node circle,#chatgpt-mermaid-\_r_13p\_ .node ellipse,#chatgpt-mermaid-\_r_13p\_ .node polygon,#chatgpt-mermaid-\_r_13p\_ .node path{fill:rgb(0, 40, 77);stroke:rgba(255, 255, 255, 0.1);stroke-width:1px;}#chatgpt-mermaid-\_r_13p\_ .node rect{rx:16px;ry:16px;}#chatgpt-mermaid-\_r_13p\_ .mermaid-decision .label-container{fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-dasharray:2,2;}#chatgpt-mermaid-\_r_13p\_ .edgePaths .flowchart-link{stroke:rgb(175, 175, 175);stroke-width:1px;stroke-linecap:round;stroke-linejoin:round;}#chatgpt-mermaid-\_r_13p\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_13p\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}独立执行域Subagent ASubagent BSubagent CLLM Loop ALLM Loop BLLM Loop CParent AgentTurn 5 · Step 2Tool Batch / DelegationResult AResult BResult CJoin / Tool SettlementParent Step 3

每个 Subagent 具有：

- 自己的 Session 历史。
- 自己的 Turn / Step 计数。
- 自己的模型请求和取消信号。
- 自己的 Inbox 与执行生命周期。

父 Agent 不需要为每一个子 Agent 的每一次 Step 提供推理许可。

Commit [a26d039](https://github.com/deepseek-ai/deepseek-harness/commit/a26d03960aa07defc7009dc8ef33be8ef61857ef?utm_source=chatgpt.com) 将兄弟 Subagent 委派标记为并发安全，使同一条 Assistant 消息产生的多个 Subagent Tool Call 能通过 Rolling Pool 并发执行。

重要的是，父 Agent 存在两种等待策略。

| 策略                        | 父 Agent 行为           | 使用场景           |
| ------------------------- | -------------------- | -------------- |
| Foreground Join           | 等待子任务结果，再进入下一 Step   | 必须依赖结果的任务      |
| Background / Continuation | 接收任务句柄，之后通过消息或状态继续协调 | 长时间任务、可独立推进的工作 |

DeepSeek Harness 的 Subagent Runtime 已具备持久化子会话、Continuable Child、跨 Agent 消息和受控 Interrupt 等基础设施。

[源码文档：Subagents](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/docs/subsystems/subagent.md?utm_source=chatgpt.com)

但需要注意：父 Agent 的 `whenIdle()` 不等于整个 Subagent 树均已完成。整个任务树的等待和清理由 Subagent Runtime 单独管理。

### 4.3 Level 3：同一任务内部的异步并发推理

扩展设计：不是 DeepSeek Harness 当前默认 ReAct Loop 的能力

进一步的目标是允许多个推理分支在同一个任务下并发运行，而不是一定通过父 Agent 同步等待所有工具结果。

例如：

```
Task: 分析一个复杂项目

Main Agent
    │
    ├── Branch A：架构分析
    │     LLM A1 → Tool → LLM A2
    │
    ├── Branch B：依赖分析
    │     LLM B1 → Tool → LLM B2
    │
    └── Branch C：测试策略
          LLM C1 → Tool → LLM C2
    │
    ▼
Join Results
    │
    ▼
Main Agent：综合决策
```

这与简单的 Subagent Delegation 很接近，但最重要的区别在于：任务图可以由运行时调度，而不必每次通过父 Agent 重新推理以决定下一项工作。

建议引入一个轻量级的 Task Graph：

```
interface TaskNode {
  id: string
  ownerAgentId: string

  kind: 'reasoning' | 'tool' | 'join'

  dependsOn: string[]

  status:
    | 'pending'
    | 'running'
    | 'completed'
    | 'failed'
    | 'cancelled'

  contextVersion: number
}
```

当 A、B、C 之间没有真实依赖时，Scheduler 可以直接并行执行。

当 D 依赖 A 和 B：

```
A ──┐
    ├── D
B ──┘

C ─────── E
```

D 必须等待 A、B；E 只需要等待 C。

这种并行度不应由 Subagent 数量单独决定，而应由依赖图的可运行节点数量决定。

#### 同 Session 推理并发的问题

不建议让多个推理分支直接共享并修改同一份 Session。

更合理的方式是：

```
Parent Context Version 100
          │
    ┌─────┴─────┐
    ▼           ▼
 Branch A     Branch B
 snapshot100  snapshot100
    │           │
 Result A     Result B
    └─────┬─────┘
          ▼
  Coordinator Validate
          │
          ▼
  Parent Session Commit
```

多个分支使用只读上下文快照，在独立执行域中产生结果。

协调器在 Join 时检查：

- 输入版本是否仍然有效。
- 分支结果是否相互冲突。
- 是否访问了可变的共享资源。
- 是否需要重新执行或重新推理。
- 哪些结果被接纳到父 Agent 的历史。

不能仅仅依靠“最后完成的分支覆盖先前结果”。

建议将这类扩展限定在独立子 Session 或隔离的 Branch Execution 中，而不是修改基础 ReAct Driver 的单写者约束。

## 五、异步并发工具执行架构

这一部分可以最大程度保留 DeepSeek Harness 的现有设计。

### 5.1 工具执行流水线

\#chatgpt-mermaid-\_r_14r\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_14r\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_14r\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_14r\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_14r\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_14r\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_14r\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_14r\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_14r\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_14r\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_14r\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_14r\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_14r\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_14r\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_14r\_ p{margin:0;}#chatgpt-mermaid-\_r_14r\_ .label{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_14r\_ .cluster-label text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_14r\_ .cluster-label span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_14r\_ .cluster-label span p{background-color:transparent;}#chatgpt-mermaid-\_r_14r\_ .label text,#chatgpt-mermaid-\_r_14r\_ span{fill:rgb(237, 237, 237);color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_14r\_ .node rect,#chatgpt-mermaid-\_r_14r\_ .node circle,#chatgpt-mermaid-\_r_14r\_ .node ellipse,#chatgpt-mermaid-\_r_14r\_ .node polygon,#chatgpt-mermaid-\_r_14r\_ .node path{fill:rgb(19, 33, 54);stroke:rgb(31, 78, 148);stroke-width:1px;}#chatgpt-mermaid-\_r_14r\_ .rough-node .label text,#chatgpt-mermaid-\_r_14r\_ .node .label text,#chatgpt-mermaid-\_r_14r\_ .image-shape .label,#chatgpt-mermaid-\_r_14r\_ .icon-shape .label{text-anchor:middle;}#chatgpt-mermaid-\_r_14r\_ .node .katex path{fill:#000;stroke:#000;stroke-width:1px;}#chatgpt-mermaid-\_r_14r\_ .rough-node .label,#chatgpt-mermaid-\_r_14r\_ .node .label,#chatgpt-mermaid-\_r_14r\_ .image-shape .label,#chatgpt-mermaid-\_r_14r\_ .icon-shape .label{text-align:center;}#chatgpt-mermaid-\_r_14r\_ .node.clickable{cursor:pointer;}#chatgpt-mermaid-\_r_14r\_ .root .anchor path{fill:rgb(175, 175, 175)!important;stroke-width:0;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_14r\_ .arrowheadPath{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_14r\_ .edgePath .path{stroke:rgb(175, 175, 175);stroke-width:1px;}#chatgpt-mermaid-\_r_14r\_ .flowchart-link{stroke:rgb(175, 175, 175);fill:none;}#chatgpt-mermaid-\_r_14r\_ .edgeLabel{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_14r\_ .edgeLabel p{background-color:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_14r\_ .edgeLabel rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_14r\_ .labelBkg{background-color:rgba(14, 14, 14, 0.5);}#chatgpt-mermaid-\_r_14r\_ .cluster rect{fill:rgb(48, 48, 48);stroke:rgba(255, 255, 255, 0.15);stroke-width:1px;}#chatgpt-mermaid-\_r_14r\_ .cluster text{fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_14r\_ .cluster span{color:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_14r\_ div.mermaidTooltip{position:absolute;text-align:center;max-width:200px;padding:2px;font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:12px;background:rgb(48, 48, 48);border:1px solid rgba(255, 255, 255, 0.15);border-radius:2px;pointer-events:none;z-index:100;}#chatgpt-mermaid-\_r_14r\_ .flowchartTitleText{text-anchor:middle;font-size:18px;fill:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_14r\_ rect.text{fill:none;stroke-width:0;}#chatgpt-mermaid-\_r_14r\_ .icon-shape,#chatgpt-mermaid-\_r_14r\_ .image-shape{background-color:rgb(14, 14, 14);text-align:center;}#chatgpt-mermaid-\_r_14r\_ .icon-shape p,#chatgpt-mermaid-\_r_14r\_ .image-shape p{background-color:rgb(14, 14, 14);padding:2px;}#chatgpt-mermaid-\_r_14r\_ .icon-shape .label rect,#chatgpt-mermaid-\_r_14r\_ .image-shape .label rect{opacity:0.5;background-color:rgb(14, 14, 14);fill:rgb(14, 14, 14);}#chatgpt-mermaid-\_r_14r\_ .label-icon{display:inline-block;height:1em;overflow:visible;vertical-align:-0.125em;}#chatgpt-mermaid-\_r_14r\_ .node .label-icon path{fill:currentColor;stroke:revert;stroke-width:revert;}#chatgpt-mermaid-\_r_14r\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_14r\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_14r\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_14r\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_14r\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_14r\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_14r\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_14r\_ .node text{font-size:14px;font-weight:600;letter-spacing:normal;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_14r\_ .edgeLabels text{font-size:13px;font-weight:600;letter-spacing:-0.08px;fill:rgb(153, 206, 255);}#chatgpt-mermaid-\_r_14r\_ .node tspan[font-weight="normal"],#chatgpt-mermaid-\_r_14r\_ .edgeLabels tspan[font-weight="normal"]{font-weight:600;}#chatgpt-mermaid-\_r_14r\_ .edgeLabel .label rect{opacity:1;rx:13px;ry:13px;fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-width:1px;}#chatgpt-mermaid-\_r_14r\_ .node rect,#chatgpt-mermaid-\_r_14r\_ .node circle,#chatgpt-mermaid-\_r_14r\_ .node ellipse,#chatgpt-mermaid-\_r_14r\_ .node polygon,#chatgpt-mermaid-\_r_14r\_ .node path{fill:rgb(0, 40, 77);stroke:rgba(255, 255, 255, 0.1);stroke-width:1px;}#chatgpt-mermaid-\_r_14r\_ .node rect{rx:16px;ry:16px;}#chatgpt-mermaid-\_r_14r\_ .mermaid-decision .label-container{fill:rgb(0, 14, 26);stroke:rgb(26, 62, 95);stroke-dasharray:2,2;}#chatgpt-mermaid-\_r_14r\_ .edgePaths .flowchart-link{stroke:rgb(175, 175, 175);stroke-width:1px;stroke-linecap:round;stroke-linejoin:round;}#chatgpt-mermaid-\_r_14r\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_14r\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}LLM Tool CallsParse / ValidateClassify Execution ModeOrdered Pre-Execute /PermissionExecution ModeBounded Rolling PoolBarrier / Serial ExecutionCompleted SlotsOrdered Post-ExecuteModel-Order CommitSession Tool ResultsNext StepParallel SafeExclusive

关键是将工具执行拆分成三个阶段：

Prepare：参数验证、权限审批、能力检查和执行前 Hook。

Dispatch：实际运行工具，可以异步并发。

Complete：结果规范化、执行后 Hook、结果提交。

在 DeepSeek Harness 中，`prepare()` 和 `complete()` 受模型顺序约束，而允许并发的是中间的工具执行体。

[源码：batch.ts — Scheduler](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/tools/src/batch.ts?utm_source=chatgpt.com)

### 5.2 并发调度规则

建议工具声明：

```
interface ToolConcurrencyPolicy {
  mode: 'parallel' | 'exclusive'

  resourceKeys?: string[]

  effect?: 'read' | 'write' | 'external'
}
```

其中，`mode` 是最小实现；`resourceKeys` 和 `effect` 属于进一步增强的调度契约。

基本调度规则：

| 工具组合          | 是否并发  | 说明              |
| ------------- | ----- | --------------- |
| 多个互不依赖的读取     | 可以    | 只读且并发安全         |
| 两个独立网络查询      | 可以    | 不共享可变状态         |
| 读取 A + 写入 A   | 默认不允许 | 存在资源冲突          |
| 写入 A + 写入 B   | 视条件允许 | 不同资源且无全局副作用     |
| 执行未知 Shell 命令 | 默认独占  | 无法证明安全          |
| 多个独立 Subagent | 可以    | 各自独立执行域，仍须协调工作区 |

DeepSeek Harness 目前使用 `isConcurrencySafe(args)` 做保守分类；没有声明或分类失败就独占执行。

在更复杂的 Coding Agent 中，可以增加资源级冲突判断，而不仅是对单个工具调用做布尔分类。

### 5.3 Rolling Pool 的精确机制

设工具调用顺序为：

```
A B C D E
```

并发上限为 3。

如果 A、B、C 都是并发安全的：

```
时间 ──────────────────────────>

A  ████████████████
B  ██████
C  ██████████
D        ████████
E                ██████
```

B 完成后可以立即启动 D，不需要等待 A 和 C 全部完成。

这就是 Rolling Pool 与固定批次 `Promise.all()` 的核心区别。

但结果进入 Session 的顺序仍然是：

```
A → B → C → D → E
```

即使 B、C、D 先完成，也需要等待此前结果的逻辑提交。

最小调度器抽象可以是：

```
interface ToolScheduler {
  executeBatch(input: {
    calls: ToolCall[]
    signal: AbortSignal
    maxConcurrency: number
  }): Promise<ToolBatchResult>
}
```

内部维护：

```
nextToStart
inFlight
settledSlots[]
nextToCommit
```

它必须同时满足：

\\[ \text{inFlight} \leq \text{maxConcurrency} \\]

以及：

\\[ \operatorname{commit}(i+1) \Rightarrow \operatorname{commit}(i) \\]

第二个条件表示：后一个工具结果不能在前一个工具结果之前完成逻辑提交。

### 5.4 Exclusive Barrier

对于存在副作用的工具，必须形成屏障。

```
Read A  ──┐
Read B  ──┤ 并发
Read C  ──┘
          │
          ▼
       Write A       ← Exclusive Barrier
          │
          ▼
Read D  ──┐
Read E  ──┘ 并发
```

需要注意的是，屏障控制的是调度顺序；对于未受 Harness 保护的外部进程或其他 Agent 对同一资源的操作，还需要资源锁、事务或者隔离工作区。

这是从单 Agent 工具安全向多 Agent 工作区安全扩展时必须解决的问题。

## 六、控制层与并发执行层如何组合

现在将前面的设计合并成一个完整场景。

用户要求 Agent 修改一个项目，Agent 已启动两个独立 Subagent 分析代码，同时自身正在执行工具。

此时用户发送：

> 停止当前修改，保留已经完成的分析，将结果改写为设计方案。

建议的处理过程：

LLMSession HistoryTool / SubagentAgent DriverInboxControl APIUserLLMSession HistoryTool / SubagentAgent DriverInboxControl APIUser#chatgpt-mermaid-\_r_16b\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_16b\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_16b\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_16b\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_16b\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_16b\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_16b\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_16b\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_16b\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_16b\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_16b\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_16b\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_16b\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_16b\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_16b\_ p{margin:0;}#chatgpt-mermaid-\_r_16b\_ .actor{stroke:rgb(31, 78, 148);fill:rgb(19, 33, 54);stroke-width:1;}#chatgpt-mermaid-\_r_16b\_ rect.actor.outer-path[data-look="neo"]{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_16b\_ rect.note[data-look="neo"]{stroke:rgb(58, 132, 63);fill:rgb(48, 48, 48);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_16b\_ text.actor>tspan{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_16b\_ .actor-line{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_16b\_ .innerArc{stroke-width:1.5;stroke-dasharray:none;}#chatgpt-mermaid-\_r_16b\_ .messageLine0{stroke-width:1.5;stroke-dasharray:none;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_16b\_ .messageLine1{stroke-width:1.5;stroke-dasharray:2,2;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_16b\_ [id$="-arrowhead"] path{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_16b\_ .sequenceNumber{fill:#505050;}#chatgpt-mermaid-\_r_16b\_ [id$="-sequencenumber"]{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_16b\_ [id$="-crosshead"] path{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_16b\_ .messageText{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_16b\_ .labelBox{stroke:rgba(255, 255, 255, 0.15);fill:rgb(14, 14, 14);filter:none;}#chatgpt-mermaid-\_r_16b\_ .labelText,#chatgpt-mermaid-\_r_16b\_ .labelText>tspan{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_16b\_ .loopText,#chatgpt-mermaid-\_r_16b\_ .loopText>tspan{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_16b\_ .sectionTitle,#chatgpt-mermaid-\_r_16b\_ .sectionTitle>tspan{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_16b\_ .loopLine{stroke-width:2px;stroke-dasharray:2,2;stroke:rgba(255, 255, 255, 0.15);fill:rgba(255, 255, 255, 0.15);}#chatgpt-mermaid-\_r_16b\_ .note{stroke:rgb(58, 132, 63);fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_16b\_ .noteText,#chatgpt-mermaid-\_r_16b\_ .noteText>tspan{fill:rgb(237, 237, 237);stroke:none;font-weight:normal;}#chatgpt-mermaid-\_r_16b\_ .activation0{fill:rgb(48, 48, 48);stroke:hsl(0, 0%, 8.8235294118%);}#chatgpt-mermaid-\_r_16b\_ .activation1{fill:rgb(48, 48, 48);stroke:hsl(0, 0%, 8.8235294118%);}#chatgpt-mermaid-\_r_16b\_ .activation2{fill:rgb(48, 48, 48);stroke:hsl(0, 0%, 8.8235294118%);}#chatgpt-mermaid-\_r_16b\_ .actorPopupMenu{position:absolute;}#chatgpt-mermaid-\_r_16b\_ .actorPopupMenuPanel{position:absolute;fill:rgb(19, 33, 54);box-shadow:0px 8px 16px 0px rgba(0,0,0,0.2);filter:drop-shadow(3px 5px 2px rgb(0 0 0 / 0.4));}#chatgpt-mermaid-\_r_16b\_ .actor-man circle,#chatgpt-mermaid-\_r_16b\_ line{fill:rgb(19, 33, 54);stroke-width:2px;}#chatgpt-mermaid-\_r_16b\_ g rect.rect{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_16b\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_16b\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_16b\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_16b\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_16b\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_16b\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_16b\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_16b\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}interruptAndSend(message)Validate + AdmissionQueue new Turn messageCancel current TurnAbortSignalSettled / Aborted ResultsCommit interruption eventsturn/end(aborted)Claim next-turnturn/startstep/startCommit new user messagederiveMessages() + RequestNew plan / Tool CallsCommit response and results

这里的 `interruptAndSend` 是建议增加的 Host 级组合操作，非当前 Harness 原生 API。

它需要保证三个事实：

消息不丢失：新要求被接受后，即使当前 Turn 尚未停止，也有明确的队列归属。

不会并行污染历史：旧 Turn 的取消结算完成后，新 Turn 才开始模型推理。

不会产生悬空工具调用：已经启动的工具必须完成取消处理或留下可审计的失败结果。

### 6.1 不要把取消和上下文传送绑定成内存迁移

新 Turn 所需的上下文应该由 History Control 提供：

```
Session History
  ├── 已接受的用户消息
  ├── 已完成的 Assistant 输出
  ├── 已提交的 Tool Result
  ├── 已保留的 Interrupted Prefix
  └── 新任务消息
          │
          ▼
       Context Assembly
          │
          ▼
       新 LLM Request
```

旧模型的隐藏状态、未完成的生成以及工具内部运行栈不应该被强行迁移。

如果存在未完成的后台 Subagent，应通过 Task Handle 和后续事件继续管理，而不是假装其结果已经加入 Session。

### 6.2 推荐增加任务优先级和队列策略

`keepInbox: true` 只能表达保留待办，不能表达如何安排新任务。

建议 Host 组合操作提供：

```
interface InterruptAndSend {
  sessionId: string
  requestId: string
  message: UserMessage

  pendingPolicy:
    | 'preserve'
    | 'replace'
    | 'cancel'

  priority:
    | 'normal'
    | 'immediate'

  expectedTurnId?: number
}
```

这解决三个容易混淆的场景。

| 用户意图               | 推荐策略       |
| ------------------ | ---------- |
| 停止当前执行，之后继续排队任务    | `preserve` |
| 停止当前执行，用新任务取代待办    | `replace`  |
| 停止所有当前和排队工作，只执行新任务 | `cancel`   |

其中，`replace`、`cancel` 和 `immediate` 必须定义明确的队列顺序与权限约束。

尤其要避免两个 RPC 分别执行“删除旧消息”和“添加新消息”，导致中间出现可被其他 Driver 观察到的竞态。

更可靠的方式是将验证、队列变更、取消意图写入同一串行化的控制事务，再在事务接纳后对活动执行发出取消信号。对需要跨进程恢复的系统，还应持久化该控制意图。

## 七、整个架构需要维护的核心不变量

建议将以下规则视为 Harness 的强约束，而不是依赖提示词让模型遵守。

| 规则                       | 必须保证的结果                        |
| ------------------------ | ------------------------------ |
| Single Writer            | 同一个 Session 不能有两个未经协调的历史写入者    |
| One Active Turn          | 同一个 Agent 不得同时执行两个活动 Turn      |
| Step Barrier             | 下一 Step 的正式模型请求依赖上一 Step 的合法结算 |
| Ordered Tool Commit      | 并发工具的结果按模型调用顺序提交               |
| Durable Admission        | 已接纳消息的队列归属可重建                  |
| Cooperative Cancellation | 取消不会跳过工具结果和运行时资源收尾             |
| Branch Isolation         | 并发推理分支不能直接竞争修改父 Session        |
| Explicit Join            | 跨 Agent 的结果合并必须经过明确的 Join 决策   |
| Idempotent Recovery      | 恢复不得盲目重放可能已经产生外部副作用的操作         |

最后一项需要特别强调：Event Log 无法自动提供外部系统的 exactly-once 副作用语义。

对于支付、代码写入、部署、封禁等操作，需要额外的幂等键、执行状态查询、资源锁或补偿机制。

## 八、最小可落地模块划分

不建议一开始就引入复杂的分布式任务调度平台。对于单机或单 Host 的 Coding Agent，以下模块已经足够：

推荐模块结构

```
harness/
├── agent/
│   ├── driver.ts          # Turn / Step 状态机
│   ├── lifecycle.ts       # 执行、取消、收敛
│   └── model.ts           # 模型调用适配
│
├── inbox/
│   └── inbox.ts           # NextTurn / NextStep
│
├── session/
│   ├── event-log.ts       # 事件追加
│   ├── projection.ts      # 状态重建
│   └── persistence.ts     # 存储与恢复
│
├── tools/
│   ├── registry.ts        # 工具定义
│   ├── scheduler.ts       # Rolling Pool
│   └── pipeline.ts        # Policy + Execution
│
├── subagents/
│   └── manager.ts         # 子 Agent 生命周期
│
└── control/
    └── controller.ts      # Host 组合控制 API
```

其中，`driver.ts` 不应负责具体工具并发调度，只负责将 Tool Call Batch 交给 Scheduler 并等待结果。

`manager.ts` 负责创建独立的子 Agent 执行域，不直接修改父 Agent 的历史。

`controller.ts` 负责将用户级语义（例如打断并发起新任务）转换成底层的执行控制和消息投递操作。

### 建议的核心接口

```
interface AgentRuntime {
  // Execution Control
  cancel(
    cause: CancelCause,
    options?: CancelOptions
  ): void

  whenIdle(): Promise<void>

  // Delivery Control
  followup(message: UserMessage): void
  steer(message: UserMessage): void
  inject(message: UserMessage): void

  // History Control
  readonly session: Session
  readonly inbox: Inbox
}
```

对外 Host API 则可以更高级：

```
interface AgentController {
  submit(request: SubmitRequest): Promise<Receipt>

  interruptAndSend(
    request: InterruptAndSend
  ): Promise<Receipt>

  getStatus(agentId: string): Promise<AgentStatus>

  getHistory(sessionId: string): Promise<SessionView>
}
```

这种分层能够保持核心 ReAct Loop 足够简单。

## 九、实现顺序建议

阶段一：可靠的顺序 ReAct

先实现单 Agent Driver、Turn/Step、三层控制、Event Log、取消与恢复。要求所有消息都经过 Inbox，模型历史只能通过 Session 构造。

阶段二：工具与跨 Agent 并发

增加 Rolling Pool、Exclusive Barrier、Subagent Session、Foreground Join 和后台任务句柄。这一步已经可以获得大部分可实现的并发收益。

阶段三：依赖驱动的异步推理

如果实际瓶颈证明需要进一步并行化，再引入 Task Graph、Context Snapshot、Branch Join 和资源冲突分析。尽量不修改原有单 Agent Turn/Step 的基本语义。

## 十、最终架构判断

我认为真正值得从 DeepSeek Harness 中保留的，并不是某个具体的 `async while` 实现，而是以下三种边界相互独立：

执行边界（Execution Boundary）：谁拥有当前执行权、什么时候能够停止、什么时候真正收敛。

投递边界（Delivery Boundary）：新任务如何进入队列、何时被消费、是否影响当前 Turn。

历史边界（History Boundary）：哪些事实已经成立、哪些结果可以被模型观察、哪些状态能够恢复。

在这三个边界之上，Turn 是 Agent 的连续执行单元，Step 是模型决策与工具结算的因果边界，Attempt 是单次模型请求，Tool Call 是可并发的实际执行单元。

最合理的整体模式可以概括为：

\\[ \boxed{ \text{Sequential Agent State} + \text{Concurrent Tool Execution} + \text{Concurrent Independent Agents} + \text{Durable Event History} } \\]

如果未来需要更激进的异步并发推理，可以在这个稳定内核之上增加任务依赖图，而不是让多个推理协程直接竞争修改同一个 ReAct Loop。

这既保留了 DeepSeek Harness 的可靠性设计，也为更高级的异步 Agent 调度留下了明确的扩展边界。
