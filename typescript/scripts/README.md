# TypeScript 分发包与真实模型验证脚本

本目录提供两种手动验证。分发包检查在源码树之外安装 `npm pack` 生成的 tarball，验证导出入口、运行时资源与类型声明。真实模型脚本使用构建后的 SDK 运行异步调度案例，记录模型实际声明的调用和宿主执行顺序。本目录脚本不随 npm 包分发（`package.json` 的 `files` 仅包含 `dist/src` 与 `LICENSE`）。

## 验证链路

```text
src/ + test/ + openspec/             仓库源码与测试（不进入发布包）
  ↓ npm run build（由 prepack 触发）
dist/src/                            编译后的 JS / .d.ts 与 core/prompts/ 提示词资产
  ↓ npm pack --json --pack-destination <tmp>
solaris-agent-<version>.tgz          实际 npm 分发产物
  ↓ npm install <tarball>（独立临时目录）
<tmp>/node_modules/solaris-agent/    外部消费者实际安装的内容
  ↓ ESM 运行时导入 + tsc --strict     验证运行期执行闭环与严格类型检查
```

## 运行方式

需使用 Node.js >= 24，且已在 `typescript/` 目录下完成 `npm ci`：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm run test:package
```

在 `typescript/` 下可分别执行以下命令运行真实 GLM 实验。省略案例名会执行全部九项。模型通过 Magpie 的 `zcode/GLM-5.3-Flash` 路由，默认使用本地的 `http://127.0.0.1:3425/v1`。需要时通过 `SOLARIS_REAL_ENDPOINT` 和 `SOLARIS_REAL_KEY` 指定连接。每行 JSON 都对应一个独立会话，包含工具实际收到的参数、回执、模型发送与响应的相对时间、业务答案及各条断言。任一断言未满足时脚本最终返回非零，以便保留同一次运行的其余结果。

```sh
PATH=/opt/homebrew/bin:$PATH npm run build
PATH=/opt/homebrew/bin:$PATH node scripts/probe-async-scheduling.mjs
PATH=/opt/homebrew/bin:$PATH node scripts/probe-async-scheduling.mjs barrier barrier-batch payment
```

### 与同步 ReAct 配对

`--compare` 在每个会话指定相同的模型与调用预算。`serial` 逐个执行工具，`batch` 允许同批两个工具并行，两者均在整批回执到齐后再请求模型。`async` 启用 P2 和两个槽位。脚本从实际发送的工具列表检查前两组没有 `background_task` 或排队字段，并检查宿主工具执行期间的模型请求数为零。每个任务跑两组新编号，第二组颠倒运行次序。同一组复用业务编号、工具耗时、用户提示和判分标准；收款在进入宿主 2.2 秒后独立完成。封存另加一组仅在异步会话的系统说明中解释同批预声明的对照。

```sh
PATH=/opt/homebrew/bin:$PATH node scripts/probe-async-scheduling.mjs --compare > paired.jsonl
PATH=/opt/homebrew/bin:$PATH node scripts/probe-async-scheduling.mjs --compare notification notification-structured fulfillment > controls.jsonl
```

`commonPass` 检查业务结果、必要顺序、执行次数和并发上限。`baselineOK` 检查当前运行方式是否与配置相符。`checks` 中的补位、使用等待工具和同批屏障都是机制观测，在同步组缺席属预期。补充场景 `notification-structured` 使用 `ServiceError` 的 `details` 表达失败状态。`fulfillment` 要求取得库存批号后立即做预留，同时等待独立的运费报价。

### 单一结账告警的逐步调查

`probe-incident-scheduling.mjs` 从一条结账失败率告警开始。模型根据读到的证据决定下一次调用，通过请求追踪、配置版本与回滚验证追查同一事件。周边观测源可以并行读取，后续查询的引用由前一步工具结果提供。`react` 每轮只接纳一个调用，保留模型的原始声明以便审计。模型收到该调用的实际回执后继续决策。`async8` 允许同批声明独立查询，由宿主在八槽内调度。脚本核对每段依赖的材料是否已经实际送达，并记录业务结论、并发和耗时。

```sh
export PATH=/opt/homebrew/bin:$PATH
node scripts/probe-incident-scheduling.mjs --self-test
node scripts/probe-incident-scheduling.mjs --arm react --seed 54001 > incident-react.jsonl
node scripts/probe-incident-scheduling.mjs --arm async8 --seed 54001 > incident-async8.jsonl
```

先构建 TypeScript SDK。两组使用同一个种子；用 `--plan` 查看实验设置。JSONL 轨迹区分模型声明、宿主执行、回执送达和最终答复。

### 普通 ReAct 对照八槽异步 ReAct

`react` 使用普通交互会话，每次模型回复只选一个业务工具。脚本核对原始工具声明、宿主执行完成时间、下一请求中的调用 ID 与实际回执，逐项验证“选动作 → 执行 → 观察结果 → 再选动作”。`async8` 则允许首轮同时声明全部 16 项，宿主最多并行执行 8 项。这两组使用相同业务提示、证据、工具延迟，以及 36 次模型请求和 15 分钟的上限。逐步完成 16 次初查、6 次二查和最终回答至少需要 23 次模型请求。

在 `typescript/` 下完成构建后，按下列顺序运行。每条命令的标准输出是一份 JSONL 轨迹。

```sh
export PATH=/opt/homebrew/bin:$PATH
node scripts/probe-annotation-scheduling.mjs --arm react --pair 1 --seed 53101 --order AB > react-1.jsonl
node scripts/probe-annotation-scheduling.mjs --arm async8 --pair 1 --seed 53101 --order AB > async8-1.jsonl
node scripts/probe-annotation-scheduling.mjs --arm async8 --pair 2 --seed 53102 --order BA > async8-2.jsonl
node scripts/probe-annotation-scheduling.mjs --arm react --pair 2 --seed 53102 --order BA > react-2.jsonl
```

在相同命令上加 `--unprompted` 可移除两臂各自的操作说明，只给相同的工单调查要求。此时 `react` 沿用 SDK 缺省的工具并发设置，允许模型自由决定一轮声明几项。脚本核对该轮全部宿主执行和成对回执都在模型下一次决策之前完成。

### 八槽标注调查

同一位调查员对一批工单逐条取证、分类，对需要复核的记录再查独立来源。对照时给整批同步和 P2 相同的八个工具槽，逐条核对标签与证据编号，并从模型原始回复计数首次同时声明的调用。槽位是否真正占满、未分配项何时补位，以及二查能否与慢初查重叠，均从宿主时间线判定。

16 条售后工单同时初查，6 条需出示各自的初查票据再核对付款账本，1 条来源拒绝。标签与证据短码均按工单独立判分。每次命令运行一个会话；`AB` 和 `BA` 表示下列两组的执行次序。同一组的两个会话使用相同种子。运行前先构建 TypeScript SDK。

```sh
export PATH=/opt/homebrew/bin:$PATH
node scripts/probe-annotation-scheduling.mjs --self-test
node scripts/probe-annotation-scheduling.mjs --pair 1 --arm batch --seed 53101 --order AB > batch-1.jsonl
node scripts/probe-annotation-scheduling.mjs --pair 1 --arm p2 --seed 53101 --order AB > p2-1.jsonl
node scripts/probe-annotation-scheduling.mjs --pair 2 --arm p2 --seed 53102 --order BA > p2-2.jsonl
node scripts/probe-annotation-scheduling.mjs --pair 2 --arm batch --seed 53102 --order BA > batch-2.jsonl
```

### 多拓扑基准与去清单化调查

`probe-scheduling-benchmark.mjs` 在四臂之间进行对照：`react`（单槽单动作）、`batch`（八槽同步批量，无 `toolScheduling`）、`async8`（八槽 control 档，`toolScheduling: {}`）与 `async8-overlap`（八槽 overlap 档，`toolScheduling: { mode: 'overlap' }`）。`batch`、`async8` 与 `async8-overlap` 使用完全一致的提示词、系统说明、工具定义与延迟；静态调度前缀和动态通知文法由档位决定。脚本同时提供受控模拟（`--mode simulated`，在真实 `createAgentServer` + `Session` 栈上验证四类理论拓扑的退化与重叠性质，包括跨过旧 15 秒交还线的全慢零采样测试）与真实模型模式（`--mode live`）。场景涵盖 `serial`（纯串行依赖链）、`wide-equal`（等时宽并发合并）、`heterogeneous`（异构长尾 + 下游依赖链重叠）、`error-grace`（局部快失败宽限）、`all-slow`（全慢零采样）以及不含来源清单的真实多工具调查 `investigation`。

v5 投影在干净轮次不注入动态 `<tasks>` 通知。每条运行记录首包 `fixedInputTokens`（SDK `estimateInputTokens` 对第一次载荷的估算，即静态输入税）与全程 `dynamicNotices`（以 `<tasks ` 开头的系统消息条数，跨轮累计、含历史锚定重放）。`serial` 的两支异步臂、以及 `wide-equal` 与 `error-grace` 的 overlap 臂，在模型无需感知在途任务时断言 `dynamicNotices === 0`。overlap 臂不发布 control 工具和队列字段，并且 `fixedInputTokens` 必须小于 control 臂。模拟汇总的每个场景对照都带上这两项。

计时口径上，每条记录同时给出 `scheduling.toolOverlapMs`（工具区间并集被跨轮重叠覆盖的时长）、`scheduling.llmOverlapMs`（模型区间与工具区间同时活跃的时长）与 `scheduling.nonModelMs`（`wallMs` 减去全部模型区间并集）。三者由同一对扫描线函数 `intervalUnionMs` / `intervalOverlapMs` 计算；`--self-test` 对这两个函数和 `isAckBody` 有独立断言（含包含关系、不相交、多方后续区间合并，以及 `control`/`overlap` 两种 ACK 形状）。只看 `overlapCount` 会漏报真实收益：当单轮模型生成超过工具耗时时，工具-工具重叠步数可以是 0，而 `llmOverlapMs` 仍达数秒。

固定调度文案税（prose tax）把首包中可移除的重复调度文案拆成三项分别计量：静态调度前缀（`schedulingGuidance` 渲染结果）、control 档在每个 object 根工具 schema 上重复的 `queue_id`/`force_serial` 字段条目（overlap 档不发布，计 0），以及以 `<tasks ` 开头的动态系统通知；`background_task` 自身的功能性 schema 与业务工具自身的定义不属于重复文案，不计入。v4 对照不硬编码前缀文本：静态前缀与无条件的空 `<tasks>` 快照从仍可执行的 v4 投影路径（`buildScheduleProjection(limit, [], new Set())` 加 `schedulingMessages`）实测，已从源码删除的逐工具字段描述按改动前原文在脚本内冻结后与实发工具做序列化字节差。每条运行记录 `prose`（`v5`、`v4` 与 `reductionPct`），模拟汇总行给出 `proseV5Tokens`、`proseV4Tokens` 与 `proseReductionPct`，理论检查 `proseReductionOk` 计入 `pass`：control 档要求 v5 文案税较 v4 对照至少下降 50%，overlap 档至少下降 75%。

```sh
export PATH=/opt/homebrew/bin:$PATH
node scripts/probe-scheduling-benchmark.mjs --self-test
node scripts/probe-scheduling-benchmark.mjs --mode simulated --scenario all --seed 61001
node scripts/probe-scheduling-benchmark.mjs --mode live --scenario heterogeneous --arm async8 --seed 62003
node scripts/probe-scheduling-benchmark.mjs --mode live --scenario heterogeneous --arm async8-overlap --seed 62003
node scripts/probe-scheduling-benchmark.mjs --mode live --scenario investigation --arm async8 --seed 62005
```

## 文件说明

- [probe-scheduling-benchmark.mjs](probe-scheduling-benchmark.mjs) 在受控模拟与真实模型下对照 `react`、`batch`、`async8` 与 `async8-overlap` 四臂，验证纯串行退化、等时合并、异构长尾重叠、局部错误宽限、全慢零采样以及去清单化多工具调查，并记录静态输入税、零动态通知、v4 对照的固定调度文案税分解（control ≥50%、overlap ≥75%），以及 `toolOverlapMs` / `llmOverlapMs` / `nonModelMs` 三种计时口径。
- [probe-incident-scheduling.mjs](probe-incident-scheduling.mjs) 在单条结账告警上对照逐步 ReAct 与八槽异步 ReAct，验证证据驱动的查询链、结论和延迟。
- [probe-annotation-scheduling.mjs](probe-annotation-scheduling.mjs) 用真实 Chat Completions、受控初查与账本工具，逐条核对原始声明、宿主执行、返回材料、最终标签和证据。
- [probe-async-scheduling.mjs](probe-async-scheduling.mjs) 在真实模型会话中运行物流、月结、封存归档、报销、收款和通知案例。工具在临时会话中生成业务编号和可控的完成次序。物流和封存各有一组提示词对照。通知对照保持同一提示词和输出格式，只在工具错误信息中增加“邮件投递失败”。
- [check-package.mjs](check-package.mjs)：`npm run test:package` 的执行脚本，依次完成以下五步断言（任一步骤失败均打印具体条目并以非零状态码退出）：
  1. **构建与打包**：在临时目录执行 `npm pack --json --pack-destination`，核对产出的 `.tgz` 文件名与 `package.json` 的 `name`、`version` 完全一致。
  2. **归档条目白名单核验**：直接解析 `.tgz` 内部的 tar 文件头（支持 POSIX ustar 与 pax/GNU 长路径），断言归档内仅包含 `package/dist/src/**`、`package/package.json`、`package/README.md` 与 `package/LICENSE`，严禁混入 `src/`、`test/` 或 `openspec/` 源码，并确认 `dist/src/core/prompts/` 下的五份提示词 Markdown 资产（`foundation/baseline.md`、`foundation/guard.md`、`compaction/summary.md`、`scheduling/base.md`、`scheduling/control.md`）均在包内。
  3. **源码外独立安装**：在临时消费者目录执行 `npm install --omit=dev --ignore-scripts`，验证安装后的 `node_modules/solaris-agent` 结构完整。
  4. **ESM 运行时端到端消费**：在临时目录运行仅从 `"solaris-agent"` 根入口导入的 `consumer.mjs`：通过 `import.meta.resolve` 确认模块解析自临时目录自身的 `node_modules`，覆盖 generation 冷重开幂等、交互式 `read_artifact` 续读与撤权、压缩召回（`recall`）主链、延迟工具发现（`search_tools`）主链、P2 工具调度（control 档 `toolScheduling: {}` + `maxConcurrentTools`：业务工具发布 `queue_id`/`force_serial`，并发布 `background_task`；干净首轮没有以 `<tasks ` 开头的系统消息，首条 system 以 control 静态前缀结尾，含 `queue_id` 与 `force_serial` 且不含 `Example background_task arguments`；只有模型必须感知仍在运行的同批任务或迟到结果时才出现 `<tasks view="snapshot"` 或 `tool_scheduling_results`；同一普通工具两调用并发重叠，宿主参数剥离 `queue_id`/`force_serial`，按实际送达收敛完成而不假设固定轮次）主链及按需技能发现（`discoverableSkills`、`search_skills`/`load_skill`、撤权零泄露与删盘冷重开幂等）主链。同一临时目录还运行同轮打断的存活子调查与未认领冷恢复用例。
  5. **TypeScript 严格类型消费**：在临时目录生成 `consumer-types.ts`，使用 `--noEmit --strict --traceResolution` 运行 `tsc`，确认类型声明完全解析自消费者 `node_modules/solaris-agent/dist/src/index.d.ts`，未回退读取仓库源码树。
