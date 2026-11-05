# tool：从模型调用到可审计回执

tool 管理模型 ToolCall 的准备、授权、派发、证据保存、模型可见投影、回执配对与批次纪律。原 ToolCall 身份由模型响应决定:证据保存宿主执行的原始结果,投影派生有界的模型可见内容,回执把 assistant tool-call 消息与该调用的终态在同批配对,之后由 [conversation/execution](../execution/README.md) 推进下一次模型请求。

## 架构位置与职责边界

"证据—投影—配对"是单向链:投影不是新证据,回执也不能替代原结果。调用路径是:选定已注册且在 channel 上限内的工具 → 批次校验(end 独占)→ 固定原始与解析参数(schema 与 parse 产物各校验一次)→ 逐 call 对 prepared 值检查当前执行权,并在派发前复查停止决定 → 派发宿主回调或系统工具 → 保存证据(内联或 artifact 文件)→ 有界投影 → 与原 ToolCall 成对提交。公开声明归 [definitions](../../definitions/README.md)(`defineTool`),server 级注册表与有效工具集归本模块 `registry.ts`;持久化经 [session](../../session/README.md) 的提交边界(`ToolChain` 端口),本模块不直接追加 Journal。停止优先:批次执行被取消信号打断时不提交任何记录,已收尾 turn 的追加成为空操作。

扩展阅读:[arch_example/core/tool/README.md](../../../../arch_example/core/tool/README.md);共同合同与记录形状:[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[F5 工具层共同记录形状](../../../../openspec/changes/rewrite-native-sdks/design-f5-tools.md)。

## 当前能力

F5 已实现 interactive 主 conversation 的工具层(generation 仍无工具):

- **批次执行**(`batch.ts`):`runToolBatch` 串行按模型顺序执行一批 toolCalls;批内含 `end` 与其他调用 → 整批 `not-executed`/`invalid-batch`;`end` 单独成批 → 参数校验后作为 turn 的显式完成信号收束当前 turn(交互主对话里参数即 turn output;workflow 调查里参数即候选,由父流程 `ctx.investigate` 采用);`limits.maxToolCalls` 在批次派发前检查,超出 → turn failed/`tool-limit`。每个 call 的链路顺序固定:定义查找(未启用名 → not-executed/`unknown-tool`)→ schema 校验 + `parse`,并对 parse 产物再过一次 schema(失败 → not-executed/`invalid-arguments`,停在授权之前)→ prepared 序列化 >1MiB → not-executed/`tool-arguments-too-large`(同样不派发、不落 artifact)→ 授权:`tool.arguments` 携带的是 prepared 对象本身(rawArguments 原文与 prepared 一并持久),宿主看到的就是将要执行的值;false → not-executed/`forbidden`,unknown → 整个 turn blocked → 派发前复查停止信号:停止已落盘而本调用尚未派发 → not-executed/`cancelled`(保存的停止优先于宿主刚给出的放行,外部动作零次)→ 执行同一份 prepared → 证据 → 投影。宿主 execute 由 turn 的取消信号协作限定(执行中被停止即以 failed/`result-unknown` 收尾,不提交成功);提交粒度按 `replay` 分档(D1,根裁决 [design-async-boundaries](../../../../openspec/changes/rewrite-native-sdks/design-async-boundaries.md) §5.2 裁决 3):`replay:'safe'` 批保持整批一次提交(assistant 消息 + 全部 call 终态 + 回执同批落地,派发开始的硬崩溃不落任何事实,恢复可整批重跑);`replay:'unsafe'`(缺省)的调用在各自 dispatch(授权通过、停止复检之后)前逐调用落一条 `running` 派发标记(`markDispatch`,带已 parse 的 prepared 快照;与已提交声明共存于同一次 `flush`),该提交同批携带声明与本批此前调用已产生的事实,并给尚无记录的同批调用补无 prepared 的 `running` 标记以保持声明配对;该调用到达派发时再写入实际 prepared——硬崩溃后重放为"已派发、结果未确认",由恢复收束为 failed/`result-unknown` 并配对收尾回执,不谎报 not-executed、不判 corrupt。批内含协调调用时声明必须先落盘(E2,该调用可能挂起等待),同批为每个声明调用写一条 `running` 派发标记(`declareRunning`,prepared 为 null；普通 unsafe 调用到达派发时由 `markDispatch` 保存真实 prepared，协调等待的接纳由 `admitCall` 保存 prepared):此形态下硬崩溃后重放为"已声明、派发未确认",由恢复收束为 failed/`result-unknown`,不再出现只声明而未配对、被重放判为 corrupt 的历史。
- **证据与 artifact**(`evidence.ts`):结果 JSON ≤8KiB 内联 `{value}`;超限写 session 目录 `artifacts/<sha256>.json` 不可变文件,记录 `{artifactRef, bytes}`。`readArtifact` 按 artifactRef(64 位十六进制,防路径穿越)+ 字节 offset/limit 有界读取(每次上限 8192 字节,offset 对齐 UTF-8 字符边界,不可前进的分片报 `invalid-arguments`),返回 `{artifactRef, text, nextOffset, done}`。系统 `read_artifact` 的读取按材料而非读者裁决:引用先对**本对话 own 引用集**核对(`arguments.ts` 的 `ownedRefs`:本对话已声明 call 的 `argumentsRef`/`preparedRef` 标记与 `evidence`,含本批已 staged 的 call)——不属于 → failed/`artifact-not-found`,不泄露存在性,且核对先于授权(宿主零问询);属于 → 依次两次 `action:'read'` 授权：先以 `read_artifact` 自身的读取参数核验原操作策略，再以产出工具的 prepared 参数核验材料权限，两次均携带产出工具声明的 sources；只有前一问放行才为资源问询物化产出的 preparedRef 并询问后一项；操作拒绝时不读 artifact，资源拒绝时不读请求的证据结果正文或交付切片；全放行后读出一页。
- **投影**(`projection.ts`):`toModel` 收证据独立副本,缺省用有界 JSON 文本;UTF-8 字节上限 8192,截断标记与 `[artifact:<ref>]` 引用行始终保留在界内;投影失败保留证据、call 以 failed/`invalid-projection` 收尾。投影只影响本轮可见,不改证据。
- **记录形状**(`records.ts`):`call:<callRef>`(uuid)持 `{callRef, name, rawArguments, prepared(null=未到达 parse), status: running|succeeded|failed|not-executed, evidence?, error?{code,message}, turnId, requestId}`;`running` 有三种来源——协调等待的接纳(`admitCall`,带 prepared 快照)、提前落盘的批次声明标记(`declareRunning`，或 unsafe flush 的 `declareUnrecorded`，均为 prepared:null)与 `replay:'unsafe'` 调用自身主 dispatch 前的逐调用派发标记(`markDispatch`,带 prepared 快照,终态按同 id 覆盖);assistant 消息 `{role:'assistant', content:'', toolCalls:[{callRef, id(=providerCallId), name, arguments}], turnId, requestId}`;tool 回执消息 `{role:'tool', callRef, name, content(有界), isError, turnId, requestId}`(两种消息都记产生它们的 turn),call 终态与回执同批、下一请求按历史顺序携带。
- **schema 校验**(`schema.ts`):受支持的 JSON Schema 子集(`type`/`enum`/`properties`/`required`/`items`),不实现完整 schema 类型系统;根节点必须为 object(由 `defineTool` 声明期保证)。
- **注册表与系统工具**(`registry.ts`):server 级 `registeredTools`(重名 → `invalid-tool-name`);channel `tools` 为上限,装配时未知名 → `invalid-channel`;启用了用户工具的 conversation 额外注入系统 `end` 与 `read_artifact`(保留名,宿主注册被 `defineTool` 拒绝)。F6 起 `end` 可按场景锁定参数 schema(`lockedEndTool`,workflow 调查声明的候选 schema),`effectiveTools` 接受该替换。
- **end 收束**(`end.ts` 的完成义务文本 + `batch.ts` 的 end 批次):`END_OBLIGATION`(调查 system 前缀声明的 end 义务)与 `END_FEEDBACK`(纯文本停止后的运行时完成协议反馈)由 SDK 自动组装,宿主不手写控制提示。end 单独成批收束后,其 call 终态记录带 `evidence`:候选结构化值走与其它工具结果相同的证据路径(序列化 ≤8KB 内联 `{value}`,超限写内容寻址 artifact 并记 `{artifactRef,bytes}`),回执只是该候选的有界投影。因此父流程在 `read` 授权下用 `ctx.toolFacts`/`ctx.readToolValue(endRef)` 读回与候选一致的值,而非 `invalid-workflow-call`。
- **证据读回**(`evidence.ts` 的 `evidenceValue`):按 call 的 `evidence` 记录读回完整值(内联直接复制,artifact 从文件解析),供 workflow 的 `ctx.readToolValue`。

未实现:MCP 装配、并行批次(合同禁止预建)、活动投影与按边界的工具事实页(F11)。F6 已提供 `callRef` 定点读取:`WorkflowContext.toolFacts`/`readToolValue` 读本流程已提交的 call 与完整证据值,不遍历内部日志树。

## 文件

- `batch.ts`:`ToolChain`/`CoordinationChain`/`CoordinationOutcome`/`BatchOutcome` 端口(`conversationId` 把消息 id 定到所属 conversation;`coordination`/`readyToFinish` 是 F7 委派钩子——保留名调用即使未出现在工具列表里也路由到 [delegation](../conversation/delegation/README.md),`staged` 事实与回执同批提交,`start` 在批次落盘后才跑)与 `runToolBatch` 批次执行(end 独占、串行派发、授权三态、参数准备、证据/投影/终态回执、tool-limit、end 收束;按 `replay` 分档提交——`declareRunning` 为含协调调用的批次全体落声明标记，`markDispatch` 在 unsafe 调用主派发前保存 prepared，`declareUnrecorded` 同批补齐尚无记录的声明调用);`read_artifact` 分支的 `ownedArtifacts` 只收当前固定分支 History 与本批 draft 的原调用引用，`scopeOf` 按操作和原产出资源依次授权。
- `evidence.ts`:内联/artifact 证据存储(`storeEvidence`)、`artifactsDirOf`、`readArtifact` 有界读取、`evidenceValue`(按证据记录读回完整值)与常量(8KiB 内联界、4096 读取上限)。
- `projection.ts`:`projectedContent`(toModel/缺省 JSON + 引用行 + 截断标记的统一字节界)、`boundedText`、`errorContent`。
- `records.ts`:`CallRecord`/`CallEvidence` 形状、call/回执消息构造、`parseCall`/`loadCalls` 重放校验、`callsAlreadyClosed`(迟到提交不重写已收尾 call)。
- `arguments.ts`:`prepare`(schema → `parse` → 再校验的独立快照)、`oversizedRaw`/`oversizedPrepared`(派发前 1MiB 界)、`referenceArguments`/`referencePrepared`(>64KiB 只留 artifact + `argumentsRef`/`preparedRef` 标记)、`ownedRefs`(一条 call 可供读回的 artifact 引用集)。
- `registry.ts`:`buildRegistry`/`requireKnownTools`/`effectiveTools`(可注入锁定的 end 工具)/`modelTools`/`lockedEndTool` 与系统工具 `END_TOOL`/`READ_ARTIFACT_TOOL` 声明。
- `end.ts`:调查完成义务的系统前缀文本 `END_OBLIGATION` 与运行时纠正反馈 `END_FEEDBACK`;end 终态记录(含候选作为 `evidence`)由 `batch.ts` 的 end 收束路径构造。
- `schema.ts`:`schemaError` 最小 JSON Schema 子集校验。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
