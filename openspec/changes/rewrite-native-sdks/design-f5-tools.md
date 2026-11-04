# F5 工具层共同记录形状(三语言合同,实现须对齐)

Python 领跑实现;TS/Rust 对齐本文件。字段名 snake/camel 按语言惯例,wire 键名一致。

## 宿主声明(define_tool)

name(唯一,保留名 end/read_artifact 拒绝)/description/parameters(JSON schema,校验用)/parse(可选,参数转换)/execute(回调,收 ToolContext)/toModel(可选,模型投影回调——A 债务收编前的既有作者能力)/sources(材料来源列表,默认 [])/replay("safe"|"unsafe",默认 unsafe)。registry 为 server 级(create_agent_server(registeredTools));channel 声明 tools=[name...] 取交集且为上限。

## 持久记录(同一提交批次边界内)

- `call:<callRef>`(callRef=uuid):{callRef, name, rawArguments(模型原文字符串), prepared(parse 后值或 null), status: succeeded|failed|not-executed, evidence?(见下), error?{code,message}, turnId, requestId}。not-executed=授权拒绝/批次拒绝(未派发)。
- assistant 消息(toolCalls):{role:'assistant', content:'', toolCalls:[{callRef,id(=providerCallId),name,arguments}]}。
- tool 消息(回执,历史条目):{role:'tool', callRef, name, content(有界文本), isError}。配对:tool 消息必须引用存在的 call;call 终态与 tool 消息同批;下一请求按历史顺序携带。

## 证据与投影(§1.9 三分)

evidence=原始返回值:≤8KB 内联 {value};超限写 artifact 文件(session 目录 artifacts/<sha256>.json)记 {artifactRef, bytes}。模型可见投影=toModel(evidence 副本)→文本,施加 UTF-8 字节上限(默认 8KB)与截断标记;无 toModel 用有界 JSON 文本。投影只影响本轮可见,不改证据。read_artifact 工具(系统):按 artifactRef+byte offset/limit 有界读取,过当前 read 授权。

## 批次语义(串行,end 独占)

同批 toolCalls 按模型顺序**串行**执行;批内含 end 与其他调用→整批拒绝(not-executed,invalid-batch);end 单独成批时执行 end 语义(候选提交,归 F6——F5 仅做:interactive 中 end=收束当前 turn 的显式完成信号,end 参数经 readOutput 类校验后作为 turn output)。

## 授权

每次派发:action='execute', tool={name,arguments}, sources=声明∪调用链材料来源;证据后续读取:action='read' 同 sources。false→call failed/forbidden(not-executed?——定为 not-executed+error.forbidden,未派发);unknown→blocked(整个 turn 阻塞,可 cancel)。

## 预算

channel limits.maxToolCalls 每 turn 上限(超出→turn failed/tool-limit);工具证据字节计入 1MiB 单批上限(超限走 artifact 后引用仍受消息有界限制)。

## 禁止

不预建并行批次(债务 parallel-tool-batch 提案在案);不建 MCP(F5 后独立);不建通用 ToolContext 扩展点(signal/deadline 由执行层闭包持有)。
