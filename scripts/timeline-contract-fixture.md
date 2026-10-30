# Timeline 共同 HTTP 验收夹具

这是受控测试的宿主约定，不是新增产品配置或公共 API。父脚本 `check-timeline-contract.py` 从外部驱动真实 HTTP/SSE 与本地假 provider；各语言 adapter 只装配公开 SDK，不自行实现分支或 rewind。

## 启动

- TypeScript：`node typescript/dist/test/timeline-contract-server.js`
- Python：`python/.venv/bin/python python/scripts/timeline-contract-server.py`
- Rust：`rust/target/debug/examples/timeline_contract_server`

读取 `PORT`、`SOLARIS_DATA_DIR`、`SOLARIS_ENDPOINT`（带 `/v1`）、`SOLARIS_CONTEXT_TOKENS`（默认 8192）及 `SOLARIS_MAX_OUTPUT_TOKENS`（默认128）。provider/model 为 `fixture`/`contract-model`，chat-completions，固定测试 credential `local-model-key-not-a-real-secret`。implementationHash 固定 64 个 a；定义版本 `1`，请求/输入期限至少 30 秒。

HTTP 使用公开 adapter，认证 Bearer `local-contract-token-not-a-real-secret`，固定 principal `{namespace:"fixture",id:"owner",scope:"team"}`；authorize 返回 true。服务启动后按现有公开列表与 resume 入口显式恢复已有会话。SIGTERM 正常 close，SIGKILL 由父脚本注入。

## chat channel

公开 interactive channel `chat`，无工具，instructions `Contract chat.`，conversation 同一 fixture model，输出预留 128，keepRecentTokens 256，队列至少可接纳 2 项。不重写用户文本或模型响应。按实际 HTTP branchId 接纳/取消。

## flow channel

公开 workflow channel `flow`，角色 `worker` 调查、`finish` 直接请求。

- `parseInput`：要求字符串，返回 `{value:原字符串,token:新UUID}`。token 用于证明续行不重新解析。
- `initial`：返回 `{stage:0,initial:新UUID}`。initial 用于证明续行不重跑 initial。
- `progress`：返回 `{stage:checkpoint.stage}`。
- `readOutput`：解析 JSON。
- `worker`：同一 model，instructions `Contract investigation.`，可用本机 `lookup`，end schema 为 object、必需 string `answer`、additionalProperties false。
- `lookup`：参数 object、必需 string `query`、additionalProperties false；正常返回结构化 data `{evidence:"saved"}`。
- `finish`：同一 model，instructions `Contract finish.`，无工具。

advance：

1. stage 0：`investigate("probe","worker",input.value)`；working 时返回。完成后读取其 toolFacts，并 `save({stage:1,initial:原值,investigationRef:child.ref})`。
2. stage 1：先读取 checkpoint 中 investigationRef 的 toolFacts（续行时这里必须能读取明确继承的原事实），再 `request("finish","finish","phase-final|" + checkpoint.initial + "|" + input.token)`；working 时返回。
3. 直接请求完成后 finish JSON：`{text:result.text,initial:checkpoint.initial,token:input.token,names:facts.items按顺序的name}`。

父 provider 先对调查返回 lookup 调用，下一次返回合法 end；对 phase-final 请求可阻塞，供验证父检查点、忙时拒绝与取消后续行。重启后仍用原持久数据，适配器不得维护一套外部 branch/seed 状态。

## 范围

HTTP 夹具验证实际 payload、分支历史与分页、CAS/幂等、显式续行、父子安全点、旧输入 SSE、取消和进程重启。授权等待、线程/future 中断、半行写入、索引访问/分配计数等细粒度故障由原生测试覆盖。真实 provider/MCP、主机断电不在本地夹具证据范围内。

`check-large-response-contract.py` 复用同一公开宿主，设置 context 为1,000,000、输出预算为200,000，默认协议的512KiB wire限制不变。本机 provider 分别返回300KB、500KB正文及转义/交错reasoning内容；检查output、response、messages、冻结head、冷打开、下一轮wire和物理Journal批次上限。Journal中不再保留这两段完整ASCII正文，canonical正文由原响应引用。core的1MiB输出限制保持不变；自定义Protocol、控制字符膨胀、正文文件写失败及坏引用另由原生测试覆盖。

`check-tool-arguments-contract.py` 使用同一预算及wire上限，额外装配interactive `tools` channel（instructions `Contract large tools.`），只选用全局注册的`large`工具。其schema为object，必需string `blob`，可选string `slot`，additionalProperties false；parse保持输入，执行返回`{bytes:blob的UTF-8字节数,sha256:blob的SHA-256十六进制摘要,slot:slot或空字符串}`。channel固定implementationHash为64个a，不受flow专用测试环境覆盖。

每个会话输入48KB，provider给出200KB、490KB、520KB参数、转义内容或同批两个230KB调用。检查原始arguments字符串（包括空白）、provider ID、call配对、工具回执、冷读与下一轮冻结payload，所有Journal批次仍不超过1MiB。另在工具回执已进入下一次模型请求、最终响应尚未返回时SIGKILL；重启须复用同一冻结请求和已完成工具事实。parse转换快照、准备阶段重启和文件IO故障由原生测试覆盖。
