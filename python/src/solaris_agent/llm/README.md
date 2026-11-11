# llm:单次模型协议调用

**用途**:单次模型 wire 编码、发送与流解码,以及输入 token 估算。

**架构位置与职责边界**:核心先冻结逻辑内容,协议层只负责一次发送与解码——不重读 timeline、不选择其他模型、不提交业务成功;重试由 core/model 裁决;provider 与模型目录属于 definitions。职责详情见 [arch_example/llm](../../../../arch_example/llm/README.md)。

**当前功能**:`ChatCompletions`(OpenAI 兼容 SSE 流式协议)与 `estimate_input_tokens` 已从 python_old `llm.py` 原样搬入(仅改 ModelError 导入路径),解析器为已验证代码,保留原风格;文本/reasoning 有序 blocks、usage 解析、工具调用解码均在。`estimate_input_tokens` 现由 [core/model](../core/model/README.md) 的最小预算检查调用(wire 输入 UTF-8 字节 / 3 向上取整)。真实发送需另行安装 `aiohttp`(运行时函数内导入,包依赖为零)。

语义输出与传输流分开计量,公式见根 [输出正文与传输流各自有界](../../../../openspec/specs/session-service/spec.md)。语义字节是解码后的正文、推理与工具参数文本的 UTF-8 长度,上限 `min(maxOutputTokens, contextTokens) × 4` 并夹在 1–8 MiB;超限 `model-output-too-large`。传输字节是 `iter_chunked(8192)` 读到的原始块,上限 `max(4 MiB, 语义上限 × 8)` 并夹在 64 MiB,模型条目的 `streamByteLimit` 只替换这一上限;超限 `model-stream-too-large`。单个 SSE 帧(含尚未收齐的残留)超过 1 MiB 同样是 `model-stream-too-large`。两种超限都不可重试;已经产出的 usage 事件仍由 attempt 保留。模型条目按请求的 wire 名匹配(`wireModelId`,否则 `id`)。

usage 事件在本层形状归一(`_usage`:五字段映射、非负安全整数、非整数/负/超精度/`bool`/非数一律 `invalid-usage`)并累计折叠(`_fold_usage`:`usage` 按字段覆盖、省略保留,`finalFields` 取本块实际报告且被协议确认为最终的字段,仅 `choices == []` 的用量块确认;临时块字段只进 observed),原样产出为 usage 事件;不做跨事件跨字段拒绝。未实现:其他协议、credential resolver 模块、估算校正（输入仍是 UTF-8 字节/3，headroom 固定 0）。压缩路径不在本层，已由 [core/execution/compaction.py](../core/execution/compaction.py) 落地。

**文件**

- `__init__.py`:包入口,再导出 `ChatCompletions` 与 `estimate_input_tokens`。
- `chat_completions.py`:拷自 python_old 的协议实现;`stream(request)` 接受 `{provider, payload, secret}` 并产出 delta/usage/result 事件;`_usage` 形状归一 + `_fold_usage` 累计折叠(按字段覆盖、finalFields 确认集合);`_stream_limits` 按模型声明计算语义与传输上限,流内分别累计。

**共同合同**:[根 openspec](../../../../openspec/) · [multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md) · [generation-channel](../../../../openspec/specs/generation-channel/spec.md)(Chat Completions typed reasoning 内容)
