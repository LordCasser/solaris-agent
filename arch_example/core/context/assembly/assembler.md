# assembler.py

分层组装入口。顺序 L0 固定围栏(prompts/foundation)→ L1 声明指令(channel/role instructions,来自 definitions)→ L2 环境段(生效工具集/身份参数,时间经 time_source 取一次)→ L3 历史投影(history_prefix 的冻结区间)。职责:加载资产、填充占位、拼接;不含业务判定。

> L0/L1 已物理存在于持久历史第 0 条消息（前缀只组装一次），L2/L3 不在本目录实施；`prompts/sections` 模板已随评估删除，现行上下文组装在 `context/model_messages`（`messages.py`/`messages.ts`/`messages.rs`）。见同目录 [README.md](README.md) 的状态说明。

参照:Grow agent 的 prompts/资产与 src/prompt/ 组装器分离;资产见 [prompts/](../prompts/README.md)。
