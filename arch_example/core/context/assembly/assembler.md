# assembler.py

分层组装入口。顺序 L0 固定围栏(prompts/foundation)→ L1 声明指令(channel/role instructions,来自 definitions)→ L2 环境段(prompts/sections 模板+生效工具集/身份参数,时间经 time_source 取一次)→ L3 历史投影(history_prefix 的冻结区间)。职责:加载资产、填充占位、拼接;不含业务判定。

参照:Grow agent 的 prompts/资产与 src/prompt/ 组装器分离;资产见 [prompts/](../prompts/README.md)。
