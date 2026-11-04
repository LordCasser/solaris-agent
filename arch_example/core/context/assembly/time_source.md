# time_source.py

时间获取,可注入源(测试可控)。冻结边界:时间在 request 准备时取一次并随 payload 冻结,同一 request 的所有 attempt 复用,重试不重取——这是冻结请求合同与 KV 前缀稳定(优化项)的共同要求。

参照:Grow agent 的 prompts/资产与 src/prompt/ 组装器分离;资产见 [prompts/](../prompts/README.md)。
