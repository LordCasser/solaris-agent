## 1. 受控比较

- [x] 核对官方 `openai@7.43.0` 的单次发送、重试关闭、显式 URL/凭证和取消；记录源码与实际下载/解包成本。
- [x] 用相同原始字节比较工具增量、完整/未知 usage、空事件、坏 JSON/UTF-8、终止标记、尾部数据、断流、取消、HTTP 错误和重定向；保存 33 组可重现断言。
- [x] 比较公开 raw Response 路线，确认它保留原始字节，但不能移除当前自有 parser 和终态责任。
- [x] 根据可重复反例决定保留现状，记录 typed stream 的具体阻碍和可通过映射解决的差异，未增加生产依赖或改变共同语义。

## 2. 验证与文档

- [x] `npm test`：182/182；`npm run check`：通过。
- [x] `npm run test:package`：1/1，保留根入口与可选 MCP 的消费者边界。
- [x] 手动 `evaluate-openai-sdk.mjs`：33 组对照与 raw Response 字节断言通过；未调用真实 provider。
- [x] 更新 proposal、design、native-runtime delta 与语言架构/开发文档，如实区分“评估完成”与“SDK 迁移”。
- [x] 父代理独立阅读证据并重跑 33 组与 raw Response 断言通过；合并 delta，执行严格校验与归档链接检查后归档。
