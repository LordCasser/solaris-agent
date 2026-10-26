## 1. 合同与配置

- [x] 1.1 核对 P1 的完整预算、冻结请求、工具配对、取消和恢复合同；将 W-05 限定为 conversation 的阻塞压缩。
- [x] 1.2 为 `GenerationConfig.generate.context` 及 conversation role 增加 `headroomTokens`、`keepRecentTokens`，并在装配时验证 `0 < keepRecentTokens < B`。

## 2. 阻塞压缩

- [x] 2.1 实现闭合历史前缀选择；保留近期历史、当前输入和完整工具调用/回执组。
- [x] 2.2 将源范围、摘要 requestRef 和一次性机会写入现有 JSONL 检查点；摘要无工具、同 endpoint/model/deadline，独立最多两次 attempt。
- [x] 2.3 校验五节摘要和来源 ID，保留原输入原文及主体、requestId、submissionId、messageId、entry 标识。
- [x] 2.4 对完整替换块重新估算；通过后同批提交 replacement、request 关系和 conversation 当前请求，继承主请求剩余额度并保留旧 payload。
- [x] 2.5 实现取消、迟到结果和恢复边界；未完成摘要从原检查点继续，已保存候选不重新采样。

## 3. 定向验收

- [x] 3.1 验证滚动摘要保留所有输入、原始近期历史及冻结请求，且摘要 usage 与主请求分离。
- [x] 3.2 验证摘要两次 attempt 上限、主请求额度预留、context-overflow 共用一次机会，以及主请求额度用尽时不启动摘要。
- [x] 3.3 验证无效/不缩短候选、原文导致完整请求仍超限、摘要源自身超限均失败且不采用；覆盖闭合工具调用/回执配对。
- [x] 3.4 验证取消期间迟到成功/错误不会采用，queued 输入按原规则 discarded；验证摘要在途与候选已保存两种重启路径。
- [x] 3.5 运行最终全量回归并确认受影响的 P1/P2 路径；另验摘要采用批次的部分写入恢复。
