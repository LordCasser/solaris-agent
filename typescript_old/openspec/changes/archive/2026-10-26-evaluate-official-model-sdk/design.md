# 评估结论

保留当前 `chatCompletions`。本 change 交付可复现实验与明确取舍，不迁移生产实现。详见[证据、重现命令和限制](../../../../docs/model-sdk-evaluation.md)。

## 不变量与实现边界

core 在持久登记 attempt、复核当前权限和取得许可后调用 `EndpointProtocol.stream`。同一调用只能发一个 HTTP 请求；core 已冻结的 payload、原次数和 deadline 是唯一恢复依据。protocol 只把本次传输映射为 delta、累计 usage、完整 result 或脱敏 `ModelError`。

候选为官方 npm 包 `openai@7.43.0`，检查已安装源码，使用公开 `chat.completions.create`、`signal`、`maxRetries: 0`、`baseURL`、header 配置和 `asResponse()`。不采用 SDK 内部私有 SSE API、ChatCompletionStream 高级聚合器、tool runner、provider 自动认证或新的恢复层。

## 实测与判断

33 组本地场景对现有实现与 SDK typed stream 各发送相同原始字节。除预先取消各为 0 次外，每个实现每组恰好 1 个 HTTP 请求。重试关闭、多 endpoint 独立凭证、Bearer/X-API-Key、max_tokens/max_completion_tokens、工具 delta、usage 与 UTF-8/CRLF 拆包均可配置或正确传递，不构成拒绝理由。

真正阻碍是 typed stream 不暴露 `[DONE]`，缺少 sentinel 的 EOF 与带 sentinel 的完成都正常返回，且 sentinel 后数据被丢弃。实验对四个不同无效输入的 SDK 事件数组与正常输入做完全相等断言；普通归约器无法补回已丢失的证据。SDK 也不提供当前 512 KiB 总 wire 上限和 fatal UTF-8 检查。后两项可以通过额外字节拦截解决，但拦截层会重新引入要替代的原始流责任。

`asResponse()` 实验确认可原样读到包括 `[DONE]` 和半帧在内的字节，因此并非 SDK 无法保留原始数据。此路线绕过 typed stream，仍要维护自有 SSE 解析、完整性校验、工具聚合和 usage 归一化；非 2xx 仍由 SDK 构造包含 provider body 的异常，需要映射并保留脱敏边界。当前窄协议下，相比直接 Node fetch，没有实现代码减少的证据。

候选包没有必需运行时依赖，但 tarball 为 3,559,181 B，解包文件总计 22,916,510 B、4,017 个文件。这是完整安装成本，不是根 import 的内存或前端 bundle 大小。安装成本是次要取舍，不能单独据此拒绝官方 SDK。

## 保留与后续

维持现有 parser、请求编码和受控测试；不为采用 SDK 放宽现有终态，不加私有 API 依赖、fetch 拦截框架或兼容开关。以后新增协议确有收益，或公开 SDK 流能保留终止证据时，应以同一实验重新评估。该重新评估是未来决定，不是当前尚未完成的迁移承诺。

本次是受控兼容 endpoint 测试；没有使用真实模型、业务数据或凭证，没有证明全部第三方 provider 兼容。生产行为未改变，根合同无需 delta。native-runtime delta 记录模型客户端替换前必须验证的约束，经独立交叉审查确认后合并与归档。
