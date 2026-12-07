## ADDED Requirements

### Requirement: 线层上游错误提取与 invalid_request 溢出识别齐平

在 `model-catalog@1.1.0` 中，L2 `wire` 在 HTTP 非 2xx（HTTP 407 除外）、2xx 非 SSE JSON 错误体与 SSE 错误帧三条路径上 MUST 统一提取 `status?` 与 `upstream.{type?, code?, message?}`（JSON 错误对象按 `message` → `detail` 提取，非 JSON 非 2xx 跳过 `<!doctype`/`<html` 原始网页倾倒并提取纯文本摘录，去除首尾空白并按 UTF-8 码点边界截断至 `<= 4096` 字节，不做 SDK 侧脱敏改写）；`GENERIC_OVERFLOW_ERROR_TYPES` MUST 包含 `"invalid_request"` 并按 ASCII 小写无关匹配同时拒绝除 `400`/`413` 外的其他数值型 `code`。

#### Scenario: invalid_request 报告上下文超窗触发自动阻塞压缩并保留上游详情
- **WHEN** 上游 HTTP 400 返回 `{"error":{"type":"invalid_request","message":"prompt is too long: 150000 tokens > 128000 maximum"}}`
- **THEN** L2 `wire` 归类为 `context-overflow`（保留 `status: 400` 与 `upstream.{type, message}`）并允许自动阻塞压缩重试
