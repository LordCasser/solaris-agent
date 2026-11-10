## 1. Implementation

- [x] 1.1 将带参数的报告与行情读取改为 POST，无参读取保留 GET。
- [x] 1.2 `status()` 改为纯读，GET 不再提交或取消 session。
- [x] 1.3 统一错误体，并校验方法、查询字符串、JSON 正文、未知字段和值域。

## 2. Verification

- [x] 2.1 更新 HTTP 测试，覆盖新路由、错误码和 GET 不发布。
- [x] 2.2 `npm run check` 通过。`tsc -p tsconfig.json` 与 Vite 构建后，`macro-dashboard` 与 `macro-service` 共 32 项通过。
