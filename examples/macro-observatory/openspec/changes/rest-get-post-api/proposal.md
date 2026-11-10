## Why

示例 HTTP 层把查询字符串和路径 ID 当作 GET 参数，并且 `status()` 会在读取时同步 session。这不符合「SDK 不提供 Web 包装；example API 只用无参 GET 与其余 POST」的约束。

## What Changes

- 无参读取保留 GET：`/healthz`、`/api/status`、`/api/latest`、`/api/activity`、`/api/reports`。
- 报告过滤、按 ID 读取和行情序列改为 POST `/queries` 或 `/lookups`。
- GET 不再触发发布或取消；同步仍由启动导入和 2 秒定时器负责。
- 错误体统一为 `error.code` / `error.message`，并按媒体类型、正文大小和字段校验返回 400、401、404、405、413、415、422、503。

## Capabilities

### New Capabilities

无。

### Modified Capabilities

无共享 SDK 合同。这是 example 投影 API。

## Impact

`src/macro/http.ts`、`status()` 的读取路径、HTTP 测试和 `docs/macro-observatory.md`。页面客户端另行改接。不修改 MCP、Docker 或 SDK 包。
