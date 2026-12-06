# `internal/util` — 规范 JSON、严格数值解析、可注入时钟与标识校验（L0）

本包位于 Solaris Go SDK 6 层 DAG 的 **L0**，仅依赖 Go 标准库、`github.com/google/uuid` 与同层 `internal/errors`，提供跨语言逐字节一致的底层纯函数与全局时钟原语。

## 职责边界

- **规范 JSON 与严格解析**：实现禁用 HTML（`<`/`>`/`&`）与 `U+2028`/`U+2029` 转义的 `EncodeJSONString`/`CanonicalJSONBytes`/`MarshalNoEscape`、`DecodeStrictJSON`（`UseNumber` + 尾垃圾拒绝）、基于 `math/big.Rat` 的精确安全整数解析 `ParseSafeNonNegInt`、`CheckedAddSafeInt`（`503 usage-overflow`）以及 `OnlyKeys`/`DeepCloneJSON`/`SHA256Hex`。
- **可注入时钟**：通过 `atomic.Pointer` 托管进程级 `Clock`（默认 `SystemClock`），提供 `CurrentClock`/`UseClock`、防 `int64` 溢出的毫秒时长夹取 `SafeDurationMS` 及自动封顶至 `9999-12-31T23:59:59.999Z`（`MaxRFC3339ISO`）的 UTC RFC 3339 毫秒时间戳工具。
- **跨语言标识符与编码**：提供 UUID、Profile/Conversation/Session/Request/Tool/Change/Artifact/Continuation/Unit 标识校验、Windows 保留设备名检测、UTF-8 字节/码点截断与严格 RFC 4648 Base64 解码。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [json.go](json.go) | `MaxSafeInt`、`EncodeJSONString`、`SerializedInnerJSONBytes`、`CanonicalJSONBytes`、`MarshalNoEscape`、`DecodeStrictJSON`、`ParseSafeNonNegInt`、`CheckedAddSafeInt`、`OnlyKeys`、`DeepCloneJSON`、`SHA256Hex` |
| [clock.go](clock.go) | `Clock` 接口、`SystemClock`、`CurrentClock`、`UseClock`、`SafeDurationMS`、`MaxRFC3339ISO`、`MaxSafeDurationMS` 与防溢出的 ISO-8601 UTC 毫秒时间辅助函数（`FormatISO`/`ISOAtMS`/`AddMillisISO`/`DeadlineAfterMS`/`ParseISO`/`EpochMS`/`Expired`） |
| [ids.go](ids.go) | `NewUUID`、`NewID`、全部跨语言标识符正则等价校验与 `IsWindowsReservedName` |
| [utf8.go](utf8.go) | `TruncateUTF8Bytes`、`TruncateUTF8Codepoints`、`StrictBase64Decode` |
| [json_test.go](json_test.go) | 规范 JSON 零转义、安全整数边界、溢出、时钟注入、标识与 Base64 单元测试 |
