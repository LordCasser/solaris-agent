# `util/` 模块

零业务状态的横切基础工具函数。

## 文件说明

- `__init__.py`：模块导出。
- `codes.py`：全部公开 `ServiceError` 错误码（含 `v0.6.0` 结算门控/任务板/分叉错误码、`v0.7.0` `invalid-server-config`/`session-already-open`/`storage-layout-mismatch`、`v0.8.0` 动态表面与工具池错误码、`v0.9.0` 技能与派发错误码、`v0.10.0` `branch-not-found` [`404`]、`v0.11.0` `loader-closed` [`503`] 与 `skill-loader-managed` [`409`]、`v0.13.0` `invalid-proxy` [`400`]、`v0.17.0` `cannot-close-root` [`409`]，以及 `v0.18.0` `context-overflow` [`400`]）与 HTTP-neutral 状态提示注册表。
- `ids.py`：小写 UUID4 记录引用生成（`new_ref`）。
- `json_copy.py`：隔离可变状态的 JSON 深拷贝辅助（`clone`）及跨层共享的严格有限 RFC 8259 JSON / UTF-8 有界序列化工具（`sanitize_utf8`、`serialized_inner_json_bytes`、`utf8_codepoint_prefix`、`serialized_prefix`、`all_finite_json`、`parse_strict_finite_json`）。
- `time.py`：可注入 UTC 时钟（`SystemClock`、`use_clock`、`clock`）、ISO-8601 时间戳转换与定时器封装（`call_later`）。
