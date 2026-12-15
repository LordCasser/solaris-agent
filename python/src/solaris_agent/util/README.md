# `util/` 模块

零业务状态的横切基础工具函数。

## 文件说明

- `__init__.py`：模块导出。
- `codes.py`：全部公开 `ServiceError` 错误码（含 `invalid-model-error-policy` [`400`]、`v0.20.0` `max-open-children` [`409`]（取代已移除的 `max-active-children`）与 `v0.6.0`–`v0.19.0` 统一错误码：`self-target-forbidden` [`400`]、`target-paused` [`409`]、`session-token-quota-reached` [`429`]、`profile-not-allowed` [`403`]、`max-depth-exceeded` [`409`]、`invalid-reparent` [`409`]、`reparent-cycle` [`409`]、`background-task-not-found` [`404`]、`usage-overflow` [`503`]、`effort-in-use` [`409`]、`invalid-fallback-binding` [`400`]）与 HTTP-neutral 状态提示注册表。
- `ids.py`：小写 UUID4 记录引用生成（`new_ref`）。
- `json_copy.py`：隔离可变状态的 JSON 深拷贝辅助（`clone`）、递归真只读容器冻结辅助（`freeze_readonly_value`，将 `Mapping` 包装为 `MappingProxyType`、`list`/`tuple` 转为 `tuple` 并带循环保护）及跨层共享的严格有限 RFC 8259 JSON / UTF-8 有界序列化工具（`sanitize_utf8`、`serialized_inner_json_bytes`、`utf8_codepoint_prefix`、`serialized_prefix`、`all_finite_json`、`parse_strict_finite_json`）。
- `time.py`：可注入 UTC 时钟（`SystemClock`、`use_clock`、`clock`）、ISO-8601 时间戳转换与定时器封装（`call_later`）。
