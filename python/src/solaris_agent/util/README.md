# `util/` 模块

零业务状态的横切基础工具函数。

## 文件说明

- `__init__.py`：模块导出。
- `codes.py`：全部公开 `ServiceError` 错误码（含 `v0.6.0` 结算门控/任务板/分叉错误码、`v0.7.0` `invalid-server-config`/`session-already-open`/`storage-layout-mismatch` 及 `v0.8.0` `invalid-override`/`model-in-use`/`profile-not-found`/`reentrant-surface-update`/`session-schema-unsupported`/`surface-in-use`/`tool-changed`/`tool-disabled`/`tool-name-conflict`/`tool-not-registered`/`tool-outside-pool`）与 HTTP-neutral 状态提示注册表。
- `ids.py`：小写 UUID4 生成（`new_ref`）与格式校验（`is_uuid`）。
- `json_copy.py`：隔离可变状态的 JSON 深拷贝辅助（`clone`）。
- `time.py`：可注入 UTC 时钟（`SystemClock`、`use_clock`、`clock`）、ISO-8601 时间戳转换与定时器封装（`call_later`）。
