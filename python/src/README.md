# `python/src/` — Python 源码根目录

本目录采用标准 Python `src/` 布局，仅包含 `solaris_agent` 顶层包目录，由 `pyproject.toml` 中的 `[tool.setuptools.packages.find]` 自动发现并打包。

## 目录说明

- [solaris_agent/](solaris_agent/README.md)：Solaris Agent Python SDK 的包根目录，包含公开入口 `__init__.py` 及各分层子模块。
