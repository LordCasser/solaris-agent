# `core/recall/` 模块

基于物理消息区间实现 `recall_context`，支持跨多代 `u_<N>` / `c_<N>` 单元范围检索与 0 模型调用原文快速返回。

## 文件说明

- `__init__.py`：导出 `parse_recall_arguments`、`run_recall_context`。
- `recall.py`：解析 `startUnitId` / `endUnitId` 到物理索引并校验物理顺序；在未开启综合或长度满足内联预算时 0 模型调用直接返回原文，否则经 `sideband(purpose="recall")` 综合。
