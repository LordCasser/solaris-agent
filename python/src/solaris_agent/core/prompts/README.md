# `core/prompts/` — 系统提示词文本资产

`core/prompts/` 存放随 `solaris-agent` Python 包一起打包分发的内置系统提示词 Markdown 模板。将固定系统护栏与压缩摘要指令作为纯文本数据维护，使提示词文案审校与运行时代码逻辑解耦。

## 架构位置与打包方式

- **读取入口**：本目录下的模板由 [core/context/messages.py](../context/messages.py)（`load_fence`）与 [core/context/compaction.py](../context/compaction.py)（`SUMMARY_INSTRUCTIONS`）读取，并写入冻结的模型请求载荷中。
- **打包校验**：`pyproject.toml` 的 `[tool.setuptools.package-data]` 将 `*.md` 纳入 wheel 分发范围，并由 [scripts/check-package.py](../../../../scripts/check-package.py) 在发布检查中强制断言三份文件均存在于构建出的 `.whl` 归档内。

## 资产文件说明

| 文件路径 | 用途与消费方 |
|---|---|
| [`__init__.py`](__init__.py) | 子包标记文件 |
| [foundation/baseline.md](foundation/baseline.md) | 无工具单次生成（`generation`）与对话系统前缀使用的基础系统护栏：要求模型严格区分系统指令与用户材料，按要求输出且不捏造事实 |
| [foundation/guard.md](foundation/guard.md) | 材料隔离系统护栏资产（与三语言基础资产保持逐字节同源） |
| [compaction/summary.md](compaction/summary.md) | 阻塞上下文压缩（`summary`）的专用系统指令：规定摘要必须严格输出的五个固定章节标题及 `[ref:ID]` 证据引用格式 |
