# Solaris Agent 架构图源文件与导出产物

本目录存放 `README.md` 与 `README.zh-CN.md` 使用的三张架构图：每张图以独立 `.html` 文件作为源（遵循 editorial 配色 `#f6f4ef` / `#1c2331` / `#d95b26` 与 4px 网格），同时导出独立 `.svg` 供 GitHub Markdown 直接内嵌渲染。

三页沿用同一套字体。Instrument Serif 用于页标题，Geist Mono 用于版本、路径和图中技术标记。HTML 在窄屏上允许图框横向滚动，标题和版本仍按页面宽度换行。更新图中文字或几何位置时，同步对应的 SVG 导出。

| 源文件 | 导出图 | 类型 | 说明 |
| --- | --- | --- | --- |
| [runtime-layers.html](runtime-layers.html) | [runtime-layers.svg](runtime-layers.svg) | Layer stack (6 层) | 宿主应用与 Solaris 运行时能力分层 |
| [source-dag.html](source-dag.html) | [source-dag.svg](source-dag.svg) | Layer stack (6 层) | TypeScript / Python / Rust 统一的 L5 → L0 严格单向源码依赖 DAG |
| [turn-execution.html](turn-execution.html) | [turn-execution.svg](turn-execution.svg) | Architecture (9 节点) | 单轮执行、5-Lane 工具调度、Sideband/HITL 与 `BoundaryCommit` 落盘路径 |
