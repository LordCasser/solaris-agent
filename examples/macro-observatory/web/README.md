# 金融示例前端工作台（`web/`）

本目录是 `macro-observatory` 示例应用的 Vite + React 只读研究工作台前端实现。前端仅通过示例自身的 HTTP 投影接口读取数据，不直接导入 `solaris-agent` SDK，也不在浏览器端持有任何模型或数据源密钥。无参读取接口使用 `GET`，带筛选或寻址条件的查询接口使用带 JSON 请求体的 `POST`。

## 文件清单

| 文件 | 职责说明 |
| --- | --- |
| `App.tsx` | 工作台主视图：Bearer 令牌登录、运行状态栏、最新简报、本篇聚焦图表、跨资产整体趋势、历史简报分页回看与待核实线索展示。 |
| `main.tsx` | React 应用挂载入口。 |
| `style.css` | 全局主题变量、排版样式与响应式图表容器布局。 |

## 子目录

- [`components/`](components/README.md)：图表渲染与待核实信息等业务组件。
- [`lib/`](lib/README.md)：样式类名合并工具。
