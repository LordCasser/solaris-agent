# 金融示例的前端

## 职责

- Vite + React 的只读研究面板。
- 它只通过示例自己的 HTTP 投影读取数据，不直接导入 SDK，也不在浏览器持有模型凭证。
- 无参读取走 GET，带筛选或寻址的读取走带 JSON 正文的 POST。

## 文件

| 文件 | 职责 |
|---|---|
| `App.tsx` | 主面板：令牌登录、状态/最新简报/历史报告、图表与 held information 展示。 |
| `main.tsx` | React 入口。 |
| `style.css` | 面板样式与图表容器。 |

## 子目录

- [components](components/README.md) — 业务组件。
- [lib](lib/README.md) — 样式合并工具。
