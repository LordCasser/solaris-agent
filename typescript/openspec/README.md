# TypeScript 实现规格

本目录回答共享行为在 TypeScript/Node.js 中**怎样实现**:存储引擎与提交顺序、事件循环与生命周期边界、模型协议适配、错误映射、依赖与打包边界、记录解释层与模块落点。
- 共同功能、公开 HTTP 资源与字段、幂等、授权、停止、冻结请求及恢复语义由[根 OpenSpec](../../openspec/specs/)规定;
- 语言层通过链接引用根合同,不复制一套行为规格,也不得借本地约束改变外部语义(冲突时以根行为为准并修正本层)。

| 层次 | 保存什么 | 不在此层决定什么 |
|---|---|---|
| 根 [`openspec/`](../../openspec/) | 三语言共同功能、公开 HTTP/SSE 合同与可观察执行语义 | SDK 方法拼写、类与模块结构、并发原语、依赖、内部日志编码 |
| 本目录 | TypeScript 的实现约束、失败边界与模块落点 | 另定义一套公开行为或验收结论 |

## 当前内容

- [native-runtime](specs/native-runtime/spec.md):唯一实现能力规格,
  - 覆盖声明与回调分离、
  - 包根导出面与服务句柄、
  - 宿主回调的同步/Promise 边界、
  - 工具注册与上限、
  - 目录身份与冻结请求、
  - 单事件循环与同步提交、
  - Journal 批次落盘与 fsync 确认、
  - node:sqlite 卷独占锁、关闭顺序、
  - session 绑定与显式恢复、
  - 委派载体与同树等待、
  - 调查候选与 end 纠正、工具事实归属、
  - 参数与证据唯一副本、
  - 协议正文/推理分离、
  - 模型协议适配与 Chat Completions 发送分类、
  - attempt 计量与混键裁决、
  - surface 纯投影、
  - timeline 记录与派生索引、压缩纯规则、
  - 提示词资产分发、错误映射、
  - 时间戳(A2)与打包依赖边界。
- `changes/`:
  - 语言层 change 存放位置。
  - 当前:[journal-read-index](changes/journal-read-index/proposal.md)（Journal 读路径改为一次解析的批次与 id 索引，不改变公开语义）、[transport-attribution-diagnostics](changes/transport-attribution-diagnostics/proposal.md)（`transport` 四路归并的进程内归因，不改变公开分类）。

`specs/` 描述当前实际状态,每条约束都以 `typescript/src/` 中现有模块为落点;实现变化时同步更新对应条款,不保留过时叙述。`changes/` 只记录**只改变 TypeScript 内部结构或依赖、不改变共同语义**的变更;一旦涉及公开字段、恢复、停止或授权语义,先在根 `openspec/changes/` 立项,再在此登记链接实现与失败/恢复验证。

## 范围边界

重写后的包是进程内 SDK:
- HTTP/SSE 交付、认证、观察流与部署归使用方,`typescript/` 无 http/skill/adapters 目录。
- stdio MCP 客户端是可选 peer `@modelcontextprotocol/sdk@1.32.2`,只在 `src/core/tool/mcp.ts` 内动态导入;
- 本目录不另写 MCP 行为规格(共同合同在根 tool-conversations,语言 spec 的打包条款由父代登记)。
- 根合同已规定而当前尚未实现的能力(context 预算查询、rewind/safePoints/continuation 与分支读路径的根合同登记状态、watch/activity/usage 的 session 接线、冻结请求的执行归属 `purpose`/`owner`、压缩触发与采用提交)没有 TypeScript 实现落点,因此不在语言层规格登记;
- channel rebind 与实现身份 hash 已随 close-contract-gaps C 落地(见[语言包 README](../README.md) 与 [server](../src/server/README.md)),根合同尚未规定的能力不得视为已交付。
- 缺口与逐语言状态见[实现矩阵](../../docs/implementation-matrix.md)与根 [OpenSpec 入口](../../openspec/README.md),语言层规格通过不代表共同能力已交付。

模块职责、文件清单与开发细节见[语言包 README](../README.md)和[源码入口](../src/README.md);行为依据见[多语言 SDK 边界](../../openspec/specs/multilanguage-sdk/spec.md)与[会话服务](../../openspec/specs/session-service/spec.md)。

## 校验

结构校验在语言层独立执行,不导入复制的根规格:

```sh
cd typescript
openspec validate --specs --strict --no-interactive
```

文档校验只检查规格结构;运行时验证使用语言开发入口(`cd typescript && npm test`,Node 24+)。语言局部通过不表示三语言完成,也不改写历史归档的验收结论。
