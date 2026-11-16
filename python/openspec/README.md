# Python 实现规格

- 本目录回答共享行为在 Python 中**怎样实现**:存储引擎与提交顺序、协程与生命周期边界、错误映射、依赖与打包边界、记录解释层与模块落点。
  - 共同功能、公开 HTTP 资源与字段、幂等、授权、停止、冻结请求及恢复语义由[根 OpenSpec](../../openspec/specs/)规定;语言层通过链接引用根合同,不复制一套行为规格,也不得借本地约束改变外部语义(冲突时以根行为为准并修正本层)。

| 层次 | 保存什么 | 不在此层决定什么 |
|---|---|---|
| 根 [`openspec/`](../../openspec/) | 三语言共同功能、公开 HTTP/SSE 合同与可观察执行语义 | SDK 方法拼写、类与模块结构、并发原语、依赖、内部日志编码 |
| 本目录 | Python 的实现约束、失败边界与模块落点 | 另定义一套公开行为或验收结论 |

## 当前内容

- [native-runtime](specs/native-runtime/spec.md):唯一实现能力规格,
  - 覆盖定义与回调分离、
  - 公开导出面与装配期克隆、
  - 工具注册与上限、
  - 目录身份与冻结请求、
  - 单事件循环与同步提交、
  - Journal 提交/发布边界与落盘确认、
  - POSIX 卷锁、
  - 关闭顺序、
  - 宿主 callable 边界、
  - 模型协议与 Chat Completions 连接归属、
  - 正文与推理分离、
  - session 绑定与显式恢复、
  - 调查候选、
  - 工具事实、
  - 参数唯一持久、
  - timeline 记录与派生索引、
  - 压缩记录、
  - 委派载体、
  - 同树等待环、
  - 错误映射、
  - 时间戳(A2)与打包依赖边界。
- `changes/`:语言层 change。
  - [journal-read-index](changes/journal-read-index/proposal.md) 记录已解析读索引与 loop 出生序号;
  - [journal-publication](changes/journal-publication/proposal.md) 记录派生发布、hydrate 冷开和 rewind 同代发布;
  - [transport-attribution-diagnostics](changes/transport-attribution-diagnostics/proposal.md) 记录 `transport` 七路归并的进程内归因。
  - 三者都不改变共同语义。

- `specs/` 描述当前实际状态,每条约束都以 `python/src/solaris_agent/` 中现有模块为落点;实现变化时同步更新对应条款,不保留过时叙述。
  - `changes/` 只记录**只改变 Python 内部结构或依赖、不改变共同语义**的变更;一旦涉及公开字段、恢复、停止或授权语义,先在根 `openspec/changes/` 立项,再在此登记链接实现与失败/恢复验证。

## 范围边界

- 重写后的包是进程内 SDK:HTTP/SSE 交付、认证、SSE 观察与部署归使用方,`python/` 无 http/skill/adapters 目录,本目录不为它们规定实现约束。
  - 根合同已规定而当前尚未实现的能力(usage 逐字段确认与查询、watch/activity、channel rebind、rewind 与安全点命令、压缩触发与提交)没有 Python 实现落点,
  - 因此不在语言层规格登记(session metadata 与 open/list/delete 已随 close-contract-gaps B 落地,MCP 双路工具注册与重连刷新已随 close-contract-gaps A 落地,见[语言包 README](../README.md));
  - 缺口与逐语言状态见[实现矩阵](../../docs/implementation-matrix.md)与根 [OpenSpec 入口](../../openspec/README.md),语言层规格通过不代表共同能力已交付。

- 模块职责、文件清单与开发细节见[语言包 README](../README.md)和[源码入口](../src/solaris_agent/README.md);
  - 行为依据见[多语言 SDK 边界](../../openspec/specs/multilanguage-sdk/spec.md)与[会话服务](../../openspec/specs/session-service/spec.md)。

## 校验

结构校验在语言层独立执行,不导入复制的根规格:

```sh
cd python
openspec validate --all --strict --no-interactive
```

文档校验只检查规格结构;运行时验证使用各语言开发入口(`cd python && .venv/bin/python -m pytest -q tests`)。语言局部通过不表示三语言完成,也不改写历史归档的验收结论。
