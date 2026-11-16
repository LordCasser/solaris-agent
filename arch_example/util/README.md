# Shared 叶子工具

> util/ 是横切叶子(非所有权层):凡进入此处的条目都应先回答"为什么没有所有者";保持最小,增长即警报。

## 职责

- `shared/` 只收不需要知道 Session、Records、ToolCall 或当前权限的无业务小函数。
- 调用方提供具体值和预算，shared 返回副本、字节边界或本地等待结果。
- 凡需决定授权、提交、重试、状态归属或恢复资格的逻辑都留在拥有该状态的组件。

## 文件

- [`json_copy.py`](json_copy.py) · [文件设计](json_copy.md)　按语言 JSON 值合同取得独立副本。
- [`utf8_boundary.py`](utf8_boundary.py) · [文件设计](utf8_boundary.md)　在编码后的 UTF-8 字节范围内找完整字符切分点。
- [`bounded_wait.py`](bounded_wait.py) · [文件设计](bounded_wait.md)　按调用方给定期限和取消信号结束一次本地异步等待。

## 调用边界

- 具体调用边界见 [tool-conversations](../../openspec/specs/tool-conversations/spec.md) 的有界正文/证据读取、完整预算与外部结果未知要求，以及 [session-service](../../openspec/specs/session-service/spec.md) 的有限取消和关闭。
- 当前语言各有自己的复制、超时和 UTF-8 实现习惯，例如 [TypeScript util](../../typescript/src/util.ts)、[Python runtime](../../python/src/solaris_agent/core/_state.py) 与 [Rust util](../../rust/src/util.rs)。
- 这里的三个空文件是目标归属示意，不是要求跨语言共享源代码。

## 具体验证

具体验证可用三组值判断：

- 复制 `{items:[1]}` 后修改原列表，回调输入/返回快照不能随之改变。
- 以 4 字节 UTF-8 字符开头、限制小于其完整编码长度时，分片必须停在前一完整字符边界，连续分片拼回原字节。
- 有界等待超时后，持有外层许可的调用方应在 finally 释放许可，但若外部调用已开始，其执行结果仍按 unknown 处理，不能假设取消成功。
- 实现导航分别见 [配置快照](../../python/src/solaris_agent/config.py)、[工具值读取](../../python/src/solaris_agent/core/projection/facts.py)、[许可与等待](../../typescript/src/util.ts) 及 [tool-conversations](../../openspec/specs/tool-conversations/spec.md)。
- 现有语言测试入口可从 [Python bounds](../../python/tests/test_boundaries.py)、[tool arguments](../../python/tests/test_tool_arguments_storage.py)、[Rust storage ownership](../../rust/tests/storage_ownership.rs) 定位。
- 这些测试覆盖的是调用方边界，不代表空示例函数已有实现。

[上一级模块](../README.md) · [完整文件索引](../DIRECTORY.md)
