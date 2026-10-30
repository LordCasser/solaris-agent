# Tasks

## TypeScript

- [x] 通过 requestRef 暴露实际冻结请求的 context window、estimated input、输出预留、headroom 与剩余 input tokens；实现设计见 [TypeScript 文档](../../../../typescript/docs/README.md)。
- [x] 验证使用真实 provider/model 与该 request 的完整估算输入，不使用累计 usage；未知窗口如实返回，读取不触发模型、压缩或写入。
- [x] 对抗验证 queued input、旧历史 request、retry、recovery 和压缩请求分别读取正确 request 预算；权限失败不泄露内容。
- [x] 运行相关回归，并从源码目录外消费实际 npm 分发产物。

## Python

- [x] 暴露冻结 request 的窗口/估值/预留/余量只读视图，并复用现有估算规则；实现设计见 [Python 文档](../../../../python/docs/README.md)。
- [x] 验证 request/model 归属、估值字段标注、未知窗口与零剩余空间、精确余量算例及其与 usage-statistics 的区别。
- [x] 验证读取无模型调用、无新提交、无摘要/压缩副作用；恢复、重试和队列不会交叉绑定预算。
- [x] 运行相关回归，并从源码目录外消费实际 sdist→wheel 分发产物。

## Rust

- [x] 通过 requestRef 派生公开预算快照，复用既有 request 准备与模型配置；实现设计见 [Rust 文档](../../../../rust/docs/README.md)。
- [x] 验证窗口与各预算项和 TS/Python 一致，未知信息不臆测，数值余量不混同实际 usage。
- [x] 对抗验证授权、retry/recovery/queue、冻结 payload 与预算快照一致性，以及读取没有执行副作用。
- [x] 运行相关回归，并从源码目录外消费实际 crate 分发产物；验证结束清理本项目 `target/`。

## Acceptance

- [x] 三语言用同一固定请求 fixture 对照 `contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens`、`remainingInputTokens` 与 unknown 表达。
- [x] 覆盖多 model、工具 schema、压缩替代请求、实际 usage 不同于估值、读期间取消/关闭；分别记录受控和真实 endpoint 验证。
- [x] 实现及源码外分发验收全部完成后才合并共同合同并归档。


## 验收证据（2026-10-29）

TypeScript 全量 361 项及源码外 tarball 消费通过；Python 全量 457 项及默认/MCP 的 sdist→wheel 消费通过；Rust 默认/MCP 全套、examples、fmt 和实际 crate 源码外 default/MCP 消费通过。共同 context 9 项三语言一致；reasoning 10 项和 rebind 10 项复验通过。累计共同检查覆盖此前 107 项与新增 9 项。

预算与实际 wire 的消息/工具 schema 估值相符；读取冻结但未完成请求不写 Journal、不增加模型调用。历史分支、rebind、新旧模型与 headroom、实际 usage 不同于估值、当前撤权和未知 ref 探针均有验证。未知数值的 null 投影不放宽既有模型配置/预算接纳限制：当前合法 provider 仍须配置窗口，不为测试编造可执行的无窗口模型。

证据限本机受控 provider、进程重启及真实分发产物消费；未新增生产 provider/IAM 或主机断电验证。全部仍为首次正式发布前 0.1.0。
