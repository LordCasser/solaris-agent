# assembly：上下文组装器

assembly 是上下文组装逻辑:按分层顺序把 prompt 资产、材料值与闭合历史拼成协议无关的消息与工具描述。代码与资产分离——文本在 [prompts](../prompts/README.md),本目录只放组装逻辑。

## 架构位置与职责边界

组装是 [context](../context/README.md) 冻结流程的一步:时间与环境段在 request 准备时取值并进入冻结 payload,同一 request 的所有 attempt 复用,重试不重取。它不选择模型、不读取 timeline、不决定历史边界:输入由 context 提供,产物交给模型请求。

在 arch_example 中本目录位于 `core/context/assembly`;TypeScript 把它提到 `core/` 一级,与文本资产并列。

扩展阅读:[arch_example/core/context/assembly/README.md](../../../../arch_example/core/context/assembly/README.md);共同合同:[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)。

## 当前能力

空骨架:功能未实现。将承载按分层顺序加载资产、填充占位并拼接上下文段(未实现)。本目录暂无代码文件,只有本 README。

## 文件

暂无代码文件。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
