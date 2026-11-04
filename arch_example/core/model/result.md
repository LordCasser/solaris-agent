# result.py

输入是已结束 attempt 的 result 事件和原 request；输出是结构完整、与请求身份相符的结果对象，供 generation、conversation、ask 或 compaction 接收。它不提交最终回答、不创建工具配对，也不把候选摘要当成已采用摘要。与 `stream_attempt.py` 分开可让“网络流结束”与“业务可消费结果”成为两个可审查边界。缺少终帧、usage 结构冲突或响应身份不匹配时返回失败，调用方不得把部分预览提升为正式结果。

## 边界示例

只看到了正文 delta，连接随后关闭且没有完整终态。预览可以曾经被观察，结果却不能交给 generation 做输出校验，更不能从未闭合的工具参数发起动作。

[所属模块](README.md) · [示例文件](sample.py) · [相关现行合同](../../../openspec/specs/model-catalog/spec.md)
