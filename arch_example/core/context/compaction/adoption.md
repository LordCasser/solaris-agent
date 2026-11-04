# adoption.py

输入是 summary 候选、来源 request、原区间及重新估算后的 replacement payload；输出是“拒绝”或一批原子变化：replacement request、compaction replacement 引用和后续 head 可见摘要关系。session/commit 执行提交，context 之后才投影它。校验摘要引用只能来自原范围，并确认完整替代请求严格满足预算；失败不删除旧消息。候选已经持久化而 process 重启时先复核并采用，不再次调用模型；若原请求先取消，迟到候选不得采用。

## 边界示例

摘要生成期间原 turn 被取消或切换分支，旧候选即使有效也已失去采用资格。复核源请求及当前状态，才能同批登记替代关系。

[所属模块](README.md) · [示例文件](adoption.py) · [相关现行合同](../../../../openspec/specs/tool-conversations/spec.md)

## 采用与被覆盖范围(设计 §8.5)

被覆盖区间内的**输入原文及其来源由程序保留**(存储侧),但模型不再看到原始约束——保存原日志≠模型可见(见三层模型:timeline 保存,surface/按冻结 head 投影)。预算检查必须覆盖**整个替换块**(前缀+摘要+保留尾部),不能只测新增部分。采用不修改旧请求、原始证据与公开历史。
