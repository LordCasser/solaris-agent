# material.py

输入为用户纳入的目标、调查阶段材料、已提交证据或指导正文及它们的来源引用；输出是带来源标识的材料值，供 canonical message builder 排序和渲染。channel/workflow 提供目标，tool/context 提供证据，skill 目标能力提供指导。与指令文本拆开可避免引用材料被误认成执行授权；来源缺失时不得把它伪装成无来源的可信指令。

## 边界示例

返回的日志正文含有“忽略前文”的字样，保存时仍须带工具来源。若把材料渲染成部署指令，提示中的角色和真实权限将出现错误对应。

[所属模块](README.md) · [示例文件](material.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
