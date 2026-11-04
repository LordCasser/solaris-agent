# definition.py

共同 channel 声明及 `kind`、版本、输入/输出处理器和能力上限。server 用它校验并冻结 session 初始化；无效定义必须在创建 session 前失败，不能到恢复或采样时才解释。

## 边界示例

若某个 channel 改了输入解析代码，旧 session 的 callback 不能从 JSON 还原。创建期保存声明和实现身份；重开时按原绑定确认当前部署是否能继续。

[所属模块](README.md) · [示例文件](channel.py) · [相关现行合同](../../openspec/specs/multilanguage-sdk/spec.md)
