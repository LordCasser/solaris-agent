# Prompts:上下文组装的文本资产

prompt 是**数据不是代码**:

- 文案修改不触碰代码。
- 资产与实现同包分发,单一来源。

分层:

| 层 | 目录 | 来源 | 变更门槛 |
|---|---|---|---|
| L0 固定围栏 | foundation/(guard、baseline) | 共同资产,三语言同源 | 安全评审级 |
| L1 声明指令 | (无资产文件)channel.instructions / role.instructions 来自 definitions | 宿主 | 宿主自担 |
| L2 环境动态 | 无资产：评估不立项（原 sections/ 模板已删除） | — | 术语保留为分析框架 |
| L3 历史投影 | (context 核心)前缀/区间/摘要替换 | timeline 引用 | 冻结合同 |

## 组装与加载

- 占位 {tools}/{targets}/{identity} 等没有填充方。
- assembly/assembler 分层经评审判定不立项。
- 上下文组装在 [model_messages](../model_messages.md)(各语言 `messages.py`/`messages.ts`/`messages.rs`)。
- 当前只读取本目录的 foundation 与 compaction 资产。
- 资产只含文本,不含逻辑。
- 三语言从同一资产文件加载(构建期复制或包内携带,CI 校验一致),替代各自硬编码的字符串常量——现状三份代码副本的漂移由此消解。
