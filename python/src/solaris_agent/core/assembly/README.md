# assembly:上下文组装器

**用途**:上下文组装逻辑代码,与 [prompts/](../prompts/README.md) 的文本资产分离:sections() 按生效工具集与身份参数计算段列表(纯函数),assembler 加载资产、填充占位并按分层拼接。

**架构位置与职责边界**:组装顺序即分层(L0→L3);时间与环境段在 request 准备时取值并进入 frozen payload,同一 request 的所有 attempt 复用、重试不重取(KV 前缀稳定不变量的一部分)。arch_example 中本目录位于 `core/context/assembly`,本骨架平铺于 core/ 下,对应职责说明见 [arch_example/core/context/assembly](../../../../../arch_example/core/context/assembly/README.md)。

**当前功能**:空骨架,功能未实现;`__init__.py` 为空。

**文件**

- `__init__.py`:包入口,暂无实现。

**共同合同**:[根 openspec](../../../../../openspec/)
