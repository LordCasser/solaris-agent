# 单记录的两阶段约束

`compaction:` 已同时表达候选基础内容和采用结果，不引入新的阶段字段或账本。旧值与新值完全相同则允许；否则仅当旧值是 object、replacement 缺省或 null，新值只把该字段变为 string，且其他全部字段都保持原值时允许。source、summary、historyId、原范围、previous 和扩展字段均不允许夹带变化；采用后任何修改或字段删除都拒绝。

实现位于 `core._validate_compaction()`，完整 `_validate` 与写集 `_validate_record` 都在已有 compaction key 上调用，独立 cold 逐批执行完整校验。首次 key 不受额外通用校验，合法性仍由原请求/范围/来源规则负责。采用的正常提交仍是同批保存 replacement request、原请求的 replacedBy 与 conversation 状态；追加前计算、线程确认后发布的边界保持不变。

不能用 Python `dict ==` 作为整条 JSON 冻结证明：`0 == False` 会让范围头文字从 `0..1` 变为 `False..1`。因此复用原 `digest()` 的排序 JSON 编码比较，包括候选补 replacement 后的全值比较，不增加通用比较框架。

`test_adopted_compaction.py` 覆盖无 head 的 S1→S2 反例、0→False 和嵌套扩展字段类型、采用前/后的基础字段、缺省/null 的首次采用、同值重复、完整坏中间行与独立 cold。`test_frozen_sources.py` 的三态线程追加还验证首次采用的半行/完整行丢回执、重复取消和 close，原候选及旧冻结 payload 均不提前发布。证据见 [验证记录](../../../../docs/validation.md)。
