# Journal 读路径一次解析

## Why

`snapshot()` / `versions()` 每次从 seq=1 重放并 `JSON.parse` 全部已提交批次。批次追加后不可变，重复解析没有新信息，却让 loop 输入投影的成本随批次数放大。共同合同与公开签名不变。

## What Changes

- `storage/journal.ts` 在 fsync 成功或冷重放/完整尾修发布时，把该批逻辑值解析一次，放进按 seq 的批次数组与 `id → [(commitSeq, value)]` 索引。不再保留逻辑批次 JSON 字符串。
- `snapshot` 只遍历上界内选中的已解析批次；`versions` 只走该 id 的版本列表。两者仍返回本次调用的新 Map/数组和独立 JSON 值。
- 打开与 append 的校验、尾修和 faulted 规则不改。读取不重新校验，只消费已发布的值。

## Impact

- 无公开 API、JSONL 形状或错误码变化。包版本保持 0.1.0。
- 不动根 spec。语言 spec 里 usage 条款对「从序列化批次重建」的机制描述改为「取得该上界的独立物理副本」。
