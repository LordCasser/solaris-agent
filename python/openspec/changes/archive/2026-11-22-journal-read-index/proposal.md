# Journal 读路径一次解析,loop 只取出生序号

## Why

`snapshot()` 每次重建全量 dict 并重新 `json.loads` 已发布的 `value_json`。loop 投影一个 input 时,`capture()` 还对每个兄弟调用 `versions(id)`,只为了取 `versions()[0]` 的出生 seq,却克隆了兄弟正文。共同合同、公开签名、JSONL 形状和错误码不变。

## What Changes

- `storage/journal.py` 在 fsync 成功或冷重放/完整尾修发布时,把该批逻辑值解析一次放进 `_versions: id → [(commitSeq, value)]`。不再保留第二份 JSON 文本。`snapshot`/`versions` 从该索引复制返回值;当前末端上界只取每个 id 的最新值,不回头扫描更早版本。`snapshot` 的 dict 本身不缓存。
- `Journal.first_commit_seq(identifier, *, until_seq=None)` 只返回该 id 在上界内的首次提交序号。一次首槽查找,不复制 value,不扫描其他 id。它不认识 `input:`、round 或 workflow,也不从包入口导出。
- `session/inputs.py` 按 `(journal, untilSeq)` 记住已发布 input 的升序出生序号。`capture()` 只取严格大于自身出生的下一个序号;同批出生不互相截断,兄弟终态不参与。同一上界的后续投影和续页复用这份序号。冷开是新 journal,从已发布提交重建。
- 打开与 append 的校验、尾修和 faulted 规则不改。读取不重新校验,只消费已发布的值。

## Impact

- 无公开 API、JSONL 形状或错误码变化。包版本保持 0.1.0。不动根 spec。
- 这不是和物理记录总数解耦:一个上界的第一次仍走一遍调用方已经持有的全量 key(所有记录,不只是 input)。每次投影自己的 `snapshot` 仍按当前状态复制。没有容量上限,也没有驱逐;冷开仍整文件解析一次。
