# 复用 Attempt 与原 Arc 快照

Attempt 保存五个可选计数与 final_fields 集合，未知字段不补值。事件边界复用 safe_integer 将等值整数（包括 JSON 1.0）规范为 u64；候选保留旧观测，合并整个事件并验证最终分项依赖后再替换。已最终字段只能相同值重报，省略不会降级，非法事件不采用任何字段。原 validator 对持久记录核对出生身份、已有最终字段和值，cold 每批执行相同规则。

Chat Completions 的合法 usage object 配合空 choices 代表最终 usage 块；非空 choices 仅临时，DONE/result 不升级。cache_write_tokens 映射为 cacheWrite。每帧确认仅包含实际字段，适配器无需猜测缺失项或业务结果。

usage.rs 是纯 Records 投影：请求按 requestRef 定位，selected key/purpose/owner/summaryFor 决定唯一 attempt 集合。Rust 原 Journal 保留所有物理分支与 loop 轮次，因此直接捕完整 records，无需复制 TypeScript 的分支事实索引。调查使用原公开 ref 并绑定 requestId；summary 沿原 source 归属，父级不再次添加子小计。

Metric、缓存共同样本与分组分别使用 checked_add，并限制共同安全整数；最后计算比率，不平均各组比率。空范围与缺失用量分别为 0/null。BTreeMap 输出 UTF-8 升序分组；无查询引发的写入、修尾、恢复或 provider 请求。

Session::usage 在状态锁内固定 Records/seq/观察代际，锁外基础 read 授权前后检查，交付前复核关闭资格。open_session 只返回句柄并执行基础 read；view/messages/tool facts 继续各自来源授权。HTTP 正常 open 预检后进入 usage 的快照边界；等待该方法第一次 read 时已捕获原状态，不把之前的打开预检误记为已捕获快照。基础读取不加载正文附件、凭证或当前模型目录。
