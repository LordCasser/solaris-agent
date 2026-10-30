## Decisions

恢复扫描是快照，不能把快照中的 ID 当成之后仍存在的对象。加载仍服务显式 create/open；recover 只对具备有效 init 的对象继续，并在原生命周期/状态边界确认删除事实。任何 repair_tail、建目录或写入都必须晚于此检查。已移除对象只跳过，不吞掉其他对象真实的存储损坏/授权错误；同 ID 后续显式 create 是新的对象，旧恢复不得写入它。

事实 query 的选择互斥，结果身份不互斥。main 用原输入 turn 固定范围；child 用原输入归属、parent 链与自身 turn 固定范围，不能要求 child turn 等于 parent turn。返回每项必含真实 conversationId，workflow 再保留 investigationRef。跨输入、旧 turn 和跨 scope cursor 继续拒绝。

复用现有句柄可用性、owner/read 授权和生命周期检查。读事实必须在异步授权前后确认旧对象仍可交付；删除或关闭后，包括空页、inline 值及 artifact 值读取均失败。不得用目录存在性代替对象身份，也不读取同 ID 新对象的目录。

requestRef 读取先验证基础 session read、归属与旧句柄生命周期；然后定位原 request/input/branch/binding，再执行该冻结快照的来源授权。基础 read 拒绝时已知/未知/未完成 ref 均一致拒绝。基础 read 通过后原未知 404、请求来源拒绝 403、授权不可确认 503 维持；基础读取元数据和读取具体材料分开，不聚合无关历史来源。

实现分别见 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。R02 不在此处调整模型内容表示。
