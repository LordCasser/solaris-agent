## ADDED Requirements

### Requirement: 跨对话交接附件沿原生产者续读

当目标 conversation（如父轮）已装配 `read_artifact`，并在当前固定分支路径上消费了来自同一 session、同一分支、同一输入归属树的显式交接 `p1.` 引用后，目标调用 `read_artifact({artifactRef,offset,limit})` SHALL 通过交接记录中的受信原生产者定位解析真实原产出调用，并完整沿用两道 `read` 门顺序、8192 字节完整 JSON 页编码、UTF-8 码点对齐与严格推进规则。面向模型的 `read_artifact` 参数 SHALL 保持原有三字段，不暴露内部 `callRef` 或 `conversationId`。

跨对话续读的每个成功读页 SHALL 持久化其真实原生产者定位（含跨对话原 `callRef` 归属）与冻结来源。后续消费该读页的模型请求、W-05 压缩摘要、历史召回、公开历史读取、宿主事实查询及再次委派转交 SHALL 还原该真实原生产者并复核具体 `prepared` 资源的当前读取权。若原产出调用在子对话完成后不再活跃，只要交接已提交消费且当前权限成立，续读仍直接读取原不可变展示字节，原业务工具与原 formatter SHALL NOT 重复执行。若交接记录与真实原生产者状态、表示或 `p1.` 不一致，SHALL 按 `corrupt-session` 拒绝，不得降级为裸引用查找或空来源放行。

#### Scenario: 子对话结束后父轮沿两道门续读完大结果
- **WHEN** 子对话产出截断 `p1.` 报告并经 `send(artifactRef)` 交给父轮后正常结束，父轮消费消息并分多页调用 `read_artifact` 直到 `done=true`
- **THEN** 每页依次通过 `read_artifact` 操作读门（携原产出冻结 `sources`）与原工具 `prepared` 资源读门；第一道未通过时不解开 `prepared` 快照，第二道未通过时零目标字节读取；全程原业务工具与 formatter 各自恰执行 1 次

#### Scenario: 读页后撤权阻止后续交付与摘要
- **WHEN** 父轮已成功读取交接附件的第一页，随后宿主撤销该原生产者的具体 `prepared` 资源读取权
- **THEN** 父轮读取第二页、将已读第一页纳入新模型请求或压缩摘要、以及公开历史与宿主事实读取均被拒绝或阻塞，失权内容零交付
