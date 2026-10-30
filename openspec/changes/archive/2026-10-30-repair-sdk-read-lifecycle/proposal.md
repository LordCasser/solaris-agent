## Why

[补充审查](../../../../docs/reviews/sdk-updates/README.md) 确认 R01、R03、R04、R05、R06：恢复与删除竞争会创建空 Journal 并持续 panic；interactive child 的事实 scope 被误拒；删除后的旧事实句柄仍可读；response 在基础 read 被撤销后仍先定位 ref；workflow 事实缺少真实 conversationId。

本 change 修复既有 session-service/tool-conversations 合同，不引入新资源或通用权限层。R02 的正文持久表示单独处理。

## What Changes

- 恢复在任何修尾/写入前确认有效初始化及当前对象生命周期；枚举快照之后消失/删除的对象跳过，不能创建空 Journal 或影响其余恢复。
- 事实读取区分 main 与 child 的原 turn/输入归属，全部事实包含真实 conversationId，workflow 另含 investigationRef。
- 事实读取在授权等待前后和交付前核对删除/关闭，旧对象不能读取或影响同 ID 新对象。
- response/context 在定位 requestRef 前确认当前基础 read 和句柄可用性；原请求模型/来源授权仍沿原快照执行。

## Impact

三语言共同失败/恢复合同、原生回归、真实分发消费与审查记录更新。基础 read 已允许时仍保留原请求级来源拒绝 403/权限不可确认 503；未知 ref 为 404，不为隐藏请求级差异聚合无关历史授权。完全撤销基础 read 后，不同 ref 不能改变拒绝结果。包与 schema 保持首次正式发布前 0.1.0。
