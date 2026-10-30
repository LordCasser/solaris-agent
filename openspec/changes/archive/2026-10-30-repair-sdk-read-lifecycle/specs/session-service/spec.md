## ADDED Requirements

### Requirement: 恢复不得重建已移除对象

recover SHALL 在任意修尾或写入前确认对象具有有效初始化且未删除。ID 枚举后对象消失或被删除 SHALL 跳过，不建目录、空 Journal 或新 session，不以 panic 中断恢复。检查 SHALL 与原生命周期边界协调；旧对象不得写入同 ID 新对象。其他真实损坏/存储错误不得当作不存在静默忽略。

#### Scenario: 枚举后并发删除
- **WHEN** recover 已取得 A/B 的快照，在恢复 A 时 B 被合法删除
- **THEN** 放行 A 后恢复跳过 B，不重建文件；关闭后再次 cold recover 仍成功

#### Scenario: 未初始化的孤立目录
- **WHEN** 扫描遇到没有有效初始化的目录
- **THEN** 不将它作为 session 修尾、创建或调度

### Requirement: 请求定位前的基础读取检查

response/context SHALL 在按 requestRef 定位前检查当前基础 session read、归属和句柄生命周期。基础 read 被拒绝时，已知、未知或尚未完成的 ref SHALL 得到相同授权拒绝，不泄露请求存在/完成状态。基础 read 通过后，原 request 的模型、材料和绑定仍独立授权，未知 ref 保留 404，请求来源拒绝保留 403，权限不可确认保留 503，不聚合无关历史来源。

#### Scenario: 完全撤销基础读取权
- **WHEN** 调用方持有旧句柄但当前所有 read 均被拒绝
- **THEN** response/context 对已知和随机未知 ref 均拒绝，不以 403/404 差异确认存在性
