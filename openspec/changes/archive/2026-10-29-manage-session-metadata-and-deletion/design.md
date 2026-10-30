# 设计

metadata 是 session 初始化的普通业务元数据事实，跟 session ID 和归属在同一次持久接纳中保存；不能先返回 session 再异步写 metadata。相同 ID 的幂等 create 返回首次保存的 metadata，不以 retry 请求中的新值覆盖。sessionId 按现有 channel/主体合同管理；metadata 中可能出现的业务 ID 只按值读取，不假设全局唯一、不自动去重。

list 与 view 是当前授权下的只读投影，不触发恢复。枚举结果按授权边界限制，只返回调用方可读取的 session 及其公开 metadata，不公开其他主体的存在性。API 遵循各语言风格，公开 HTTP 可观察字段/权限行为一致。

delete 与新接纳、输入提交、loop 定时触发和父子收尾在 session 原有串行边界竞争。只有静止 session（无在途调用、队列/待执行输入、活动 loop/子工作或待提交事务）可删除；否则明确拒绝且不先部分停止。删除一旦接受，先将 session 从可见集合中移除，再清除其 Journal 和附属文件；失败/中断不能让 list/open/recover 把它重新呈现为有效 session。该操作不创建后台清理工作流，也不取消活动工作。

实现设计见 [TypeScript](../../../../typescript/docs/README.md)、[Python](../../../../python/docs/README.md)、[Rust](../../../../rust/docs/README.md)。

删除使用同文件系统原子 rename，将原 session 目录移至所属 channel 下、sessions 集合之外的临时清理路径，再只清除该路径。无需持久删除账本或后台清理状态机。旧 session 句柄在移除时永久失效；之后显式 create 可创建相同 ID 的新对象，旧句柄不能写入新对象。list/open/recover 只识别 sessions 集合中的有效对象；清理失败的临时目录不会重新变成会话。新建与删除均需经过原加载/生命周期边界，不能让 create 在 rename 前取得可写旧 handle 并越过删除。


SDK 在 server 上提供 deleteSession/delete_session；metadata 作为 create 的可选参数，HTTP PUT 接受可选 metadata object，省略时维持无该字段的视图。HTTP 删除成功为空正文 204，查询已删除 ID 仍按 session-not-found/404。删除只检查当前 delete 权限，不依赖旧实现可执行、provider 在线或历史正文可读；列表和视图继续检查各自 read 权限。

删除需等待原加载/初始化完成，并使旧对象永久失效；同 ID 再创建是新对象。缓存淘汰按对象身份核对，迟到的旧删除、授权回调或提交不能删掉新对象或写到它的目录。授权等待尚未接纳的输入不算持久活动，但在删除后恢复必须失败。观察者本身不阻止静止会话删除，删除使原观察退出；不能以断连或关闭观察者代替活动收尾。

未启动 loop 没有调度可删除，已明确停止且收尾完成的 loop 可删除；等待下一轮的活动 loop 仍忙碌。冷打开、实现不可用但保留未终结输入的 session 仍忙碌，须由宿主先明确取消/收尾。删除清理属于本次受控 I/O；server close 在其结束前不能释放卷锁。
