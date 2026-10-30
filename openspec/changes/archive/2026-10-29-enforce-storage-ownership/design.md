# 设计

锁的所有权与已打开的可写卷同生命周期，在任何 Journal 写入或恢复修尾之前取得；所有 session 共用这一卷级 owner。锁不是每次追加时的互斥手段，单进程内仍由既有 Journal/Runtime 串行化提交。服务关闭时，待关闭的 session/Journals 完成后释放锁；异常退出依赖 OS 回收进程锁。

锁定位以实际数据卷为单位，不能通过同一路径的别名绕过。另一个进程无法取得 owner 时必须明确失败，不能转成只读、覆盖 owner 或等候自动接管。进程锁不承诺 NFS 等分布式文件系统上的跨主机一致性，也不替代部署层单机单服务卷的约束。

锁文件本身不承载业务状态，不需清理 JSONL；锁与 Journal 初始化顺序确保竞争失败进程不会修尾或创建会话。语言实现方案见 [TypeScript](../../../../typescript/docs/README.md)、[Python](../../../../python/docs/README.md)、[Rust](../../../../rust/docs/README.md)。
