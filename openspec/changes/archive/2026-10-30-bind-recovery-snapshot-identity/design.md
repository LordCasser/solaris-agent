## Decisions

ID标识可在显式删除后重用，不能充当一次recover的对象资格。扫描与原对象加载构成一个存储快照边界；创建初始化、删除注销和冷加载按同一生命周期顺序协调。复用原锁/提交队列，必要时增加一个宿主结构性存储门，不新增持久generation或另一份会话索引。

边界内只做注册、扫描和受控存储I/O，不等待外部授权或运行模型/业务代码。边界外逐个恢复原对象；删除使原对象永久失效，旧恢复不能重新查同ID。关闭等待自己已接纳的结构性I/O后才释放卷所有权。统一锁顺序，不在持有单对象锁时反向申请扫描门。

Rust已有storage gate和Arc快照，保留原生实现并新增共同回归。TypeScript与Python采用各自运行时的串行机制，具体见[TS](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。
