# Python 卷锁与派生索引的 Windows 适配

## Why

Python 包入口加载 `storage/lock.py`，模块级 `fcntl` 导入使 Windows 在装配前失败。派生读索引也使用 Windows 缺少的 `os.pread`，并以 POSIX 方式同步目录。 [共同卷锁合同](../../../../openspec/specs/session-service/spec.md#requirement-数据卷单进程独占)

## What Changes

- `VolumeLock` 到装配时加载平台锁。Windows 以 `msvcrt.locking` 持有锁文件首字节的非阻塞独占锁，POSIX 使用原 `flock`。
- 派生索引用独立描述符进行二进制区间读取。Windows 用 seek/read；发布保留文件同步和同目录替换，省略派生目录同步。缺失或校验失败时从 Journal 重建。
- 共同规格、公开调用签名和持久数据形状沿用既有合同。权威大响应附件的落盘需要独立验证 Windows 的目录项持久化。
