# 修复 Python 日志确认后的进程崩溃丢失

## Why

`Journal` 用 `a+b` 的默认缓冲文件追加，`commit()` 未 flush 就发布记录并返回。小批次仍在 Python 缓冲区时，接纳或结果已确认，SIGKILL 却会丢失。这违反根 session-service 的持久接纳与恢复合同。

## What Changes

仅将 Python Journal 的二进制追加改为标准库无缓冲文件，保留现有部分写循环、同步校验、写失败 fault 和无 await 的发布边界。增加真实子进程在接纳及完成确认后未 close 即 SIGKILL 的恢复验证。操作系统接收写入后可抵抗进程终止，不新增逐提交 fsync，不宣称断电持久性。

## Impact

不改根功能和 HTTP 合同、不变更记录格式、不引入线程或异步存储层。更新 Python native-runtime、架构与验收记录。
