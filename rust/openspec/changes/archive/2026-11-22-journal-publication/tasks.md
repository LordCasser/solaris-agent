# Tasks

- [x] 生成文件与 manifest：四项绑定、分类拒绝表、原子 rename、删除 sidecar
- [x] 写侧阈值发布、close 收尾、faulted 不发布、发布失败不回滚 canonical
- [x] loop/generation hydrate；interactive/workflow 恒 dense；digest 不符整份回退
- [x] rewind 强制发布；session 清理覆盖 `.index/`
- [x] 验收：dense 对照、损坏 manifest、mtime 失配、覆盖未命中、三次真实 SIGKILL
- [x] loop/generation 冷开恢复不克隆整份 `records`：键序不解码，只按 id 物化 session/binding/stop/loop/input/inbox；turn/call 留物理值；活动调查按 id 取。workflow 通道仍 dense。打开不读已闭合 resultBody，整份 `records` 才解码；digest 失配仍整份回退
- [x] 语言 `native-runtime` 的存储条款已同步为允许可重建、非权威的派生读索引；canonical JSONL 仍是唯一权威，失配整体回退 dense。
