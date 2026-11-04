# state.py

活动 session 协调对象，持有 Journal、epoch、worker、timer、锁和观察者；提供共同 commit / active-commit 边界。它是易失运行态，不是持久事实的第二份账本。

## 边界示例

同一 session 可有多个句柄及并行 child，但原对象拥有一套活动资格。旧 worker 晚于 close 返回时，靠 epoch 与已提交事实阻止它重新装上定时器。

[所属模块](README.md) · [示例文件](state.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
