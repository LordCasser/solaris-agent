# continuation.py

workflow 从指定旧检查点创建新分支并走 admission 接纳新的 continuation submission；interactive 后续 turn 由新 input 开启。单列是为了将“继续”表示为可查询的新持久输入，而非复活旧工作。

## 边界示例

workflow 从旧检查点显式续行时，新输入承接原解析值与进度，但有自己的 requestId、期限和预算。重跑 initial 会悄悄丢弃目标点已经采用的工作。

[所属模块](README.md) · [示例文件](continuation.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)

## 与 rewind 的两步分工(设计 16.4)

- `rewind`:创建并选中新分支,**只准备起点**,不接纳输入。
- `continuation`:在**已选中**的分支上接纳新 submission,从种子 checkpoint 推进——固定引用目标点的原输入与已解析值,不重跑 initial、不重新解析原业务正文。本文件不创建分支。
