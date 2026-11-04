# deletion.py

在授权且静止条件成立后从 registry/可见目录移除 session 并使旧句柄失效；与 close 分开，因为删除改变可发现身份，而 close 只结束本地活动持有。

## 边界示例

对象仍有恢复或执行在途时，删除不能让目录首先消失而任务继续写原路径。先核实静止并使原对象失效，再完成目录清理。

[所属模块](README.md) · [示例文件](deletion.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
