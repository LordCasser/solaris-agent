# 同树 conversation 等待共同 fixture

根 change：[extend-conversation-wait](../openspec/changes/archive/2026-10-29-extend-conversation-wait/design.md)。

复用三语言 timeline HTTP host，新增独立的 `wait` interactive channel，不改变既有 chat/flow 配置：

- channel.instructions `Contract wait.`；main.instructions `WAIT_MAIN`，model 使用原 fixture/contract-model、sampling.maxOutputTokens=128、tools=[]。
- delegation.targets.worker：同 model/sampling，instructions `WAIT_WORKER`、tools=[]、end schema `{type:"object",properties:{answer:{type:"string"}},required:["answer"],additionalProperties:false}`。
- delegation.maxGeneration=2、maxChildren=4；limits.timeoutMs=60000、headroomTokens=128、maxModelCalls=40、maxToolCalls=60。
- `implementationHashes.wait` 固定 `a` 重复 64 次；server model concurrency=4（原 fixture 默认可满足时不必重复设置）。原 registered lookup 不改变。
- host 原有 SOLARIS_RECOVER=0 只读启动与默认显式 recover 规则继续生效。

根脚本用真实本机 HTTP provider 发送 Chat Completions 工具响应，通过主对话收到的创建回执取得 child ID，不读私有记录。case 输入带 WAIT_CASE 标签，child material 带 WORKER=A/B/C 标签。部分 provider 响应由测试 gate 控制，保证观察到了真正挂起的等待。SSE tool startedAt 和回执、activity、usage 都来自公开入口。

共同场景：兄弟等待、同时互等、三方环、自等、隐式祖先环、message 唤醒、跨根拒绝、关闭/SIGKILL 后只读启动不续行及显式恢复原等待。原生补足单模型/工具许可、取消/撤权、注册竞争、旧 turn、wait-any 解边和复杂后代关系。创建回执的 wait 对象须原样用于 observe 并由真实工具 parser 接纳。

等待回执仍只有状态摘要。完成 reason 不等同业务成功，不因快照/消息唤醒宣称目标已结束。控制器只释放受控 provider 响应，不模拟持久完成事实，不在 runtime 内加测试 hook 或创建 sleep 占位任务。
