# 会话配置

共同字段与执行边界见[根合同](../../openspec/specs/session-configuration/spec.md)。TypeScript channel 定义可传入 `configuration: ChannelConfiguration`，Session 提供 `configuration()` 和 `configure({values, branchId?})`。`ConfigurationValues` 与 `ConfigurationView` 从包根导出。

```ts
const channel = defineInteractiveChannel({
  name: 'review', version: '1',
  conversation: {
    model: 'provider/fast', instructions: 'Answer the current input.',
    sampling: {maxOutputTokens: 2048},
  },
  limits: {timeoutMs: 120000},
  configuration: {
    conversations: {main: {
      instructions: {architecture: {label: 'Architecture', value: 'Review architectural constraints.'}},
      model: ['provider/fast', 'provider/deep'],
      maxOutputTokens: {min: 256, max: 4096},
    }},
    limits: {timeoutMs: {min: 1000, max: 120000}},
    knowledge: {directory: '/app/SKILLS', ids: ['software-engineer/archtecture']},
  },
});
const available = await session.configuration();
await session.configure({
  branchId: available.branchId,
  values: {
    conversations: {main: {instructions: 'architecture', model: 'provider/deep', maxOutputTokens: 4096}},
    knowledge: ['software-engineer/archtecture'],
  },
});
```

宿主仍需注册这两个模型及所需工具。`authorize` 的 `action: 'configure'` 控制更新权限，读取目录使用 read，执行仍检查 execute/tool 及材料来源；技能来源为 `skill:<id>`。HTTP 使用相同字段，GET/PUT `/channels/:channel/sessions/:id/configuration`；PUT 完整替换显式选择，`values: {}` 恢复会话初始化默认值。

运行时在新 session 初始化时读取当前技能目录，忽略子目录和文件符号链接，拒绝根目录直接放置 SKILL.md。既有 session 保存原目录内容，文件或目录删除后仍可恢复；同一服务中新建 session 会采用磁盘文件的最新内容。公开选项只返回 ID 和指令 label，不返回宿主路径、正文或 provider 连接信息。

当前默认值作为同一 Journal 的 configuration 记录保存，输入接纳保存选择。异步授权期间默认值变化会重新检查后接纳；已经排队的输入不受后续修改影响。interactive 请求通过历史引用的固定前缀投影采用该输入的指令和材料，原消息与旧请求不重写；压缩仍使用原历史坐标。恢复校验沿请求所属 input 查找模型。主 turn 保存当时工具权限，防止后续选择改变历史 child 出生权限的校验依据。

开放 `configuration.limits.maxModelCalls` 或 `maxToolCalls` 后，该字段约束一次输入及全部后代的逻辑调用；原 turn 和重试上限仍使用初始化时的宿主值，同一 ToolCall 的安全重放不会重复扣共享额度。`activeCommit` 在原提交锁内从请求／ToolCall 事实计算已用量，再接纳新调用；ask 和压缩摘要计入模型额度，取消子项不返还额度。额度耗尽保存整个输入的停止决定并中止本地任务；超额工具批次完整配对为未执行，不会执行其中的部分工具。请求重试和压缩替代请求的计数边界见根合同，没有增加第二份额度账本。

验证入口：`npm test`、`npm run test:package`，以及根 `python3 scripts/check-configuration-contract.py typescript`（先运行 `npm run build`）。打包测试在源码目录之外安装 tarball，再运行同一公共 API fixture。
