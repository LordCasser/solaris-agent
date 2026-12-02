## MODIFIED Requirements

### Requirement: 对话出生固定技能与指令预设的对称入口、单一事实源与轮次技能快照锁定
SDK SHALL 在根对话创建（`createSession`）、宿主创建子对话（`conversations.create`）与模型委派派生（`conversation_spawn` + `resolveSpawn`）三个对话出生入口对称支持初始化规范化 `ActiveBinding` 字段 `loadedSkills` 与 `instructionPreset`：
- `activeBinding.loadedSkills` SHALL 为当前对话 Layer 3 系统提示词固定技能的**唯一事实源**（出生时按入口规则完成初始化：显式传入 `skills` 时逐项校验存在于实时 `HostSurface.skills` 且在 Profile 允许集内，否则分别报 `400 skill-not-registered` / `400 skill-not-allowed`；省略时取 `Profile.knowledge.defaultSkills` 与实时 `HostSurface.skills` 的交集，不再因磁盘删除某默认技能而崩溃创建），通过 `Directive({ type: 'skills', skills })` 可精确替换该列表（传入 `[]` 显式清空全部固定技能；活跃轮中 `steer`/`interrupt` 对齐 Turn-Start 锁定的 `pinnedSurface.skills` 校验；已排队技能指令在事后 drain 遇技能刚被删除时按已持久化列表落盘并由渲染期安全跳过）；
- Layer 3 系统提示词渲染 `activeBinding.loadedSkills` 时，MUST 从本轮锁定的内存 `HostSurfaceSnapshot.skills` 中按 **`liveCatalog ∩ profileAllowed`** 实时解析正文；已被删除或撤权的技能 ID 在渲染期安全省略（绝不改写 `journal.jsonl` 亦不触发错误，若后续恢复存在且仍被允许则自动重新生效）；
- `activeBinding.instructionPreset` SHALL 持久化指令预设键名，且三语言 MUST 停止在对话出生时将 `profile.instructions` 拷贝固化进 `activeBinding.instructions`；轮次装配时实时从 `profile.instructionPresets[instructionPreset]` 或 `profile.instructions` 解析 Layer 2 指令（`Directive({ type: 'instructions', preset: null })` 统一清空预设回归 `profile.instructions`）；
- 三语言 `TurnDriver` MUST 在轮次接纳（Turn Start）与恢复待决交互时同步捕获并锁定不可变内存 **`HostSurfaceSnapshot`**（零磁盘技能文件读取）贯穿整轮，防止轮内 `SkillLoader` 重载或 `updateSurface({ skills })` 改变本轮 Layer 3 破坏 Prefix KV Cache；同时 `load_skill` 等控制车道内置工具 SHALL NOT 写入 `call.schedule.content` 8 KiB 调度缓存，确保开启 `toolScheduling` 时 `<= 32 KiB` 内联技能回执绝不触发 `503 corrupt-session`。

#### Scenario: 出生显式传空 skills 清空默认技能、热更预设文案立即生效且轮内刷新技能不破坏在途轮次 KV Cache
- **WHEN** `Profile` 声明 `defaultSkills: ['core/base']`、`allowedSkills: ['core/*', 'domain/*']` 与 `instructionPresets: { strict: 'v1 strict' }`，并启用 `toolScheduling`；宿主以 `skills: []`、`instructionPreset: 'strict'` 创建会话 S1，在 S1 第 1 轮工具执行中途通过 `SkillLoader` / `updateSurface` 更新 `strict` 为 `'v2 strict'` 并修改 `domain/a` 正文、删除 `core/base`，同时第 1 轮加载 20 KiB 技能
- **THEN** S1 第 1 轮全程保持 Turn-Start 锁定的 `HostSurfaceSnapshot`（`v1 strict` 与原技能正文，Layer 3 逐字节不变）且 20 KiB `load_skill` 回执在开启 `toolScheduling` 下完整落盘零损坏；第 2 轮自动采用 `'v2 strict'` 与最新内存技能目录，零 `skills.json` / `.skill-blobs/` 写入且零实现漂移
