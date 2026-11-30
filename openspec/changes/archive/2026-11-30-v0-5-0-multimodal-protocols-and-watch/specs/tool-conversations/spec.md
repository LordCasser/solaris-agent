## ADDED Requirements

### Requirement: 多模态图片输入与工具回执的内容寻址落盘
SDK SHALL 在用户消息输入与领域工具模型投影（`toModelParts` / `to_model_parts`）中支持受检多模态 `image` 内容块：
- 输入图片块 MUST 严格采用唯一规范形态 `{ type: "image", mediaType, data }`（仅允许 `type`、`mediaType`、`data` 三个键，仅允许 `image/png`、`image/jpeg`、`image/webp`、`image/gif` 四种 MIME 类型；显式拒绝 `data:` URI 前缀、`http(s)://` 外链、`media_type` 别名或 `source`/`url` 嵌套字段），在接纳或落盘前严格校验 RFC 4648 标准 Base64、文件头魔数、像素尺寸（涵盖 PNG `IHDR`、GIF、JPEG `SOF` 及 WebP `VP8X`/`VP8L`/`VP8 `，宽或高为 `0` 的非法尺寸一律拒绝）与非空字节数上限（单张 `1 B ..= 20 MiB`），任何不合规载荷均以 `invalid-image`（400）拒绝；
- `toModelParts` / `to_model_parts` 返回的 `text` 文本块 MUST 与普通 `toModel` 投影一样受单次回执字符上限有界截断约束，严禁绕过有界模型投影直接向模型上下文注入无界长文本；
- 原始二进制字节超过 `8192`（8 KiB）的图片 MUST 先通过临时文件写入、`fsync` 与原子重命名持久化至 `<session>.artifacts/<sha256>.bin`，随后才在 `SessionJournal` 消息记录中保存 `{ type: "image", mediaType, bytes, artifactRef }`（及解析出的 `width`/`height`）内容寻址引用；`<= 8192` 字节的图片可内联保存规范化 Base64 与 `sha256`；
- 上下文窗口预算核算器（`estimateInputTokens`）MUST 按 `512x512` 图像瓦片规则（未知尺寸采用保守固定上界）估算视觉输入 Token，严禁将 Base64 编码字节长度直接折算为百万级文本 Token。

#### Scenario: 超过 8 KiB 的工具截图自动落盘内容寻址产物并保持日志紧凑
- **WHEN** 声明了多模态投影的截图工具返回一张 `32 KiB` 的合法 PNG 图片
- **THEN** 原始 PNG 二进制被原子保存至 `<session>.artifacts/<sha256>.bin`，持久消息记录仅携带 `artifactRef` 引用而非内联 Base64，且后续发往视觉模型的请求完整还原该图片

### Requirement: 实时对话上下文窗口预算快照读取
SDK SHALL 在三语言 `Session` 与 `ConversationHandle` 的只读 `context` / `contextBudget` 接口上统一暴露当前对话基于生效绑定（`activeBinding`）、八层系统前缀、激活工具 Schema 与有效历史投影（`CompactionView + RawTail`）计算的实时窗口预算快照（至少包含 `contextTokens`、`headroomTokens`、`reservedOutputTokens`、`availableInputBudget`、`estimatedInputTokens`、`remainingInputTokens` 与占用比例 `ratio`），且读取保持零副作用。

#### Scenario: 切换模型或追加消息后实时查询对话剩余窗口预算
- **WHEN** 对话完成一轮交互后宿主调用 `conversation.context()` 读取预算视图
- **THEN** 返回结构准确给出当前模型的总窗口、预留输出、估算已用输入 Token 与剩余可用预算，且不追加任何日志记录

### Requirement: 全领域工具实时有界进度上报
SDK SHALL 向所有领域工具（无论是否配置 `background`）的执行上下文注入 `reportProgress` 回调，将每次上报的有界摘要（截断至 512 字符）实时扇出至 `watch` 流的 `tool_progress` 事件而不写入持久日志。

#### Scenario: 普通非后台领域工具实时推送多阶段执行进度
- **WHEN** 一个未声明 `background` 的标准领域工具在执行期间连续调用 `ctx.reportProgress('阶段 1/2')` 与 `ctx.reportProgress('阶段 2/2')`
- **THEN** 订阅该对话的 `watch` 流按序实时收到两条 `tool_progress` 事件，且 `SessionJournal` 不因进度通知产生额外落盘记录
