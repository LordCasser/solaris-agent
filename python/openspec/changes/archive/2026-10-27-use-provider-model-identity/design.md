# 先固定目录身份，再投影计量

对应根 [design](../../../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/design.md)。本语言先完成身份贯通，再建立 usage 模块；没有临时双注册表。

`config.model_key()` 按第一个斜线拆分，不 trim/lower/unquote；provider id 不能含斜线，model id 后续路径保留。`validate_provider()` 沿原标准 URL/认证和能力配置验证，允许 wireModelId 缺省为 id，装配拒绝重复 provider 和目录项。

session 角色快照保存 model 字符串和原 provider。`prepare_request()` 固定 request.model 与 wire payload；摘要继承被服务请求的 key。协议只接收 provider/payload/secret，不读取当前目录或响应别名改写身份。原完整恢复检查比较保存的 provider 内容，因此同 key 改 wire、地址、认证引用或能力仍阻塞执行；只读句柄不要求当前目录存在。

原 full/hot/cold 记录校验固定 requestRef/model/purpose/owner/summaryFor 与 payload；首次模型请求核对锁定角色、目录及原输入关系。当前 root 用既有 treap 派生 `@request:ref → record key`，支持热 attempt 的请求引用核对，不存计量或 birthScope 副本。

`test_model_identity.py` 验证同 wire 的独立 key、目录后续斜线、大小写与裸名拒绝、重复配置、原请求冻结、读取旧快照和配置漂移重开。完整验证分别记录在 [validation](../../../../docs/validation.md)。
