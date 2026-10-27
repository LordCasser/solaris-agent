# 在原请求保存所选目录 key

公开角色配置保留 JSON 边界，model 为明确字符串；不额外引入 ModelKey 类型树。配置解析只按第一个 `/` 分割，provider id 非空且不含 `/`，后续 model id 原样精确查找。一个 provider HashMap 承担协议、地址、认证引用、models 和 wire 映射；不保留 endpoints 别名。

锁定 role 继续持有原 provider 配置，模型能力与上下文预算从同一目录项读取。prepare_request 将 role.model 保存为 request.model，并以 catalog.wireModelId 或 id 构造 payload.model。summary 继承原 request.model，replacement 沿原记录复制。样本派发核对冻结 key 与锁定 role，一次 attempt 仍引用原 requestRef；当前授权收到完整字符串，响应 model 不参与归属。

公共 Journal validator 拒绝改写请求出生的 requestRef/model/owner/purpose/summaryFor，以及已保存 payload/result。完整状态中的配置与请求必须是新目录形态，已存 key/wire 映射须和锁定 role 一致；不解析当前目录。resume 仍比较当前与原完整 provider 配置、工具和 implementation hash，所以同 key 改 wire、地址或认证引用不能悄悄重路由。

验证先迁移原生回归，再用公开 API 确认同 wire 三个 key、model id 内斜线、精确匹配与重复配置拒绝、写入冻结字段和配置漂移恢复。最终默认/MCP、examples 与实际 crate 源码外消费由 tasks 记录。
