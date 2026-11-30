# Design

Provider 声明是宿主配置边界。`endpoint` 是其内嵌值，`endpoint.url` 用于自定义完整路径；现有 `baseUrl` 继续选择 Chat 标准后缀。query 编码及 HTTP header 装配由内置协议负责。同一个密钥引用通过现有 dispatch 的凭证解析与授权顺序处理，`auth.header` 只改变单凭证放置的位置。

自定义网关进入现有 channel implementation binding。描述符按实际绑定的位置加入有效 URL 选择、query、普通 header、协议、输出上限字段和认证方案、头名及凭证引用。header 名采用小写，空映射和显式缺省值与省略等价。旧式接入没有这些扩展时保持现有指纹。此处复用 `recover` 的实现兼容检查，也保留历史读取和通用取消。路由包含值均由宿主声明，凭证值由 attempt 按当前主体解析。

共享合同见 [model-catalog](../../specs/model-catalog/spec.md)，实现验收从各语言公开装配与提交入口运行，再用实际分发产物连接同一受控假网关。用重启前已接纳的可恢复输入验证漂移和密钥轮换。本轮只接入装配时绑定的网关。动态选模的 Provider 一致性、同 wire 名限额归属和 skill 正文加入后的预算统一仍按前序审查单独处理。完整插件注册、按模型覆盖网关、多个独立凭证以及新增 wire 协议在以后增量中定约。
