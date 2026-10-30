## Invariants

响应正文只保存一次；text 从有序 text blocks 得到，reasoning 与 text 不混淆。完成状态和历史必须引用既有响应，不能复制整个响应到多个可变检查点。工具调用的原 provider ID、callRef 与消息归属仍须配对。

Journal 的完整批次仍是唯一发布边界。正文持久完成而关联批次未提交时，不得发布成功或消息；恢复只能采用已提交的原请求结果，不能从孤立内容补成成功，也不能重新采样已保存结果。

实际字节限制同时考虑 UTF-8、JSON 转义和提交封装。原本合法的大正文需要可提交的表示；不能通过提高 Journal 上限、降低输出上限或吞掉提交错误来规避问题。复用既有响应与不可变 artifact 机制；语言内部编码不成为公共合同，不增加通用执行账本。

按实际调用范围读取正文；requestRef、原模型/来源授权和生命周期继续沿原冻结请求检查。冷打开和历史分支不得绑定到当前默认配置或较新的正文。响应、消息、最终 output、SSE 和下一次模型 payload 的内容必须一致。

实现细节与成本分别记录到 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。

## Encoding boundary

本轮在 Journal 的写入编码及冷重放边界完成物理消重，内存 Records 仍采用既有完整逻辑结构。模型结果先用既有 artifact 存储保存 canonical blocks，原 Request 保留内部正文描述符；编码省略可派生的 result text/blocks。assistant 消息和 interactive turn/input 终态明确引用原 requestRef，编码省略正文，重放依据原响应还原后再执行现有候选/历史校验。引用须验证原 conversation/turn/input 身份，不按相同正文猜测来源。投影移除内部引用字段。

这样不需要额外内容缓存或把同步历史算法改为异步。正文是 Journal 引用的持久状态，丢失或校验不符属于存储损坏；它不等于可缺失的外部模型实现。正文写入成功但关联日志未提交会留下孤立 artifact，不能以此确认结果。宿主显式恢复沿原已提交请求处理。业务 readOutput 可能改变输出形状，没有响应引用的业务输出继续按原逻辑保存，不擅自用模型字符串代换。
