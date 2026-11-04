# investigate.py

通过稳定 key 创建或读取独立 conversation 调查，并取得经过本机 `end` 配对的候选。输入是 key、配置、材料和可选期限，输出是调查引用/候选结果。它独立于直接 request，因为调查拥有历史、工具批次、证据和子项收尾。配置需定义 end schema；普通文本 stop 不表示完成，end 必须独占批次，失败、授权未知和结果未知按原事实恢复。读取工具事实需要调查范围和当前来源授权。

## 边界示例

程序拿到的是可追溯的调查结果。成功 end 的证据可以很大，父流程可凭 callRef 按授权读取，而不必把整段私有调查历史拷贝进 checkpoint。

关联职责：[channel/workflow/advance.py](advance.md) · [core/conversation/react_loop.py](../../conversation/react_loop.md)。

[所属模块](README.md) · [示例文件](investigate.py) · [相关现行合同](../../../../openspec/specs/workflow-channel/spec.md)
