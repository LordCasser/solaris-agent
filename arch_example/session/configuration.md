# configuration.py

向调用方投影允许选项并处理 session 选值；admission 再把当时选择固定到 input。选项声明和实际执行配置分开，使宿主可以授权选择而不泄露全部内部配置。

## 边界示例

配置修改先于下一次输入接纳成功时，后者固定新值；已经排队的输入仍用旧值。更新默认值不应重渲染已经派发的请求。

[所属模块](README.md) · [示例文件](configuration.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
