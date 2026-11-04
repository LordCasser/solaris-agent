# retry.py

输入是冻结 request、已有 attempts、错误分类和原 deadline；输出是允许/拒绝下一次派发的判断。它由 `sample.py` 在失败分支使用，不发网络请求，也不决定何时改变业务状态。单独放 retry 规则可以防止 endpoint 错误提示直接变成无限重试。进程恢复后按同一组持久化事实重新判断；若超时或达到上限，原请求失败收尾，不造一条延长期限的新 request。

## 边界示例

供应商建议稍后再试，但原绝对期限更早。retry 必须尊重原上限并交由停止路径裁决；端点 hint 不具有延长期限或增加额度的权力。

[所属模块](README.md) · [示例文件](sample.py) · [相关现行合同](../../../openspec/specs/model-catalog/spec.md)
