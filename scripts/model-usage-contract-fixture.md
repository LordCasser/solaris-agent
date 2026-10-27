# 模型身份与用量共同 fixture

[check-model-usage-contract.py](check-model-usage-contract.py) 将同一份 [23 组输入和独立数值断言](model-usage-contract-cases.json) 交给三个公开 SDK 适配器。case 的 name 仅用于报告，id 为实际合法 session UUID；steps 按顺序执行公开 workflow 直接请求，每个步骤给出完整 model key 和受控协议事件。所有目录项发送同一 wire model，用以检查目录身份不会被传输名覆盖。

适配器仅装配 channel、provider、授权与受控协议，使用公开 submit、usage、open 和 HTTP 接口。协议按步骤发送事件，最后返回正常结果；非法计量使业务失败，查询仍应保留此前已提交观测。空 steps 是没有模型调用的纯程序 workflow。

每组返回 session usage、原输入 usage、移除当前 channel/provider 后冷打开的 usage、实际 wire model 和授权 model、HTTP 未定义参数/缺失输入的错误，以及查询前后 JSONL 是否逐字节相同。检查脚本逐项对照手写数值断言，并比较三语言全部 totals/byModel/byPurpose；不要求内部引用或提交粒度相同，但各语言的冷打开及输入范围必须保留原 commitSeq。

覆盖未知与零、90%/9% 缓存算例、覆盖率、部分最终确认、累计修正、重复确认、缓存与 reasoning 分项、临时超总量、冲突整批拒绝、非法类型/字段/确认、安全整数边界，以及含斜线和跨 BMP 的 UTF-8 模型排序。重试、实际摘要、loop 多轮同名调查、rewind、撤权/close、追加故障和溢出的 SDK/HTTP 验证由原生测试补充。共同 HTTP/timeline 脚本还检查 SIGKILL 后未知 attempt、全物理分支用量及滚动摘要不重复计量。

```sh
npm --prefix typescript run build
cargo build --manifest-path rust/Cargo.toml --locked --example model_usage_contract
python3 scripts/check-model-usage-contract.py
```

可指定语言单独定位。这些是受控模型与本地持久化验收，没有请求真实 provider、价格或账单，也不测量物理 KV 显存。
