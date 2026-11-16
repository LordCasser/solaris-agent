# Cordis 上游：插件运行时的历史问题与架构边界

这是独立于 DSH vendor 分析的上游专题。固定版本为 [9aa1415af032f9a8f48253e7138a518da0dc7ed0](https://github.com/cordiverse/cordis/tree/9aa1415af032f9a8f48253e7138a518da0dc7ed0)，core package 为 `cordis 4.0.0-rc.11`，研究日期 2026-10-15。

## 导航

| 文档 | 一句话定位 |
|---|---|
| [应用执行接线](application-execution-chain.md) | 从 DSH 的真实启动配置，追到插件激活、工具注册、一次调用的 hook/dispatch，再到重载与释放；独立上游和 DSH vendor 分别核对。 |
| [架构概览](architecture-overview.md) | 此前按固定源码整理的机制说明；下面两篇进一步追踪提交历史和失败边界。 |
| [核心生命周期历史](core-lifecycle-history.md) | Context/Service/Fiber、注入身份、scope/isolate、注册effect、清理与事件语义。 |
| [Loader、配置与HMR历史](loader-config-hmr-history.md) | 配置图、表达式、module identity、热替换时序、Node私有API与失败恢复边界。 |
| [历史范围](history-scope.json) | 600个可达提交，历史起于2022-05-18；本基线非merge与first-parent均600，不能据压平历史虚构每个PR的完整开发过程。 |
| [引用提交索引](referenced-commits.json) | 本专题实际引用的上游commit。 |
| [DSH中的Cordis问题链](../deepseek-harness/cordis-lifecycle-and-reload.md) | 另一代码基线的应用与vendor补丁。 |
| [软件工程/接口组织对照](../../comparisons/software-engineering/README.md) | 真实接口、模块树和代码片段。 |

## 三层证据必须分开

| 层次 | 固定来源 | 能回答什么 |
|---|---|---|
| Cordis 上游 | `cordiverse/cordis@9aa1415…` | 当前上游core/loader/HMR实现与历史修复 |
| DSH vendor | `deepseek-ai/deepseek-harness@5719020…/vendor` | DSH实际运行的拷贝、rescope和本地补丁 |
| DSH应用 | 同DSH提交的packages/apps | 服务依赖在真实Agent、persistence、approval等功能中的使用方式与失败链 |

DSH [vendor来源清单](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/vendor/README.md)记录了各组件上游基线和本地修改；这不表示当前vendor与任一上游tag完全相同。

典型差异是 provider-cleanup 屏障：

- 上游 [9cad5e8e03ac718c2033ed0f17a744735daac152](https://github.com/cordiverse/cordis/commit/9cad5e8e03ac718c2033ed0f17a744735daac152)把已登记依赖关系的等待提前到Fiber自身清理之前；固定DSH基线没有同一实现。
- 不能用上游测试为DSH的root shutdown作担保，反过来也不能把DSH的局部补偿当成上游已有功能。

## 读这些案例时需要追问

1. 依赖指向哪个service binding、哪次Fiber activation，而不只是哪个名字？
2. 注册何时对外可见、disposer何时归属owner、通知期间能否同步重入卸载？
3. reload是否只更新配置、替换模块，还是重新启动资源？三个层次可恢复程度不同。
4. 隔离映射是服务解析规则还是安全边界？不能默认后者。
5. awaited cleanup涵盖哪些已登记依赖，哪些外部句柄/隐式引用仍在合同之外？
6. 文档里的保证对应哪个版本；新修复是否同步到了实际消费者？

这些问题用于客观理解软件机制，不替 Solaris 选择插件架构或组织形式。

## 验证边界

- 本轮读取真实parent diff、HEAD源码及测试断言，不安装依赖、不执行Cordis代码。
- 若某项是静态发现而非历史已确认修复，正文单列为“待复现”，不把推断写成已运行故障。
- 链接固定commit；每条结论应结合其条件、失败路径和测试覆盖阅读。
