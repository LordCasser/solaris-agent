# 2026-10-31 SDK 同步与应用目录独立归档记录

本文档记录 `examples/macro-observatory/` 从仓库根目录拆分为自包含示例应用并与主干 TypeScript SDK 同步的架构基线。日常运行与最新部署规程请参见 [macro-observatory.md](macro-observatory.md)。

## 1. 仓库与包消费边界

- 仓库根目录维护三语言（TypeScript / Rust / Python）通用 `solaris-agent` SDK；金融示例的业务源码、前端、测试、依赖锁文件、Docker/Compose 配置与文档完整收敛于 `examples/macro-observatory/`。
- 示例应用不通过相对路径引用仓库 `typescript/src` 源码，而是通过 `vendor/` 下的标准 `npm pack` 产物消费 `solaris-agent` 公开入口，并通过 `npm run test:package` 在仅含生产依赖的临时目录中验证独立运行。

## 2. 公开接口适配摘要

- 适配 SDK 的 Provider 模型目录、每频道独立实现摘要、显式工具注册表（`registeredTools`）、按操作授权（`authorize`）以及内置 `end` 工具提交结构化候选输出。
- 保持示例应用原有的环境变量命名并映射至新版 Provider 配置；单轮调查（含初稿与最多两次归档纠偏）共享会话级模型与工具调用预算。
- 金融业务校验规则、全球周末休市留档、安静时段跳过、不可变快照归档与每日校准评分逻辑保持不变。

## 3. 检索数据源演进说明

早期部署曾使用 Tavily 作为新闻检索源；在 2026-10-31 部署诊断中确认原检索配额触达上限（HTTP 432，因缺少有效证据快照被业务门禁拦截，未覆盖历史有效简报）。随后示例已将新闻检索全面切换为 DeepSeek Search（`POST /v1/tools/search`，使用 `DEEPSEEK_API_KEY`），完整配置说明见 [macro-observatory.md](macro-observatory.md)。
