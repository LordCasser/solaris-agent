# 官方模型 SDK 评估：保留当前协议实现

2026-10-26，以 Node v26.12.0 比较当前 `chatCompletions` 与官方 `openai@7.43.0`。结论是继续使用 Node fetch 和当前 SSE parser。SDK 的 URL、认证和重试可配置，正常工具和 usage 也能传递；阻碍在于默认 typed stream 丢弃本项目判断完整流所需的原始终止证据。评估完成，SDK 没有进入生产依赖。

## 重现

在 `typescript/` 执行，候选依赖只安装在临时目录：

```sh
sdk_eval_dir=$(mktemp -d /tmp/solaris-openai-sdk-XXXXXX)
npm install --prefix "$sdk_eval_dir" --registry https://registry.npmjs.org --ignore-scripts --no-audit --no-fund openai@7.43.0
npm run build
node scripts/evaluate-openai-sdk.mjs "$sdk_eval_dir/node_modules/openai/index.mjs"
npm test
npm run check
npm run test:package
rm -rf "$sdk_eval_dir"
```

[实验脚本](../scripts/evaluate-openai-sdk.mjs)只访问本地 HTTP fixture；最后的 raw Response 场景使用注入 fetch，不进行网络请求。33 组输入分别喂给现有实现与 SDK；每组都断言发送次数、路径、请求 JSON 和认证头。预先取消是每种实现 0 次，其余为每种实现 1 次，包含 408、409、429、500、socket 断开和重定向。并发使用两个不同 endpoint 与凭证，Bearer 和 X-API-Key 没有串用。不是远端 provider 联调。

SDK 配置显式设置 `apiKey`、`baseURL`、`organization: null`、`project: null`、`maxRetries: 0`、`fetchOptions.redirect: 'error'`，X-API-Key 请求删除 Authorization；避免进程环境默认为另一个 endpoint 加租户或凭证。实验使用 60 秒 SDK timeout 和调用方 signal；这只构成实验配置，不能作为生产 core 原期限的替代方案。SDK 源码仍会设置内部 timer，`timeout: 0` 也会设置零延时 timer，并非关闭超时；本次没有为了适配它新增超时层。

## 相同原始字节的结果

“SDK 正常结束”只表示原始 typed iterator 没有抛异常，不代表 Solaris 接受该响应。工具聚合、usage 归一化与最终结果仍是 Solaris 的责任。

| 输入 | 当前协议 | SDK typed stream |
|---|---|---|
| 正常 finish + `[DONE]` | result | 正常结束 |
| finish 后 EOF，缺 `[DONE]` | incomplete-stream，可重试 | 正常结束，与正常输入的事件数组完全相同 |
| `[DONE]` 后额外 data frame | invalid-stream | 忽略后续内容，事件数组与正常输入相同 |
| `[DONE]` 后尾部半帧 | incomplete-stream，可重试 | 忽略尾部，事件数组与正常输入相同 |
| `[DONE]` 缺最后空行 | incomplete-stream，可重试 | flush 尾帧，事件数组与正常输入相同 |
| 有正文和 `[DONE]`，缺 finish | incomplete-stream，可重试 | 正常结束；自有归约器可补 finish 校验 |
| 注释与没有 data 的空帧 | 忽略 | 忽略 |
| `data:` 空内容或坏 JSON | invalid-stream | SyntaxError；可映射 |
| `choices` 是字符串 | invalid-stream | 原样返回；静态类型不做运行时校验 |
| JSON 字符串中 0xff | transport，可重试 | 解码为替换字符，正常结束 |
| 超过 512 KiB 的注释 | model-output-too-large | 没有总 wire 字节上限，正常结束 |
| SSE 字节但 content-type 为 JSON | invalid-stream | 仍解析 SSE |
| SSE error 对象 | 脱敏 model-error | APIError 含原错误；可映射但不能直接持久化 |
| 正文后 socket 被销毁 | transport，可重试 | TypeError；可映射，未重发 |
| 消费首个正文片段后取消 | 抛原取消原因 | iterator 正常结束；适配器需再次检查 signal |
| 发送前已取消 | 抛原取消原因，0 请求 | APIUserAbortError，0 请求 |
| HTTP 307 | transport，可重试 | 配置 redirect:error 后 APIConnectionError，未跟随 |

脚本还断言 UTF-8/CRLF 逐字节拆包得到“你”；交错的两个 tool call 保留每次 id/name/arguments 片段，当前协议最终合并为 `call-0/sum` 与 `call-1/lookup`；usage 取得 input 9/output 3/cacheRead 4/reasoning 1。只有 cacheRead 2 时当前协议保留 input/output 未知，SDK 原始 chunk 也保留该信息。SDK 没有损坏这些数据，采用后仍需已有的聚合和 usage 检查。

HTTP 400 的 `context_length_exceeded` 与 `context_overflow` 在 SDK APIError.code 中保留；映射为 context-overflow 没有障碍。401/403 可映射 model-auth，429 可映射 rate-limit，500 可映射 transport；本项目 400/408/409 仍应保持 invalid-request。所有候选 HTTP 异常都包含合成的 provider body 标记，当前 ModelError 不包含；SDK 异常不能直接进入日志、Journal 或公开错误。`maxRetries: 0` 实测关闭了这些状态及传输错误的自动重发，不能以“SDK 一定有隐藏重试”为由拒绝它。未使用 workload identity/provider 认证，也未评估其刷新流程。

## 为什么 raw Response 没有带来当前收益

脚本用公开 `.asResponse()` 读取 `正常流 + 尾部半帧`，逐字节等于输入。这条路线可以保留终止证据，但其后仍需当前 SSE parser、fatal UTF-8、512 KiB wire 上限、finish/DONE/尾部校验、工具归并及 usage 处理。非 2xx 在 `.asResponse()` 返回前仍由 SDK 读 body 并创建 APIError，也要保持当前有界读取和错误脱敏。自定义 fetch 拦截原字节或使用 `_iterSSEMessages` 私有内部 API 都会再加适配责任。

默认 typed iterator 的四个完全相等反例说明：单靠 chunk 归约不能同时接受正常响应并拒绝相同事件序列对应的坏输入。保留 raw 路线可以实现，但当前单一 Chat Completions 协议没有能删除自有解析代码的证据。保留现状更符合当前边界；这不推导出“所有官方 SDK 都不适合”，也不预判未来其他协议。

## 安装成本与源码依据

`npm view openai@7.43.0 ... --registry https://registry.npmjs.org` 与 `npm pack ... --json` 的元数据：tarball **3,559,181 B**，解包文件总计 **22,916,510 B**，**4,017** 个文件，无必需运行时 dependencies。optional peer 不在此次普通安装中自动安装。完整包成本不等于运行时加载大小、内存或 tree-shaken bundle；体积是次要取舍，不是单独拒绝依据。完整性为：

```text
sha512-fBjKaDFG8AVfkGYoIo/E+xNRlNk7nx2nQ9GoQtXfePzPjg4QcT6nejkhXayJnEwSpFGfthOrAPI2KXj5yAqg9A==
```

直接检查候选安装包中的 `src/core/streaming.ts`（sentinel 后 break、EOF flush、取消吞并）、`src/internal/utils/bytes.ts`（非 fatal TextDecoder）、`src/client.ts`（重试、timeout、headers、错误读取）和 `src/core/api-promise.ts`（raw Response），以本地运行结果核对，而非把在线 main 分支当作固定版本。[OpenAI 官方重试说明](https://developers.openai.com/api/docs/guides/rate-limits)要求自管重试时关闭 SDK 重试或纳入限制；本项目 core 已拥有持久 attempt，实验因此明确关闭候选重试。

## 验证与范围

本次 `npm test` 182/182，`npm run check` 通过，`npm run test:package` 1/1。保留现有协议 fixture，新增手动实验覆盖上述候选差异；生产 package/锁文件、公开类型、HTTP 和持久 JSON 没有因本评估改变。真实 BigModel 证据仍见[开发记录](development.md)，本次未重跑，不将本地实验冒充真实 provider 兼容认证。父代理已独立审阅差异与证据并重跑 33 组和 raw Response 断言，通过后归档本评估。
