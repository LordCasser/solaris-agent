# scripts

发布前的包边界检查工具目录:在源码目录之外消费实际 tarball,证明 `solaris-agent` 能被独立安装和使用。脚本不随包分发([package.json](../package.json) 的 `files` 只列 `dist/src` 与 `LICENSE`)。

## 在发布链路中的位置

```text
src/ + test/ + openspec/           源码与规格,不进包
  ↓ npm run build(prepack 触发)
dist/src/                          编译产物 + 提示词资产副本
  ↓ npm pack --json --pack-destination <tmp>
solaris-agent-<version>.tgz       实际分发产物
  ↓ npm install <tarball>(临时 consumer)
node_modules/solaris-agent/       消费侧看到的内容
  ↓ ESM consumer + tsc --strict    运行时与类型两条消费路径
```

职责边界:

- 只验证「分发产物可独立消费」;不发布 registry、不创建 tag、不改版本号或包版本。
- 与 `npm test`(源码内 `node:test`)、`npm run check`(工作区 `tsc --noEmit`)互补而不替代:那两项证明实现正确,本项证明打包边界正确。
- 断言只读 tarball、临时 consumer 与包根公开入口;不导入仓库 `src/` 的类型或模块,因此不会用源码绕过包边界。
- 入口见 [typescript/README.md](../README.md);发布元数据见 [package.json](../package.json)。

运行(需要 Node >= 24、`npm` 在 PATH,并已在 `typescript/` 执行过 `npm ci`):

```sh
cd typescript && npm run test:package
```

## 文件

- `check-package.mjs` — `npm run test:package` 的实现,一条命令完成五段检查,任何断言失败都以非零退出并打印具体条目/路径,成功只打印一行含 tarball 名称与版本的结果:
  1. **打包**:在临时目录执行 `npm pack --json --pack-destination`,读取返回的文件名并与 `package.json` 的 `name`/`version` 比对(脚本内解析 JSON 时容忍 `prepack`/`build` 输出混入 stdout)。
  2. **条目**:直接读 `.tgz` 的 512 字节 tar 头(含 pax/GNU 长名记录),不依赖打包器自述——只允许 `package/dist/src/**`、`package/package.json`、`package/README.md`、`package/LICENSE`;显式断言不含 `src/`、`test/`、`openspec/`,`exports` 指向的文件与 `dist/src/core/prompts/` 运行时资产都在包内。
  3. **安装**:把该 tarball `npm install`(`--omit=dev --ignore-scripts --no-audit --no-fund`)到源码树之外的临时 consumer,断言安装位置、版本、`LICENSE` 存在且不含 `src/`。
  4. **ESM 消费**:运行只导入包根的 `consumer.mjs`(`defineGenerationChannel` + `createAgentServer` + `createSession` + `submit` + `wait` 得到 `completed`),随后 `close()`;再用同一 `dataDir` 重新 `createAgentServer` + `openSession`,原 `requestId` 再次 `submit` 返回原结果。注入 fake protocol 计数,断言首次 1 次调用、冷开重放 0 次;`import.meta.resolve` 证明模块来自 consumer 自己的 `node_modules`,全程不访问网络。
  5. **类型消费**:在 consumer 内写 `consumer-types.ts`,只从 `"solaris-agent"` 导入 `AgentServerHandle`/`SessionHandle`/`SubmissionHandle`/`createAgentServer`;包根未导出装配选项类型,因此 `ServerOptions` 取 `Parameters<typeof createAgentServer>[0]`。用仓库 devDependencies 里的 `typescript` 执行 `tsc --project ... --noEmit --strict --traceResolution`,并断言解析结果是 consumer 内的 `dist/src/index.d.ts`、没有读仓库 `src/`。
  - 已知限制:依赖 PATH 上的 `npm` 与 Node;类型检查复用仓库已安装的 `typescript`/`@types/node`(取自 `package.json` 的 devDependencies,不是包源码类型),缺失时提示先执行 `npm ci`;不验证 registry 发布、签名或人工发布步骤。
