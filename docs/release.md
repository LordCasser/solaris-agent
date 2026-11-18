# 发布流程与版本记录

本页记录 Solaris Agent 的正式发布边界、版本递增规则、发布前检查和当前发布记录。版本政策的事实来源是[根 README](../README.md#版本与兼容性)与[共同 SDK 规格](../openspec/specs/multilanguage-sdk/spec.md)；本页只描述操作步骤和本次发布状态。

## 当前状态

- `0.2.0` 是当前正式发布版本：直接请求同 key 在途唯一 + workflow 期限声明，三语言包统一递增；`workflow-channel` 与 `session-configuration` schema 升 `0.2.0`，其余 9 项维持 `0.1.0`。
- `0.1.0` 是首个正式发布版本，源码基线冻结于 `4a8f68f`，附注 tag `v0.1.0` 已创建、未推送；registry 上传待执行。
- `v0.2.0` 的 tag 与干净产物记录见[当前发布记录](#当前发布记录)；文档提交在 tag 之后，只记录发布状态，不改变被 tag 的内容。
- 许可证为 **Proprietary / All rights reserved**，见[根 LICENSE](../LICENSE)。三个包只允许私有 registry 或单独书面许可下的交付，不发布到公共 npm、PyPI 或 crates.io。
- 正式发布时整体版本与 TypeScript、Python、Rust 三个包版本统一递增；共同 schema 仅在结构或语义变化时独立递增。

## 版本模型

| 变更类型 | 整体版本 | 三语言包 | 共同 schema |
| --- | --- | --- | --- |
| 只改语言内部实现、兼容修复或文档，共同合同不变 | patch | 同步 patch | 不变 |
| 0.x 新增公开能力 | minor | 同步 minor | 仅在合同变化时递增 minor |
| 0.x 破坏性变化 | minor | 同步 minor | 受影响 schema 递增 minor |
| 1.0.0 起的兼容修复 | patch | 同步 patch | 不变 |
| 1.0.0 起的破坏性变化 | 下一个 major | 同步 major | 按合同独立递增 major |

- `0.1.0` 之后不得原地修改已发布内容。需要修正时发布更高版本，并在 [CHANGELOG](../CHANGELOG.md) 中写明受影响公开 API、schema、执行语义、持久数据和升级动作。
- 开发分支可以暂时保留未发布改动；正式发布前必须一次性完成版本、锁文件、README 映射和 CHANGELOG 的同步更新。
- 不以 `channel.version`、`contentVersion`、JSONL 内部 `version` 或 `implementationHash` 代替包版本或 schema 版本。

## 发布前检查清单

在拟发布的干净提交上执行，工作区不得含未提交改动：

```sh
git status --short
python/.venv/bin/python scripts/check-release.py
for directory in . typescript python rust; do
  (cd "$directory" && openspec validate --all --strict --no-interactive)
done
```

三语言回归与源码外消费：

```sh
cd typescript && PATH=/opt/homebrew/bin:$PATH npm test && npm run check && npm run test:package
cd ../python && .venv/bin/python -m pytest -q tests
cd ../python && .venv/bin/python scripts/check-package.py
cd ../python && .venv/bin/python scripts/check-package.py --mcp
cd ../rust && cargo test --locked && cargo test --locked --all-features
cd ../rust && ../python/.venv/bin/python scripts/check-package.py
```

参考 HTTP 交付层对照（需要先构建三语言示例）：

```sh
cd typescript && npm run build
cd ../rust && cargo build --locked --example http_server
cd .. && PATH=/opt/homebrew/bin:$PATH python3 scripts/check-http-contract.py
```

生成并记录最终分发产物：

```sh
mkdir -p dist/sdk
npm pack ./typescript --pack-destination dist/sdk
python/.venv/bin/python -m build python --outdir dist/sdk
cargo package --manifest-path rust/Cargo.toml --locked
cp rust/target/package/solaris-agent-*.crate dist/sdk/
shasum -a 256 dist/sdk/*   # Linux 可用 sha256sum
```

检查项：

- `scripts/check-release.py` 必须通过；拟用 tag 加 `--tag vX.Y.Z` 时也必须通过。
- 四份 `openspec` 严格校验必须通过。
- 三语言全量测试、类型检查/编译检查和源码外包消费必须通过；包消费脚本从实际 tarball、wheel、crate 安装，不得从仓库源码导入。
- 产物只含声明的运行时内容；TypeScript tarball 不含 `src/test/openspec`，Python wheel 不含 tests/examples，Rust crate 只含 `Cargo.toml` 白名单内容。
- 文档已同步：根 README 版本映射、语言 README、相关 spec、CHANGELOG 和本页发布记录。
- 受控协议、本地 HTTP 和临时数据卷通过，不能表述为真实 provider、业务 MCP、IAM 或主机断电验收。

## 当前发布记录

| 项目 | 值 |
| --- | --- |
| 整体版本 | `0.2.0` |
| TypeScript 包 | `0.2.0` |
| Python 包 | `0.2.0` |
| Rust crate | `0.2.0` |
| 共同 schema | `workflow-channel`、`session-configuration` 为 `0.2.0`；`session-service`、`generation-channel`、`interactive-channel`、`loop-channel`、`tool-conversations`、`timeline-branches`、`model-catalog`、`usage-statistics`、`conversation-delegation` 维持 `0.1.0` |
| 许可证 | Proprietary / All rights reserved |
| Tag | `v0.2.0`（附注 tag，已创建，指向 `ffc4342`，尚未推送） |
| 发布状态 | 源码基线已提交；干净工作区产物已核验；registry 上传待执行 |
| 发布提交 | `ffc4342` `chore(release): publish 0.2.0` |

发布完成后，在本表追加日期、实际 commit、tag、三个产物文件名/大小/SHA-256、目标 registry 和安装复核结果；同时保留上述 schema 映射，不原地改写旧记录。

### v0.2.0 发布提交的干净构建产物

从 `ffc4342` 在干净工作区构建。这是产物记录，不是 registry 发布记录；crate 的字节数随内嵌提交变化，不作为版本常量（同 `0.1.0` 记录的说明）。

| 产物 | 大小（bytes） | SHA-256 |
| --- | ---: | --- |
| `solaris-agent-0.2.0.tgz` | 532,847 | `2935fefb0657b9e302274fe158b8a8bc9b9c60dfc0264d252e4bda405a9d359e` |
| `solaris_agent-0.2.0-py3-none-any.whl` | 395,500 | `c6a50739f3c7fc7c7bc5a48a8163e0936030bd4c6a34d4cd7c6833ac0d555469` |
| `solaris_agent-0.2.0.tar.gz` | 1,045,490 | `a1a12328a3188893d6dca9bf01fce7a800dfbde9b300bf24469a65fc6e47829e` |
| `solaris-agent-0.2.0.crate` | 1,569,722 | `2105bbe196f944310f2fc7261fe453fe4fe04564d086d29545d7b7ce0fd7e93e` |

### v0.2.0 验证证据（2026-11-19）

| 检查 | 结果 |
| --- | --- |
| 发布评审 | grok-4.7 与 gpt-6.2-sol 独立审查两笔 change 提交；6 项发现全部处置（语言 spec/README 同步、矩阵死链、schema 升版裁定翻转、CHANGELOG 迁移说明、Python README、注释精化），3 项经核实为既有跨 kind 行为或等价保护未改动（配置覆盖二次读钟、TS 期限定时器与 Rust 预取时钟等价、超大 timeoutMs 的既有边界） |
| `scripts/check-release.py` | 通过；版本、锁文件、11 个 schema 映射和许可证一致（Python 包检查器改为从 pyproject 派生期望版本） |
| `openspec validate --all --strict --no-interactive`（四目录） | 根 12、TypeScript 5、Python 4、Rust 3 项全部通过 |
| 三语言全量 | TypeScript **2678/2678**、Python **1694 passed / 1822 subtests**、Rust 全量 exit 0（新场景定向 9+3 项在内） |
| 分包消费 | tarball 243 条目/520.4 KiB、wheel 135 条目（默认与 `[mcp]` 双模式）、crate 302 文件；三个源码外 consumer 均首次恰 1 次模型调用、冷开重放 0 次 |

### 0.1.0 发布记录（历史）
| 整体版本 | `0.1.0` |
| TypeScript 包 | `0.1.0` |
| Python 包 | `0.1.0` |
| Rust crate | `0.1.0` |
| 共同 schema | `session-service`、`session-configuration`、`generation-channel`、`workflow-channel`、`interactive-channel`、`loop-channel`、`tool-conversations`、`timeline-branches`、`model-catalog`、`usage-statistics`、`conversation-delegation`，均为 `0.1.0` |
| 许可证 | Proprietary / All rights reserved |
| Tag | `v0.1.0`（附注 tag，已创建，指向 `4a8f68f`，尚未推送） |
| 发布状态 | 源码基线已冻结并提交；干净工作区产物已核验；registry 上传待执行 |
| 发布提交 | `4a8f68f` `chore(release): freeze 0.1.0 as the first published baseline` |

发布完成后，在本表追加日期、实际 commit、tag、三个产物文件名/大小/SHA-256、目标 registry 和安装复核结果；同时保留上述 schema 映射，不原地改写旧记录。

### 0.1.0 发布记录（历史）

| 项目 | 值 |
| --- | --- |
| 整体版本 | `0.1.0` |
| TypeScript 包 | `0.1.0` |
| Python 包 | `0.1.0` |
| Rust crate | `0.1.0` |
| 共同 schema | 11 项均为 `0.1.0` |
| 许可证 | Proprietary / All rights reserved |
| Tag | `v0.1.0`（附注 tag，已创建，指向 `4a8f68f`，尚未推送） |
| 发布状态 | 源码基线已冻结并提交；干净工作区产物已核验；registry 上传待执行 |
| 发布提交 | `4a8f68f` `chore(release): freeze 0.1.0 as the first published baseline` |

### 0.1.0 发布提交的干净构建产物

从 `4a8f68f` 在干净工作区构建（`cargo package --locked`，不带 `--allow-dirty`）。这是产物记录，不是 registry 发布记录。

| 产物 | 大小（bytes） | SHA-256 |
| --- | ---: | --- |
| `solaris-agent-0.1.0.tgz` | 531,796 | `0fbd1b13d30ce5cbf703f7455d27c8cd5ce71d079705df776b1cf4cf3e27dc19` |
| `solaris_agent-0.1.0-py3-none-any.whl` | 394,831 | `2a5c335df798d84c93a4360bd1e380d7766a9f0e04e766a2b8a6ba6d2f79252c` |
| `solaris_agent-0.1.0.tar.gz` | 1,039,144 | `7b20fe0b17a157762df10d75590f1e8d08969662ff034dee0e07c19ae05a0ba4` |
| `solaris-agent-0.1.0.crate` | 1,561,747 | `56412f0ac1ed6211da2b934482cfe5cdc9f5dbf54fe888a1d7b172a268054c33` |

- npm tarball 在相同 `dist/` 下重建逐字节相同；wheel 与 sdist 内嵌构建时间戳，因此哈希只标识本次构建。
- crate 解包后的文件内容只差 `.cargo_vcs_info.json` 里的提交 sha1；该差异会改变归档压缩后的大小（同一工作树在 `4a8f68f` 上为 1,561,747 B，在后续文档提交上重建为 1,561,752 B）。所以 crate 的字节数不是版本常量，发布身份以 tag 与提交为准，不以哈希或大小反推版本。
- 本轮整理的早期产物来自未提交工作区，哈希已废弃，不再作为证据。

### 本轮验证证据（2026-11-17）

| 检查 | 结果 |
| --- | --- |
| `scripts/check-release.py --tag v0.1.0` | 通过；版本、锁文件、11 个 schema 映射和许可证一致 |
| `openspec validate --all --strict --no-interactive`（四目录） | 根 12、TypeScript 5、Python 4、Rust 3 项全部通过 |
| TypeScript `npm test` / `npm run check` | 2663 项通过；`tsc --noEmit` 干净 |
| TypeScript `npm run test:package` | tarball 243 条目、519.3 KiB；源码外 ESM consumer 首次 1 次模型调用、冷开重放 0 次；严格类型检查从包内 `dist/src/index.d.ts` 解析 |
| Python `.venv/bin/python -m pytest -q tests` | 1682 项、1803 subtests 通过 |
| Python 包消费（默认与 `--mcp`） | wheel 135 条目、394,831 B；两种模式均 generation 完成、冷开重放 0 次 |
| Rust `cargo test --locked` 与 `--all-features` | 两轮均通过、0 失败；`cargo check --all-features --examples` 通过 |
| Rust crate 消费 | 300 文件全部落在 include 白名单；独立 consumer 首次 1 次模型调用、冷开重放 0 次；保留 4 条既有 `dead_code` 与 1 条 example 忽略 warning。归档字节数随内嵌提交变化，不作为验收常量 |
| `scripts/check-http-contract.py` | TypeScript、Rust、Python 三实现 15 项可观察结果一致 |

受控协议、本地 HTTP、临时数据卷和源码外分发包通过，不表述为真实 provider、业务 MCP、生产 IAM 或主机断电验收。TS 类型检查复用仓库 `npm ci` 的 `typescript`/`@types/node`；Python `--mcp` 安装需要网络；Rust crate 的本轮 SHA-256 受未提交工作区影响，正式发布需从干净提交重建。

## 外部发布步骤（本轮未执行）

以下步骤需要额外的 registry 地址、权限和书面许可。tag 已创建，其余未执行，不构成已发布：

1. ~~在最终验收提交上创建附注 tag~~：已完成，`v0.1.0` → `4a8f68f`。**推送仍未执行**：`git push origin v0.1.0`。
2. 将三个产物上传到私有 registry：
   - npm：按目标 registry 配置 `publishConfig` 后执行 `npm publish`；
   - Python：`twine upload --repository-url <private-index> dist/sdk/*.whl dist/sdk/*.tar.gz`；
   - Rust：在私有 registry 配置下执行 `cargo publish --registry <name>`。
3. 在干净环境按目标 registry 安装三个包，重复包消费检查；记录实际下载的版本和摘要。
4. 更新本页发布记录、根 README 映射和 CHANGELOG，确认发布版本不可变。

公共 npm、PyPI、crates.io 与当前 Proprietary 许可证不兼容，不应作为本版本的发布目标。

## 失败与回滚

- 版本号和已上传产物不可原地重用。发布错误通过更高 patch/minor 版本修正，不移动已推送 tag。
- registry 的 yank/删除只用于阻止继续安装，不改变本地证据和 tag 指向。
- 若只是本地验证失败，修正后重新生成产物和摘要，不更新发布记录中的“已发布”状态。
