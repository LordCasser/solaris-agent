# Journal 候选与增量校验

D-J01 的 TypeScript 内部优化见 [native change](../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)，共同等价性边界见[根 change](../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)。本轮没有公开 API、HTTP、JSONL、错误类别、授权或停止规则变化，也没有新 schema、包版本、磁盘索引或启动快照。

## 测量与必要改动

受控 fixture 使用实际 SDK 执行 64 轮 interactive：321 个 JSONL 批次、386 条记录、354390 字节。旧实现每次 commit 先给 make 复制 386 项 Map，再为候选复制 386 项 Map；timeline 节点、分支与 input-head 容器另外复制约 386 项，值本身已经共享。完整 validator 单次 get/has 648 次、记录枚举 28950 项；原实现 100 次均值：一份 Map 复制 0.0128 ms，完整校验 1.2869 ms。独立一次冷打开 160.66 ms。这些是本机合成数据测量，不是容量或断电持久性结论。

因此热候选和 timeline 索引直接复用既有 RecordTree，而非新增另一份全量映射。完整校验的主要重复是旧 request 的冻结正文、所有 prefix 扫描和每个 conversation 的历史配对；热路径拆分冻结内容与动态关系，按实际依赖重查。纯存在性、缺失 key 和成员分组都参与反向失效；它们不能只由“本次写了哪个 key”代替。

## 约束边界

| 改动目标 | 需要重新检查的旧约束 |
|---|---|
| request 的 payload/result/owner/替换关系 | 该请求冻结字段、结果不变、attempt 链与互引；compaction 按 source/summary/replacement 的实际 get 反查 |
| 新增或修改 attempt.requestRef | 原/新 requestRef 对应的旧请求，结果标记与连续编号；孤立 attempt 自身拒绝 |
| conversation id/role/count/turn/request/batch | 旧 owner request 的 conversation/turn 关系、所有引用该 conversation 的 call、工具配对、interactive 输入/position/turn 聚合、compaction 源区间与计数 |
| 新增或修改 call | 所属 conversation 的完整工具配对、引用该 end 的终态、compaction 从原 assistant.callRefs 读取的来源 |
| input 或已归档 turn | base、相关 turn/输入终态；摘要 payload/compaction 依赖 accepted input 分组，覆盖 history 索引内部直接读取的原文与来源身份 |
| 新 message 或既有 message | 既有 key 改写先按原引用不变规则拒绝；新增须满足原 history 追加位置、conversation/history 总数、工具配对和公开 position/输入边界 |
| init、loop、rewind | init 改写执行完整 validator；loop 聚合与受影响 submission 分轮校验；rewind 仍由 Journal 原 current/CAS/idle/point 解释检查，候选 State 只复制 root 引用 |

`record-validation.ts` 的分组和依赖图只存在 WeakMap 中，绑定不可变记录视图；候选失败不修改旧视图的派生状态。正常结果、终态与 usage 更新依赖集合不变时不重新分配反向边。派生分组移组会从旧组删除成员；合法 attempt 在两个 requestRef 之间移出再移回已有差分测试，计数没有 undefined 墓碑。

不为每个旧请求登记逐 message 读边。64 轮末尾为 261 个 unit、808 条 active 依赖边与 808 个 physical reverse 成员、339 个 reverse bucket，单 unit 最多 70 条依赖、514 项分组成员引用。32 轮对应 133 个 unit、424 条 active/physical 边、179 个 bucket、258 项分组引用。Journal 在完整写入并发布新 State 后释放离开前缀的校验计划，包括 rewind；失败保留旧计划。旧 snapshot/catalog/history 保持原值，rewind 目标首写独立重建计划，避免每个历史 head 长期保留一份动态依赖图。原 false 标记移出会使 physical 成员在 32/64 轮累积到 1081/3145，本轮已改为删除不再使用的成员和空 bucket，差分测试要求 physical=active；不能只统计 active 边掩盖历史墓碑。正文只保存在原不可变记录中。interactive 聚合仍读取所属完整历史，conversation 改动仍可能触发其旧请求/call；compaction 检查仍读取必要源区间。成本取决于真实反向闭包，不能概括为所有提交 O(log N)。

## 可复跑结果

```sh
cd typescript
npm run build
node dist/test/journal-benchmark.js
npm test
npm run check
npm run test:package
openspec validate optimize-journal-candidate-validation --strict
openspec validate native-runtime --type spec --strict
```

`journal-benchmark.ts` 先重放同一合法批次建立已验证前缀，再单独计数和计时。下表是 2026-10-27 一次运行；UUID 会改变 AVL 形状，节点访问/分配和墙钟可以波动。分配计数包含候选、分类索引和依赖 root 的 AVL 节点，不是 V8 堆字节；正文值与 history 节点另计。

| 更新 | unit | get/has | 分类项 | 正文访问 | AVL 节点分配 | validation 均值 ms |
|---|---:|---:|---:|---:|---:|---:|
| 旧 attempt usage | 3 | 16 | 3 | 0 | 20 | 0.0128 |
| request result 原值重存 | 6 | 24 | 3 | 128 | 32 | 0.0424 |
| 已完成 input terminalAt | 4 | 411 | 129 | 258 | 30 | 0.2447 |
| 保留的完整 validator | 全部 | 647 | 全记录枚举 28564 | 所有冻结前缀及当前历史 | — | 1.2928 |

三类更新均不分配消息 history 节点。仅记录版本更新分配 6 个 AVL 节点；一份 Map 复制均值 0.0114 ms，版本更新 0.00025 ms。保留完整 validator 比旧基线少一次无用的 `data.attempts` 枚举，其不变量与错误保持原规则；差分 oracle 使用独立 Map，不读取热分类索引或校验计划。

真实 JSONL 分别打开同一文件，先做一次计划预热，然后顺序写 40 次 attempt 更新：增量平均 0.0476 ms，保留完整 validator 平均 3.0584 ms。两条路径使用同样的新候选容器和真实 FileHandle，因此该比较隔离校验成本；旧 Map 复制成本由上面的独立计数记录。计时包含候选、JSON 编码、Node 追加和发布，不含 fsync，也未模拟主机断电。单次 cold open 为 176.78/160.10 ms；两者都逐行执行完整校验，顺序/JIT/IO 波动不同，不主张冷启动加速。

## 验证证据

`journal-validation.test.ts` 对合法 interactive、完整 workflow 工具/父 checkpoint、compaction 每批执行独立 Map 完整校验与热校验比较；损坏批次比较错误 code/status，并保留旧快照。包含新增旧目标 attempt、孤立 attempt、终结 conversation 的新 call、conversation id/role/count/turn、冻结 payload/result、旧正文、compaction 区间/来源/替代引用与 accepted input 改写。另验证合法派生分组移出/移回、多轮发布后旧 plan 释放、完整写入丢回执仍保留 prior plan，以及 rewind 目标首写对独立完整 validator 重建。

校验失败、make 回调抛错与完整写入丢回执由真实 Journal 验证：未确认候选不发布，旧快照保持原值，新进程从完整行恢复。原 journal/timeline/core/compaction/recovery 回归继续验证部分行、损坏中间行、Promise 序列竞争、rewind CAS/安全点/父子边界、当前授权、取消/期限与迟到 callback。

最终原生测试 **249/249**、`npm run check` 与 strict 校验通过。`npm run test:package` **1/1** 在源码外实际安装 npm pack tarball，执行独立严格类型检查；无默认 MCP 依赖，显式安装后运行受控 MCP、end/facts、重开、rewind/continuation 与原事实读取。共同 HTTP/workflow/timeline runners 由同一次 build 生成，根共享验收与归档由父任务汇总。Python 只读同行审查另发现合法 falsey terminal 在依赖发布时异常，owner 已修复，复核新增 20 项差分测试通过。

本轮没有新增真实 provider、业务 MCP/IAM 或断电联调。冷重建仍完整扫描日志及中间批次；重开后的首次热写会重新建立校验计划，仍需全量约束访问。根与三语言 change 已在共同验收完成后统一归档，结果见根实现矩阵。
