# solaris-agent 0.1.0 Loop 频道输入投影把事件循环挂死（生产事故报告）

> 归档说明：本报告由下游业务方（solaris-macro / macro-observatory，ori5）于 2026-11-13 提交上游，原文自其 `final-reports/solaris-agent-loop-inputs-projection-wedge-20261113.md` 原样归档。上游已逐条对照本仓库源码核实三层根因（`typescript/src/storage/journal.ts:177-199`、`typescript/src/session/inputs.ts:143-149`、`typescript/src/session/inputList.ts:22-57`），全部成立；ori5 实测（容器 24h 未自愈、CPU ~110%、RSS 1.96GiB、22MB journal mtime 缓慢推进）与报告一致。
>
> **修复裁决与闭环记录（2026-11-13 ~ 2026-11-16）**：采纳解析缓存/索引、loop 兄弟扫描索引化与固定捕获复用方向，**否决将 `listInputs` 游标语义改为增量 feed**（保持 `timeline-branches` 固定 `untilCommit` 合同语义）；投影超时/yield 与 `scheduled-resume` loop 均不并入本修复。三语言先后交付 T1–T5（TS `126ecc2` / `ce5af51` 及后续投影与共享增量快照 `b28aefb`/`543acfc`/`d61118b`、`safePoints` 线性化 `0a480a5`，以及 Python/Rust 镜像）与 T6 持久化派生索引（详见 [11-16 T6 冷开测量](t6-cold-open-probe-results-2026-11-16.md)）。真实 ori5 样本（23,100,312B / 1,525 批 / 53 项）实测：冷开+首整页由修复前 `151,587.7ms` 降至 `133.7ms`，热读由 `139.5–161.1s` 降至 `1.574–2.092ms`，追加再读由 `168,879.0ms` 降至 `51.7ms`；T6 hydrate 落地后冷开 E1 中位进一步由 `140.7ms` 降至 `12.4ms`（2B 由 `270.2ms` 降至 `16.6ms`）。

> 报告日期：2026-11-13（UTC）
> 报告方：solaris-macro 生产服务（基于 vendor/solaris-agent-0.1.0.tgz 的自包含应用）
> 性质：SDK 缺陷 + 语义设计反馈。引用行号均以 `solaris-agent-0.1.0.tgz` 内 `dist/src/` 为准。

## 1. 摘要

生产环境一个 loop 频道（每小时一轮）在部署后运行约 8.5 小时后，Node 进程被 SDK 的输入投影路径**以纯 CPU 同步计算占死事件循环**：每次 `listInputs` 调用的成本随会话 journal 增长呈超线性上升（对全量 JSONL 反复 `JSON.parse`），最终单次调用需要数十分钟到小时级才能返回。该服务的归档同步定时器每 2 秒枚举一次全部 inputs，因此事件循环长期被占住，HTTP 服务（含 `/healthz`）完全无法响应，已持续 15+ 小时未恢复。容器未退出、未 OOM，Docker 的 restart 策略与 healthcheck 都无法自愈。

根因是三层成本相乘，全部位于 SDK：

1. `journal.snapshot()` / `journal.versions()` 每次调用**从 seq=1 全量重解析**整个 JSONL（无解析缓存、无按 id 索引）；
2. loop 频道的 `capture()` 对**每个 input** 遍历**所有兄弟 input** 再逐一调 `versions()`（每投影一个 input = N+1 次全量扫描）；
3. `listInputs` 的游标语义是对"全部历史 input 列表"从位置 0 重投影，业务侧按页枚举时**最老的 inputs 每次枚举都被重算**。

## 2. 现象（生产）

- 容器 `Up (unhealthy)`，健康检查（容器内 `127.0.0.1:3000/healthz`，5s 超时，30s 间隔）连败 1824+ 次；首次连败起点 ≈ **2026-11-12 18:34 UTC**。
- 主进程 `node dist/src/macro/main.js` CPU 恒定 **~100%（1 核）**，RSS 1.94GiB 稳定。
- 5 秒窗口：`/proc/<pid>/io` 计数器**零增量**、容器 NetIO **零增量**；`strace -c -p` 6 秒仅见 `futex(265)/getpid(53)`，**无任何 I/O 系统调用** → 纯内存计算自旋。
- 宿主机 `curl http://<tailscale-ip>:3080/healthz` 8 秒连接超时（事件循环从不 accept）；MCP 端口 3081 同理。
- journal `f16b87f3-….jsonl`（当前 hourly session）偶有追加：最后一笔 2026-11-13 09:08:08 UTC，此后 47 分钟无进展 → 当前这一次枚举已运行 ≥47 分钟。

## 3. 环境

- Node v24.22.2（官方镜像，容器内），linux/arm64，Docker Compose 单副本。
- solaris-agent：本地 tarball `solaris-agent-0.1.0.tgz`（md5 `25d22e9f…`）。
- 业务形态：两个 loop 频道 `macro-hourly`（intervalMs=1h）/ `macro-daily`（1d），`timeoutMs:55min`；轮内一个 `investigate` 会话，工具含 `macro_snapshot` 与 artifact 分页读取（`read_artifact`，7000 字节/段）。
- 触发期变更：`limits` 中 `maxModelCalls/maxToolCalls` 从 **6 → 1000**（SDK 中 limits 为可选项，`definitions/configOptions.js:34-48`，无最小值约束）。

## 4. 时间线（UTC，2026-11-12）

| 时间 | 事件 |
| --- | --- |
| 06:35–10:00 | 调整 `channels.ts`：模型指令加入 artifact 分页读取说明；`maxModelCalls/maxToolCalls` 6→1000；数据卷备份后重建部署 |
| 10:00:28 | 新容器启动（新 fingerprint → 新 session id） |
| 10:01:33 | 新 session 第一份 daily 报告成功产出（服务可用） |
| 13:01 | 归档 SQLite 最后一次写入（`/healthz` 不查库，此后仍能短暂通过） |
| ~18:34 | 健康检查开始全部超时（连败序列起点），事件循环被长任务占住 |
| 11-13 09:08 | journal 最后一次追加；此后至报告时点无进展 |

## 5. 诊断证据

### 5.1 V8 inspector 抓栈（SIGUSR1 激活 inspector，`Debugger.pause`，三次采样完全一致）

```
processTimers (Node timers)
 → sync            // 业务 2s 定时器（service.ts setInterval(sync, 2000)）
 → syncSession → inputsOf → session.listInputs(...)        // 全量分页枚举
   → prepareInput                                          // session/inputs.js:43
     ├─ capture                                            // session/inputs.js:86
     │   ├─ journal.versions('input:<id>', {untilSeq})     // storage/journal.js:193
     │   ├─ for (id of physical.keys()) if input: journal.versions(id)[0]   // inputs.js:137-147（loop 分支）
     │   └─ path → journal.snapshot({seqs, untilSeq})      // session/facts.js:131, journal.js:180
     └─ inputProducers → captureFactScope → origin → path  // session/facts.js:90/154/131
```

（部署产物为 bundle，栈行号为 vm 相对值；函数名与上述 SDK 源码一一对应。）

### 5.2 关键实现（SDK 源码）

**`storage/journal.js:180` `snapshot()` 与 `:193` `versions()` —— 全量重解析，无缓存：**

```js
snapshot(options = {}) {
    const snapshot = new Map();
    const untilSeq = options.untilSeq ?? this.seq;
    for (let seq = 1; seq <= this.seq && seq <= untilSeq; seq += 1) {
        const row = JSON.parse(this.batches[seq - 1]);   // ← 每次调用从 1 开始解析全部批次
        for (const change of row.changes) snapshot.set(change.id, change.value);
    }
    return snapshot;
}
versions(identifier, options = {}) {
    ...
    for (let seq = 1; seq <= this.seq && seq <= untilSeq; seq += 1) {
        const row = JSON.parse(this.batches[seq - 1]);   // ← 为了找 1 个 id 的版本，解析全部批次
        for (const change of row.changes) if (change.id === identifier) versions.push(...);
    }
}
```

**`session/inputs.js:137-147` `capture()` 的 loop 分支 —— 每投影一个 input，全量扫 N 次兄弟 input：**

```js
if (kind === 'loop') {
    for (const id of physical.keys()) {
        if (!id.startsWith('input:') || id === `input:${requestId}`) continue;
        const next = session.journal.versions(id, { untilSeq: commitSeq })[0];  // ← N-1 次 O(S) 扫描
        ...
    }
}
```

**`session/inputList.js:17,30-37` `listInputs` —— 页面投影从 0 号位置开始，老 input 永远被重投影：**

```js
const current = session.journal.snapshot({ untilSeq: physicalSeq });   // 一次 O(S)
...
const requestIds = [...fixed.keys()].filter(id => id.startsWith('input:'));  // ← 全部历史 input
for (const requestId of requestIds.slice(position, position + query.limit)) {
    const prepared = prepareInput(session, fixed, upper, requestId, runtime, material);  // ← 每项 O((N+3)·S)
    ...
}
```

### 5.3 成本模型（与生产数据吻合）

记 B = journal 批次数，S = journal 总字节，N = 会话内已接纳的 input 数：

- 单个 input 的投影 `prepareInput` ≈ **(N + 3) × O(S)**（1 次 versions(input) + N-1 次兄弟 versions + 2 次 path/snapshot）；
- `listInputs` 完整枚举 ≈ **N × (N + 3) × O(S)** ≈ **O(N²·S)**；
- 生产实测：B=1351 批次 / S=22MB（23 小时每小时频道）；N≈26（每小时一轮 + 纠偏轮）；
  → 单次完整枚举 ≈ 26 × 29 × 22MB ≈ **16–20GB 的 JSON.parse**，全部同步在主线程执行；
- 业务侧每 2 秒调用一次（两个 session），此后每过一小时 N+1、B+~60 → 成本随时间近似 O(t³) 增长；
- 10:00 部署后约 8.5 小时，单次枚举耗时越过"2 秒定时器"阈值并持续恶化，最终单次 ≥ 数十分钟至小时级 → 事件循环事实性死亡。

对照组：同一会话早间部署（`maxModelCalls=6`）8 小时仅 ~130 批次 / 2.2MB；limits 放大后同类时长产生 **1351 批次 / 22MB（约 10 倍）**——limits 是放大器，不是根因。

### 5.4 佐证

- 业务归档库很小且健康：reports 70 行 / snapshots 317 行 / 38MB —— 膨胀全部在 SDK session journal；
- 进程未退出（restart 策略无从触发）、未 OOM（1.94/7.74GiB）、healthcheck 失败不会重启容器 → 无任何自愈路径。

## 6. 复现建议

1. 定义一个 loop 频道（intervalMs=1h），limits 给 `maxModelCalls/maxToolCalls` 较大值，让每轮工具调用产生几十到几百条记录（含 artifact 分页读取）；
2. 宿主程序用 `setInterval(2s)` 对 session 做全量 `listInputs` 分页枚举；
3. 运行 ≥8 小时（或手工制造 ~1000+ 批次的 journal），观察 `listInputs` 单次耗时从 ms 级增长到分钟级以上，期间事件循环阻塞、HTTP 不响应。

加速复现：离线向 session journal 追加批次（保持 input 数 + 批次数同步增长），直接测量 `session.listInputs()` 耗时随 N、B 的曲线，应呈现 O(N²·B)。

## 7. 设计层面的反馈（与修复同样重要）

生产端的目标架构原则：

1. **历史按需读取**：历史不应在每次枚举/投影时整体重建。SDK 已有分页原语（`factScope` cursor/limit≤100/maxBytes≤64KiB、`read_artifact` offset 分页），但 `listInputs` 的投影路径与之矛盾——它无条件对每个 input 做全量投影。
2. **Loop 应是"定时 resume 同一 session + 同一 conversation"**：`definitions/loopChannel.js:15` 明确 "Rounds share nothing but the input: each one owns its submission, its checkpoint and its conversation tree"。每轮全新 conversation 迫使每轮通过工具重建全部上下文（正是记录爆炸的来源），也使"轮次延续上下文"这一自然语义无法表达。期望：轮次作为同一 conversation 的定时续跑（新 turn），上下文留在 conversation 内、按需分页读取。
3. **limits 不应承担正确性职责**：在 1+2 成立的前提下，`maxModelCalls/maxToolCalls` 只是可选保险（SDK 本已如此定义），不应需要业务为了"让模型读完该读的东西"把它们调到 1000。

## 8. 给上游的修复建议（按优先级）

1. **journal 解析缓存/物化索引**（收益最大、风险最小）：批次一旦追加即不可变——按 seq 缓存 `JSON.parse` 结果；维护 `id → [(seq, value)]` 索引，使 `versions()` O(k)、`snapshot()` 增量化（仅解析 delta 或复用快照 + delta）。
2. **input 投影按 commitSeq 记忆化**：input 一旦到达终态，其视图不可变；`prepareInput` 应对 `(inputId, commitSeq)` 记忆化，`listInputs` 仅投影新增/变更项（游标语义改为"自上次游标以来的增量"）。
3. **移除/索引 `capture()` loop 分支的全兄弟扫描**（`inputs.js:137-147`）：`nextBirth` 的计算需要的是"下一个 input 的出生 seq"，应走索引而不是 N 次全量扫描。
4. **主线程保护**：超时预算让位（投影分片 yield）、或重型投影移出主循环；明确文档化每个公开 API 的复杂度界。
5. **Loop 语义增强**（对应第 7 节第 2 条）：提供 scheduled-resume 模式，轮次在同一 conversation 上续跑。

## 9. 生产端临时规避（非修复）

- 回滚 `channels.ts` 的 limits 至 6/6（limits 放大只是触发器，回滚后仍会随时间再次逼近阈值，治标）；
- 重新部署会因 `implementationHash` 变化生成新 session id（新 journal），但**启动导入路径会对旧胖 session 再次全量枚举**（`service.ts` 启动时对每个历史 session `syncSession`），存在同样的挂死风险——需先把旧 session journal 移出 `runtime/`（业务数据已在 observatory.sqlite，安全）；
- 观测手段（供复现验证）：SIGUSR1 + inspector `Debugger.pause` 抓栈；`/proc/<pid>/io` 与 `docker stats` NetIO 零增量即可判定"纯 CPU 自旋"。

## 附：原始证据

- 抓栈脚本（容器内 node 24 原生 WebSocket + V8 inspector）：连接 `http://127.0.0.1:9229/json/list` → `Debugger.enable` → `Debugger.pause` → 采集 `Debugger.paused.callFrames`。
- 三次采样栈帧（节选）：`versions @ … → capture → prepareInput → listInputs → inputsOf → syncSession → sync → listOnTimeout → processTimers`；`snapshot → path → origin → captureFactScope → inputProducers → prepareInput → listInputs → …`。
- 健康检查定义：`{"Test":["CMD-SHELL","node -e \"fetch('http://127.0.0.1:3000/healthz')…\""],"Interval":30000000000,"Timeout":5000000000}`。
