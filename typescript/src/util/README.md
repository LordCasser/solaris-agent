# `util/` — 共享无状态基础函数

`util/` 存放不依赖任何会话状态、持久化记录或业务策略的横切基础函数：JSON 可持久化校验与深拷贝、规范化 JSON 编码、UUID 生成与校验，以及可注入的时钟抽象。

## 架构位置与职责边界

本模块处于依赖树的最底层叶子位置，被全仓库各模块直接调用：

- **零业务状态**：所有函数均为纯函数（唯一的受控进程级状态是供测试替换虚拟时间的 `useClock` 时钟钩子）。
- **持久化安全守门**：`canPersist` 与 `persistableReplacer` 确保任何写入 `Journal` 或作为工具参数/输出保存的 JavaScript 值不包含 `NaN`、`Infinity`、`BigInt`、循环引用或孤立 UTF-16 代理项（Surrogate）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [json.ts](json.ts) | 提供 `clone`（JSON 深拷贝）、`canPersist` 与 `persistableReplacer`（严格可持久化校验，拦截非有限数、孤立代理项与循环引用）、`isJsonObject`、`onlyKeys`（拒绝未知配置键）、`canonicalJson`（按键名排序的无空白规范化 JSON 序列化，用于计算实现指纹）、`sameJson`（按规范化 JSON 判等），以及面向 v0.15.0 的 UTF-8/JSON 精确计量与净化辅助：`sanitizeUtf8String`、`serializedInnerJsonBytes`、`alignUtf8Down`、`nextUtf8CodepointEnd`、`utf8CodepointPrefix`、`serializedPrefix`、`hasOnlyFiniteNumbers` 与 `parseStrictFiniteJson` |
| [ids.ts](ids.ts) | 提供 `newRef`（生成小写标准 UUID）与 `isUuid`（校验小写 UUID 字符串格式） |
| [time.ts](time.ts) | 定义 `Clock` 与 `Timer` 接口，提供 `clock`/`useClock`（默认使用系统墙钟与 `setTimeout`，测试可注入可控虚拟时钟）、`now`（返回 UTC ISO-8601 时间戳）、`epochMs`/`isoAt`、`deadlineAfter`、`millisecondsUntil`、`expired` 与 `callLater` |
| [async.ts](async.ts) | 提供 `raceWithAbort(promise, signal)` 取消竞争原语（提前中止时附着静默拒绝处理防 `unhandledRejection`，供 L4 执行层与 L5 派生层复用且零反向环依赖） |
