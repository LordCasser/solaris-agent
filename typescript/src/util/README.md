# util：共享叶子函数

util 收不需要知道 session、records、ToolCall 或当前权限的无业务小函数:JSON 值的独立副本、UTF-8 完整字符边界、按调用方期限与取消信号结束的本地等待。

## 架构位置与职责边界

本目录是横切叶子而不是所有权层:调用方提供具体值和预算,这里只返回副本、字节边界或本地等待结果。凡需决定授权、提交、重试、状态归属或恢复资格的逻辑都留在拥有该状态的组件,不以工具函数形式搬入;进入此处的条目应先回答"为什么没有所有者",因此保持最小、增长即警报。

扩展阅读:[arch_example/util/README.md](../../../arch_example/util/README.md);共同合同:[tool-conversations](../../../openspec/specs/tool-conversations/spec.md)。

## 当前能力

F1–F3 实际用到的叶子已实现:
- JSON 值深拷贝、
- JSON 对象形状判断与声明键校验(`onlyKeys`,错误码由调用方提供)、
- 可持久化判据(`canPersist` 与 `persistableReplacer` 共用节点判定,不调用 `toJSON`;对象自身有可调用 `toJSON` 时 `canPersist` 停止下探;装箱 `Number`/`String` 在 replacer 里只转换一次,判定通过后交回该原始值,其余值交回原对象)、
- JSON 值的规范拼写与按值比较(`canonicalJson`/`sameJson`,implementation 指纹与会话显式层判等共用)、
- UUID 引用生成与小写 UUID 形状判断、
- UTC ISO-8601 时间戳(`Date.toISOString`,带 `Z` 后缀;
- 与 Python `+00:00` 形式同属 ISO-8601,不要求逐字节一致)、epoch 毫秒与时点互相换算、按毫秒推算的绝对期限与剩余毫秒/到期判断。
- F8 起时间叶子多了一层**可注入时钟**:`Clock` 接口只有 `now()` 与 `callLater(ms, cb)` 两个方法,`now`/`deadlineAfter`/`millisecondsUntil`/`expired`/`callLater` 全部读同一个已安装时钟,`useClock(clock)` 安装并返回被替换的时钟(测试用可控时钟驱动 loop 的时间点与唤醒;进程内默认时钟是墙钟加 `setTimeout`)。
- 剩余毫秒与到期判断都按 epoch 毫秒差算,不依赖两处独立取时的相等。
- 未实现:有界等待原语(`core/model/attempt.ts` 自行用 `AbortSignal` + 定时器表达,未抽到此处)。
- UTF-8 字节边界仍无共享函数；
- [core/tool/evidence.ts](../core/tool/evidence.ts) 的 `alignStart`/`alignEnd` 在 artifact 分页读取时就地对齐到完整字符。

## 文件

- `json.ts`:
  - `clone` JSON 值深拷贝(非有限数仍按 JSON 往返变成 `null`,不在这里拒绝);
  - `canPersist` 判断一个值能否原样持久化(与 `persistableReplacer` 共用 `judge`:非有限数含装箱 `Number` 的 `ToNumber`、未配对代理项含装箱 `String` 的 `ToString` 与普通对象的可枚举键、`bigint`;不调用 `toJSON`,对象自身有可调用 `toJSON` 时视为可持久化并停止下探;环与读取抛错视为不可持久化;
  - `+∞` 的数组长度不遍历,引擎会抛 `RangeError` 而不是写成 `[]`;分数 `length` 只看到截断后的下标;有限长度不论多长都按引擎的长度走;`undefined`/函数/symbol 按 JSON 省略保留)。
  - 装箱值用 `Number`/`String`/`Boolean.prototype.valueOf` 认出内部槽,再按这一次 `ToNumber`/`ToString` 判断,因此钩子仍返回有限数或良构字符串时与原生一致,不再比较源码或描述符。
  - `canPersist` 只用这次结果回答布尔,不参与写盘。
  - `persistableReplacer` 在 `toJSON` 之后做同一判定:装箱 `Number`/`String` 把通过判定的原始值交回去写,引擎不再转换第二次;
  - 其余值通过则交回原值。
  - 键序、稀疏数组和 `length` 留给引擎;
  - `isJsonObject` 排除 null/数组的对象窄化;
  - `onlyKeys` 拒绝声明中的未知键;
  - `canonicalJson` 一个 JSON 值的规范拼写(排序键、无空白,非有限数拒绝);
  - `sameJson` 按该拼写比较两个 JSON 值,用于 journal 中同一逻辑值的两份独立对象。
  - `Date` 仍是 ISO 字符串,`Map`/`Set` 仍是 `{}`。
- `ids.ts`:`newRef` 生成小写 UUID 记录引用;`isUuid` 判断小写 UUID 字符串。
- `time.ts`:
  - `Clock`/`Timer` 类型与 `clock()`/`useClock()`(可注入时钟);
  - `now()` 返回当前 UTC 时间的 ISO-8601 字符串;
  - `epochMs(iso)`/`isoAt(ms)` 时点与 epoch 毫秒互转;
  - `deadlineAfter(ms)` 给出该毫秒数之后的绝对时刻;
  - `millisecondsUntil(iso)` 返回剩余毫秒数;
  - `expired(iso)` 判断期限是否已到(缺省期限为未到);
  - `callLater(ms, cb)` 在安装的时钟上装上一次性唤醒。

上一级:[TypeScript README](../../README.md)