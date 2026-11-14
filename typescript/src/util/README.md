# util：共享叶子函数

util 收不需要知道 session、records、ToolCall 或当前权限的无业务小函数:JSON 值的独立副本、UTF-8 完整字符边界、按调用方期限与取消信号结束的本地等待。

## 架构位置与职责边界

本目录是横切叶子而不是所有权层:调用方提供具体值和预算,这里只返回副本、字节边界或本地等待结果。凡需决定授权、提交、重试、状态归属或恢复资格的逻辑都留在拥有该状态的组件,不以工具函数形式搬入;进入此处的条目应先回答"为什么没有所有者",因此保持最小、增长即警报。

扩展阅读:[arch_example/util/README.md](../../../arch_example/util/README.md);共同合同:[tool-conversations](../../../openspec/specs/tool-conversations/spec.md)。

## 当前能力

F1–F3 实际用到的叶子已实现:JSON 值深拷贝、JSON 对象形状判断与声明键校验(`onlyKeys`,错误码由调用方提供)、可持久化判据(`canPersist` 递归走原始树,不调用 `toJSON`;`persistableReplacer` 在 `JSON.stringify` 调用 `toJSON` 之后用这一次引擎转换的文本决定是否拒绝,并通过交回原始槽值让引擎不再拆箱)、JSON 值的规范拼写与按值比较(`canonicalJson`/`sameJson`,implementation 指纹与会话显式层判等共用)、UUID 引用生成与小写 UUID 形状判断、UTC ISO-8601 时间戳(`Date.toISOString`,带 `Z` 后缀;与 Python `+00:00` 形式同属 ISO-8601,不要求逐字节一致)、epoch 毫秒与时点互相换算、按毫秒推算的绝对期限与剩余毫秒/到期判断。F8 起时间叶子多了一层**可注入时钟**:`Clock` 接口只有 `now()` 与 `callLater(ms, cb)` 两个方法,`now`/`deadlineAfter`/`millisecondsUntil`/`expired`/`callLater` 全部读同一个已安装时钟,`useClock(clock)` 安装并返回被替换的时钟(测试用可控时钟驱动 loop 的时间点与唤醒;进程内默认时钟是墙钟加 `setTimeout`)。剩余毫秒与到期判断都按 epoch 毫秒差算,不依赖两处独立取时的相等。未实现:有界等待原语(`core/model/attempt.ts` 自行用 `AbortSignal` + 定时器表达,未抽到此处)。UTF-8 字节边界仍无共享函数；[core/tool/evidence.ts](../core/tool/evidence.ts) 的 `alignStart`/`alignEnd` 在 artifact 分页读取时就地对齐到完整字符。

## 文件

- `json.ts`:`clone` JSON 值深拷贝(非有限数仍按 JSON 往返变成 `null`,不在这里拒绝);`canPersist` 判断一个值能否原样持久化(递归检查数组、对象和键,不调用 `toJSON`;数组长度与转换共用同一次截断,分数 `length` 不检查被截掉的下标;拒绝非有限数、装箱 `Number`、孤立 surrogate、装箱 `String`、`bigint` 与环;`undefined`/函数/symbol 按 JSON 省略保留;读取或枚举时陷阱抛错视为拒绝)。装箱值靠加载时捕获的 `Number`/`String`/`Boolean.prototype.valueOf` 读内部槽(`Reflect.apply`,不走可替换的 `.call`),不用 `instanceof`(跨 realm 会漏)也不用 `Object.prototype.toString`(`Symbol.toStringTag` 可伪造)。装箱 `Number`/`String` 由这一次真实 `JSON.stringify` 的文本决定:内部槽必须已是有限数或良构字符串,且引擎拼出的文本与该槽一致;自有 `valueOf`/`toString`/`Symbol.toPrimitive` 仍拒绝。原型 Proxy 的 `get` 若把数字写成 `null` 或把字符串写成孤立 surrogate,文本对不上即拒绝,不再用描述符或源码比对去猜。装箱 `Boolean` 仍是叶子:序列化读的是 `[[BooleanData]]`。`persistableReplacer` 在 `toJSON` 之后用同一规则,把这次读到的纯 JSON 交回引擎(装箱值交回槽的原始值,容器交回刚读到的属性,已经执行过的可调用 `toJSON` 不留在副本上,否则引擎遍历副本时会再调一次),引擎不再拆箱或重读宿主对象;`isJsonObject` 排除 null/数组的对象窄化;`onlyKeys` 拒绝声明中的未知键;`canonicalJson` 一个 JSON 值的规范拼写(排序键、无空白,非有限数拒绝);`sameJson` 按该拼写比较两个 JSON 值,用于 journal 中同一逻辑值的两份独立对象。`Date` 仍是 ISO 字符串,`Map`/`Set` 仍是 `{}`。
- `ids.ts`:`newRef` 生成小写 UUID 记录引用;`isUuid` 判断小写 UUID 字符串。
- `time.ts`:`Clock`/`Timer` 类型与 `clock()`/`useClock()`(可注入时钟);`now()` 返回当前 UTC 时间的 ISO-8601 字符串;`epochMs(iso)`/`isoAt(ms)` 时点与 epoch 毫秒互转;`deadlineAfter(ms)` 给出该毫秒数之后的绝对时刻;`millisecondsUntil(iso)` 返回剩余毫秒数;`expired(iso)` 判断期限是否已到(缺省期限为未到);`callLater(ms, cb)` 在安装的时钟上装上一次性唤醒。

上一级:[TypeScript README](../../README.md)