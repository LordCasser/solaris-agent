# asyncio 快照上的原 attempt 投影

先完成模型身份贯通，再在 `usage.py` 增加纯合并与投影。五个可选字段按数值检查非负安全整数，排除 bool，有限 integral float 规范为 int。省略字段保留；finalFields 作为集合，只能确认本事件有值的字段；已最终值只允许同值重报，最终分项必须依赖对应最终总量。候选完全验证后才经原线程追加发布。

Chat Completions 先验证 choices 数组，再交付 usage；仅 usage object 且 choices=[] 的帧确认该帧实际字段，非空 choices 为临时。cache_write_tokens 映射 cacheWrite，result/DONE 不升级旧临时分项。依据为根已核对的官方协议合同，不新增协议。

`Session.usage()` 在原 storage lock 内捕获完整 `journal.records` root 和 seq；外部授权不持锁。前后均用 owner/read/sources=[]、无 model 的基础授权，期间的新提交不混入捕获值，local close 阻止交付。默认 open_session 只做相同基础预检查；HTTP 复用该公开组合，把身份复查放在 usage 捕获之前，避免最终权限检查后的等待缺口。view/messages/facts 保留各自正文授权。

纯投影一次建立原 requestRef 临时引用表，从整个物理 session 的 attempt 集合计算；包括旧分支和 loop 历史轮。输入按已纳入 turn 或 submission 归属，调查用原公开 ref 和指定输入核对，摘要沿冻结 summaryFor 回到原 owner。父范围不叠加子小计，queued/discarded 未纳入输入为空。无字段值是未知，引用损坏为 503，求和超安全整数为 usage-overflow。

原 full/hot/cold 校验要求所有 request 具备 requestRef/model/owner/purpose，冻结归属与 summaryFor；attempt 引用、最终值及确认单调性也在原记录中验证。`@request` 仅为已有持久 root 的请求 key 引用，热更新不扫描旧正文，不保存独立 scope 或计量账本。统计查询本身不读凭证、正文附件或调用协议，不修尾部、不 resume。

验证涵盖共同数值、四 channel、loop 同名调查、真实阻塞摘要、基本授权与快照竞态、缺字段/引用损坏、半行/完整行丢回执、重复取消和 close。详情及受控范围见 [validation](../../../../docs/validation.md)。
