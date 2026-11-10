# D-J04：固定版本内的输入与调用来源

## Why

D-J02 审查发现 `history._accepted()` 优先读共享 turns，新增 input alias 会使旧 View/旧 Records 引用新 key；未固定 head 的摘要还可能悄然改变 requestId/submissionId。另一个同机制路径是 `summary_payload()` 从共享 calls 读取后来的调用或附件。基线 full/hot 都可能接纳，发布后才异常或漂移，cold 结果也不一致。

## What Changes

- 复用 root 内已有 `@turn`/`@call` 定位，同时用于当前 Records 与固定 View；旧快照只读取自身 root。
- 在原 prepare 证明 turn 只属于原 input key，已绑定 input 的 turnId/requestId/submissionId 保持不变；允许 queued 首次赋 turn 及正常状态更新。
- 两种 payload 投影均先解析明确 head，优先本批 candidate version；缺失 head 或原输入不借当前状态补齐。
- 删除不再使用的共享 calls map；调用坐标用 JSON 二元组编码，保留原 tuple 的完整身份，不使用可碰撞的分隔符拼接。

## Impact

没有新增持久记录、来源账本、开关、兼容层或包依赖，公开 SDK/HTTP 与 `0.1.0` 不变。正常公开接纳使用新 UUID turn；内部 alias 无论名称、正文或分支都不能重领原身份。无 head 读取也由相同归属证明保护。D-J03 摘要改写另在其原生 change 内完成，父级统一维护共同证据与归档。
