# Solaris Agent for Go

[English](README.md) | 简体中文

`github.com/LordCasser/solaris-agent/go/v2`（根包 `package solarisagent`，`v2.0.1`，要求 Go `>= 1.24.0`）是 **Solaris Agent** 运行时底座的 **Go 原生进程内 SDK**。运行时直接建立在 Go 标准并发原语之上（`context.Context`、`sync.Mutex` 短锁、`sync.WaitGroup` 确定性回收），全库零 `unsafe`，核心模块仅保留四个必要依赖（`github.com/google/uuid`、`golang.org/x/sys`、`github.com/santhosh-tekuri/jsonschema/v6`、`gopkg.in/yaml.v3`）。

可选的 stdio MCP 工具源能力拆在独立子模块 `github.com/LordCasser/solaris-agent/go/mcp/v2`（`package solarismcp`，基于官方 `github.com/modelcontextprotocol/go-sdk`）中。不接入 MCP 的业务方只依赖主模块即可，不会引入任何 MCP 依赖。

宿主通过 `package solarisagent` 声明模型目录、领域工具、`Agent Skills` 和 `Profile` 策略，按需装配单次结构化 Worker、多轮交互助手、自主编码终端、确定性多阶段流水线、多专家蜂群、事件驱动守护或人机协同审批 Agent；SDK 不捆绑 HTTP 服务器或业务 IAM。整体架构图与适用场景见 [根 README](../README.zh-CN.md)，逐层用法见 [内核参考手册](../docs/manual/README.md)，跨语言共同合同见 [根 OpenSpec](../openspec/README.md)，Go 原生实现约束见 [go/openspec/specs/native-runtime/spec.md](openspec/specs/native-runtime/spec.md)。

---

## 安装、运行环境与本地验证

```sh
go get github.com/LordCasser/solaris-agent/go/v2@v2.0.1
# 可选独立 stdio MCP 子模块：
go get github.com/LordCasser/solaris-agent/go/mcp/v2@v2.0.1
```

- **Go 工具链**：要求 `>= 1.24.0`（用于泛型三态 `Override[T]` 的 `json:",omitzero"`、`iter.Seq2` 事件流以及 `testing.T.Context`）。
- **核心模块隔离**：校验核心模块时显式带上 `GOWORK=off GOTOOLCHAIN=local`，防止工具链读取 `go/go.work` 引入 `go/mcp` 或自动拉取其他版本的 Go。
- **可选 MCP 子模块**：`github.com/LordCasser/solaris-agent/go/mcp/v2` 仅导入公开 `package solarisagent`、官方 `github.com/modelcontextprotocol/go-sdk` 和标准库，不触碰任何 `go/internal/...`。传入未绑定 `Connection` 且未配置 `Connector` 的 `MCPToolSource` 时，`CreateAgentServer` 直接返回 `400 unsupported-capability { capability: "mcp" }`。

```sh
cd go

# 核心模块静态检查与竞态检测全量测试（GOWORK=off 证明零 MCP 依赖）
GOWORK=off GOTOOLCHAIN=local go vet ./...
GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...

# 可选 stdio MCP 子模块校验（经由 go/go.work）
GOTOOLCHAIN=local go vet ./mcp/...
GOTOOLCHAIN=local go test -race -count=1 ./mcp/...

# 跨平台编译检查（验证 Linux 与 Windows 排他文件锁后端）
GOWORK=off GOTOOLCHAIN=local GOOS=linux GOARCH=amd64 go build ./...
GOWORK=off GOTOOLCHAIN=local GOOS=windows GOARCH=amd64 go build ./...

# 源码外独立消费模块校验（核心依赖隔离 + 6 项编译期负向冻结 + 可选 MCP）
python3 scripts/check-package.py --mcp
```

- `go test -race -count=1 ./...`：在竞态检测下运行全部核心包测试，覆盖 `internal/dag_test.go`（AST 六层无环 DAG 与 L1 零 I/O 守卫）、`export_audit_test.go`（`go/types` 公开导出面审计）、`protocols_e2e_test.go`（本地 `httptest` 三协议实网往返）、`adversarial_e2e_test.go`（Pre-1.0 黄金验收 G1-G3 与 P1-P3）、`v1_2_0_watch_decoupling_test.go`（`session-service@1.2.0` `WatchStream` 事件解耦、两级有界配置与因果屏障 `delta` 无损合并）、`v1_4_0_unified_model_error_handling_test.go`（SSE `provider_protocol_error` 分类、`UpstreamRawError` 零屏障直传与 `AgentServerOptions.ModelErrorPolicy` 统一错误策略及硬天花板测试）、`v1_5_0_cancelled_turn_partial_output_test.go`（有界展示专用 `TurnRecord.partialOutput`）、`v2_0_0_recall_spine_and_pagination_test.go`（Schema v8、`implementationHash` v8、XML 转义 `<compacted_context>` + 净节省封顶 `<unit_spine>`、Layer 4a `<recall_context>`、64 位纯整数 BM25F 黄金向量、`rc1.` 水位游标、Range + Rung 4 60 并发保底阀及统一 UTF-8 `MessageSlice`）以及 `sigkill_recovery_test.go`（真实子进程 `SIGKILL` 恢复与多进程 `lockScope: "session"` 并发测试）。
- `scripts/check-package.py --mcp`：在仓库目录外的临时模块中以 `GOWORK=off` 执行消费验证，确认公开入口端到端可用、核心 `go list -m all` 不含 `modelcontextprotocol/go-sdk`、`go/README.md` 与 `go/README.zh-CN.md` 中全部 Quickstart 代码块通过 `go vet` 与 `go build`、7 项编译期负向封装校验生效（包含 Go 编译器拒绝导入 `go/internal/...` 与已移除的 `ModelErrorPurposeRecall`），并在 `--mcp` 模式下跑通独立模块的 stdio MCP 往返。

---

## 快速上手

```go
package main

import (
	"context"
	"log"
	"os"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

func main() {
	ctx := context.Background()

	lookupStatus, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "lookup_status",
		Description: "查询目标服务健康状态",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"service": map[string]any{"type": "string"},
			},
			"required": []any{"service"},
		},
		Execute: func(_ context.Context, args any, _ solarisagent.ToolContext) (any, error) {
			m, _ := args.(map[string]any)
			return map[string]any{"service": m["service"], "healthy": true}, nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	opsProfile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "ops-assistant",
		Instructions: "先核实服务状态，再给出简明结论。",
		Models: solarisagent.ProfileModelsOptions{
			Default: "openai/gpt-4o",
			Allowed: []string{"openai/gpt-4o"},
		},
		Tools:      []string{"lookup_status"},
		Retention:  solarisagent.RetentionPersistent,
		Completion: solarisagent.CompletionPolicy{Mode: solarisagent.CompletionModeOpen},
	})
	if err != nil {
		log.Fatal(err)
	}

	server, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir: "./data/solaris",
		Providers: []map[string]any{{
			"id":      "openai",
			"type":    "chat-completions",
			"baseUrl": "https://api.openai.com/v1",
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "OPENAI_API_KEY"},
			"models": []any{
				map[string]any{
					"id":              "gpt-4o",
					"contextTokens":   128_000,
					"maxOutputTokens": 16_384,
				},
			},
		}},
		Profiles:        []*solarisagent.ProfileDefinition{opsProfile},
		RegisteredTools: []*solarisagent.ToolDefinition{lookupStatus},
		ResolveCredential: func(_ context.Context, ref string) (string, error) {
			return os.Getenv(ref), nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = server.Close(context.Background()) }()

	session, err := server.CreateSession(ctx, solarisagent.CreateSessionOptions{
		ProfileID: "ops-assistant",
	})
	if err != nil {
		log.Fatal(err)
	}
	// Close 只释放进程内句柄，持久化会话可随时通过 OpenSession 重开。
	defer func() { _ = session.Close(context.Background()) }()

	mainConv, err := session.Conversations().Get("main")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := mainConv.Submit(ctx, "检查支付网关当前健康状态"); err != nil {
		log.Fatal(err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := session.WhenIdle(waitCtx); err != nil {
		log.Fatal(err)
	}
}
```

---

## 核心能力（`2.0.0`）

- **四动词生命周期与统一五动词句柄**：`Close(ctx)` 仅存在于资源句柄（`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`、`WatchStream`、`InteractionSubscription`），`ConversationHandle` 与 `ConversationRegistry` 不提供 `Close()`。`Cancel(ctx)` 停止在途工作并保留 `persistent` 对话开放；`Terminate(ctx)`（`Conversations().Terminate(id)`、`conv.Terminate(ctx)` 及内置 `conversation_terminate`）经可恢复的 `<= 512 KiB` 分批提交与 `subtree-close:<targetId>` 屏障终结当前分支非根子树（根对话受 `409 cannot-close-root` 保护）并释放 `maxOpenChildren` 槽位；`DeleteSession(ctx, id)` 删除静止会话存储。`ConversationHandle` 统一暴露 `Submit`/`SubmitParts`、`Steer`/`SteerMessage`、`Interrupt`、`Directive`、`Cancel`，配套基于泛型三态 `Override[T]` 的 `Configure(ctx, patch)`、前台缺省 `Session.Resume(ctx, id)`、单锁原子 `Session.ResumeAll(ctx)`、`PostToInbox` 与零轮询单对话 `WhenIdle(ctx)`。
- **三协议流式引擎、有界上游诊断、原始错误直传与统一模型错误策略**：内置 `chat-completions`、无状态 `openai-responses`（`store: false`）与 `anthropic-messages`（四断点缓存、同源签名隔离与 `last_pure_user_idx`），支持单 Provider 按模型覆写传输（`ResolveEffectiveProvider`）、可选 HTTP(S) 代理（`NewDefaultProtocolWithProxy`）、`Profile.Limits.ModelRetry`、封闭 16 枚举 `InvalidStreamReasons`、`model-catalog@1.1.0` 上下文溢出分类对齐（`genericOverflowErrorTypes` 含 `invalid_request`）、SSE 结构化 `provider_protocol_error` 精确归类为可重试 `transport`（`source: "sse-error-token"`）、三路径有界未脱敏上游错误诊断（`MaxUpstreamMessageBytes = 4096` UTF-8 字节，HTTP 407 保持零详情快速返回）、正交内存直传 `UpstreamRawError`（`ModelError.Raw`：`<= 64 KiB` 原始正文、`<= 256 B` 头字段、完整未裁剪 `JSON`、脱敏 `://***@` 的 `<= 4096 B` `Cause`；HTTP 407 仅含 `HTTPStatus: 407`）及协议感知 `EstimateInputTokens`。`AgentServerOptions.ModelErrorPolicy`（`DefaultModelErrorPolicy` / `CustomModelErrorPolicy`）提供纯运行态、严格锁外执行、带 `defer recover()` 与 fail-closed（`400 invalid-model-error-policy`）隔离的统一裁决钩子，覆盖全部 4 种采样用途（`turn`/`sideband`/`probe`/`compaction`）并严守不可绕过硬边界（`maxAttempts`/`retryOnMidStream`/`maxTurnModelCalls`/`turnDurationMs`/单次 `compact_and_retry`），不进入 `implementationHash` v8。`AgentServer.ModelDefaults()` 返回 O(1) 按代次缓存的无密钥只读快照（含 `fallbackEffort`）；`BindingFallbackPolicy` 支持 `Fallback`、`Strict` 和同步 `Custom` 回调，并在短锁内防护回调 panic 与重入更新（`409 reentrant-surface-update`）；`AgentServer.Profiles()` 返回深拷贝隔离副本（关服后返回 `503 server-closed`）；`AgentServer.UpdateSurface(ctx, patch)` 原子热收窄当前能力面。
- **Schema v8 持久化、投影期 `<unit_spine>` 与纯本地三模态 `recall_context`**：采用追加式 `SessionSchemaVersion = 8`、侧车密集索引 `IndexVersion = 10`（`journal-v10`，`index/manifest.json` 保留最近 2 代）与 `ImplementationDescriptorVersion = 8`（`implementationHash` v8，`delegation.maxOpenChildren`，`Profile.Context.Recall` 不进入 `implementationHash` v8 而计入 `CanonicalSurfaceDescriptor`）。统一 Schema v8 `CompactionViewRecord`（`kind`/`summaryId`/`startUnitId`/`endUnitId`、叶级 `unitRanges` 与多代 `summaryRanges`）在投影期渲染 XML 转义 `<compacted_context>` 锚点及按净节省 30% 比例封顶的 `<unit_spine>`（`Profile.Context.Recall.SpineMaxBytes`，默认 `2_048`，范围 `[0, 8_192]`），并同源注入 Layer 4a `<recall_context>` 指引。内置 `recall_context` 为 100% 纯本地零 LLM 调用终态自封顶原语（`Profile.Context.Recall.MaxPageBytes`，默认 `16_384`，范围 `[2_048, 65_536]`，`continuation == nil`），支持平铺三模态：零正则纯码点分词 + 64 位纯整数 BM25F **Search**（抗后台压缩的 `rc1.` 水位游标）、**Range**（`in_active_context` 活单元桩 + `compact`/`full` + 含 Rung 4 超宽保底阀的 4 级阶梯）与统一 UTF-8 **MessageSlice**（透明验签水合 `p1.` 与外置 `callId` `rawArguments`）。排他文件锁经 `golang.org/x/sys` 直接调用 OS 原语（Unix `unix.Flock` + `O_CLOEXEC` + 过期 inode 重试；Windows `windows.LockFileEx`），支持 `volume` 与 `session` 双粒度，并涵盖 12 类原生 `role: "event"`、`SidebandCommit.RecordEvent`、8 个内置协作工具、`delegation:<callRef>` 等待、五车道 `ToolScheduler`、`//go:embed` 提示词、`SkillLoader`、持久化 HITL `InteractionChannel`、解耦 18 事件族 / 19 判别值 `WatchStream`（`session-service@1.2.0`）、`usage-statistics@1.0.0` 及无锁 `InspectSession`。

---

## 延迟工具发现与选择

在 `tool-conversations@1.3.0`（[提案](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/proposal.md)）中，`toolPool.discovery: "auto"` 在首轮模型请求中展示当前对话允许检索的延迟工具目录（单条描述折叠换行并截断至 256 UTF-8 字节），总目录超过 6,144 UTF-8 字节时改为有界的分组计数摘要。`"always"` 模式使用固定指引，工具池变化时沿用同一前缀。

`search_tools` 使用兼容主流 LLM Provider 的平铺对象参数 Schema：`search_tools({query, group?, limit?})` 先全量排序再分页，回执包含 `totalMatched`；仅区分大小写的规范全名或唯一的 MCP 短名可自动准入单个工具；`search_tools({names})` 按调用方顺序批量选择规范名称并去重，任一名称不可用时整批失败。下一次请求按 Journal 物理准入顺序挂载工具 Schema。原先依赖模糊查询激活工具的脚本应改用 `names`。`search_skills` 复用同一排序规则，正文仍由 `load_skill({id})` 返回。

---

## 不透明句柄边界与公开导出

根包 `package solarisagent` 将全部 **11 个有状态运行时句柄**封装为独立不透明结构体，仅持有未导出的私有指针，底层日志、表面快照、锁句柄与内部协调方法不会泄漏到公共边界：

`AgentServer` · `Session` · `ConversationRegistry` · `ConversationHandle` · `SessionInspector` · `SkillLoader` · `InteractionChannel` · `InteractionSubscription` · `WatchStream` · `SidebandCommit` · `DefaultProtocol`

- **零遗留别名**：不导出 `PostEvent`、`PostEventOptions`、`ConversationHandle.Close`、`ConversationRegistry.Close`、`ConversationHandle.FollowUp`、`MaxActiveChildren`、`OverrideInherit`、`WakeMode`、`CloseConversation`、`Journal`、`ModelErrorPurposeRecall`、`RecallSynthesis` 或 `RecallRequestRef`。
- **`go/types` 自动化导出审计**：[export_audit_test.go](export_audit_test.go) 使用标准库 `go/types` 对根包执行类型检查并递归遍历全部公开符号，确认 11 个不透明句柄完整、零遗留别名且无受禁内部类型可达。

---

## 六层无环源码架构（`go/internal/`）

全部内部实现位于 [internal/](internal/README.md)，由 Go 编译器阻止外部模块直接导入。[internal/dag_test.go](internal/dag_test.go) 在每次 `go test` 时通过 `go/parser` 解析全部源码 AST，守卫零向上依赖、零循环依赖、L1 零 I/O、L3 零 `storage`/`llm` 依赖以及 `go/mcp` 和 `go/examples` 零 `internal/` 导入：

| 层级 | 包目录 | 核心职责 |
| --- | --- | --- |
| **L0** | [internal/errors/](internal/errors/README.md)、[internal/util/](internal/util/README.md) | `*ServiceError`、`*ModelError`、`UpstreamRawError`、有界诊断白名单（`PublicDiagnostics`）、规范 JSON、安全整数解码与可注入 `Clock`。 |
| **L1** | [internal/definitions/](internal/definitions/README.md)、[internal/records/](internal/records/README.md) | 纯声明式契约（`Override[T]`、`Profile`、`RecallConfig`、`Provider`、`Tool`、`MCP`、`Skill`）与 Schema v8 正交记录及 `usage-statistics@1.0.0` 聚合（零 I/O）。 |
| **L2** | [internal/storage/](internal/storage/README.md)、[internal/llm/](internal/llm/README.md) | 声明式布局、跨平台 `flock`/`LockFileEx` 双粒度锁、Schema v8 `Journal`、可重建 v10 侧车索引与 `fork`；解耦式 `projection -> wire -> {chat, responses, anthropic} -> estimate -> llm`。 |
| **L3** | [internal/surface/](internal/surface/README.md) | 不可变 `HostSurfaceSnapshot`、`ModelDefaults()`、`BindingFallbackPolicy`、`SkillLoader`、`ToolPool` 与 `implementationHash` v8（零 `storage`/`llm` 导入）。 |
| **L4** | [internal/runtime/](internal/runtime/README.md)（含 `errorpolicy`、`prompts`、`scheduler`、`taskboard`、`tools`、`host`、`context`、`interaction`、`sideband`、`collaboration`、`execution`） | 统一 `ModelErrorPolicy` 裁决器、编译期内嵌提示词、五车道工具调度、`TaskBoard`、`jsonschema/v6` 工具校验、L4 输入校准与闭合单元压缩、持久化 HITL 通道、旁路采样、8 个内置协作工具、11 相位 `ReActLoop` 与两阶段恢复。 |
| **L5** | [internal/observation/](internal/observation/README.md) -> [internal/session/](internal/session/README.md) -> [internal/server/](internal/server/README.md) | 只读轨迹/用量查询与 18 事件族 `WatchStream`；私有日志会话控制面与 5 动词句柄；`AgentServer` 生命周期、singleflight `Close` 与原子 `UpdateSurface`。 |

---

## 子目录索引与根包文件说明

### 子目录

- [internal/](internal/README.md)：Go 编译器强制封装的六层无环内部实现与 AST DAG 守卫。
- [mcp/](mcp/README.md)：独立可选 stdio MCP 客户端子模块（`github.com/LordCasser/solaris-agent/go/mcp/v2`，`package solarismcp`）。
- [examples/](examples/README.md)：基于标准库 `net/http` 的最小 HTTP/SSE 参考服务端（零 `internal/` 导入，不属 SDK 契约）。
- [scripts/](scripts/README.md)：源码目录外独立 Go 消费模块校验脚本（[scripts/check-package.py](scripts/check-package.py)）。
- [openspec/](openspec/README.md)：Go 原生运行时实现规格与约束（[native-runtime/spec.md](openspec/specs/native-runtime/spec.md)）。

### 根包文件

| 文件 | 功能说明 |
| --- | --- |
| [doc.go](doc.go) | `package solarisagent` 包级文档，概述五层运行时能力、11 个不透明句柄与可选 `go/mcp` 边界。 |
| [errors.go](errors.go) | `*ServiceError`、`*ModelError`、`UpstreamRawError`、冻结模型错误码、有界诊断白名单（`PublicDiagnostics`、`MaxUpstreamMessageBytes`、`MaxRawErrorBodyBytes`/`HeaderBytes`/`CauseBytes`）及错误辅助函数。 |
| [definitions.go](definitions.go) | `SessionSchemaVersion = 8`、冻结常量表（含召回页/目录常量 `DefaultRecallMaxPageBytes`/`MinRecallMaxPageBytes`/`MaxRecallMaxPageBytes`/`DefaultRecallSpineMaxBytes`/`MaxRecallSpineMaxBytes`、`WatchStream` 有界队列常量与 19 判别值、`MaxPartialOutputTextBytes`/`MaxPartialOutputReasoningBytes`/`MaxPartialOutputBlocks`、4 用途 `ModelErrorPurpose`/`ModelErrorPolicy`/`ModelErrorAction`/`ModelProtocol` 枚举）、11 项工具输出限幅常量与解析函数、泛型三态 `Override[T]`、声明工厂（`DefineProfile`、`DefineTool`、`DefineMCPTools`、`ValidateProvider`、`DiscoverSkills`、`EstimateInputTokens`、`UseClock`、`DefaultModelErrorPolicy`、`CustomModelErrorPolicy`、`ModelErrorDecision` 构造器）及纯 DTO 重导出（含 `RecallConfig`、`WatchServerOptions`、`WatchOptions`、`PartialOutputBlock`、`TurnPartialOutput`、`ModelErrorContext`、`ModelErrorSnapshot`）。 |
| [server.go](server.go) | 不透明句柄 `AgentServer`（含带可选 `ModelErrorPolicy` 与 `Watch` 的 `AgentServerOptions`、`CreateAgentServer`）、`SkillLoader`（含 `CreateSkillLoader`）与 `DefaultProtocol`（含 `NewDefaultProtocol`、`NewDefaultProtocolWithProxy`）。 |
| [session.go](session.go) | 不透明句柄 `Session`、`SessionInspector`、`SidebandCommit`，以及根边界 `SidebandOptions` 与 `PostToInboxResult`。 |
| [conversation.go](conversation.go) | 不透明句柄 `ConversationRegistry`（无 `Close`）与 `ConversationHandle`（统一五动词、`Configure`、`Terminate`、`PostToInbox`、`WhenIdle`、`Sideband`、`Probe`、`Compact`、`Watch` 及作用域只读查询；无 `Close`/`FollowUp`）。 |
| [streams.go](streams.go) | 不透明句柄 `WatchStream`、`InteractionChannel`（含 `OpenInteractionRequest`）与 `InteractionSubscription`。 |
| [export_audit_test.go](export_audit_test.go) | 基于 `go/types` 的自动化公开导出审计（11 个不透明句柄、零遗留别名、零受禁内部类型泄漏）、常量/工厂校验及根包端到端冒烟测试。 |
| [protocols_e2e_test.go](protocols_e2e_test.go) | 基于本地 `httptest` 的三协议端到端测试，覆盖 `chat-completions`、`openai-responses`、`anthropic-messages` 及单 Provider 多协议覆写与 `route_handoff`。 |
| [adversarial_e2e_test.go](adversarial_e2e_test.go) | Pre-1.0 黄金冻结验收 G1-G3 与 P1-P3、多对话协作、HITL 与零轮询 `WhenIdle`、`SkillLoader` 热重载 + `UpdateSurface` + `BindingFallback`、时间线/用量/冷重开测试、延迟工具发现与选择及审查回归用例。 |
| [v1_2_0_watch_decoupling_test.go](v1_2_0_watch_decoupling_test.go) | `session-service@1.2.0` `WatchStream` 解耦与有界配置全 14 场景 `-race` 对抗测试（`includeTypes`/`excludeTypes`、统一 `snapshot` 过滤、两级有界配置校验与优先级、4 并发子对话因果屏障 `delta` 无损合并、零 `delta` 订阅下 `hadDelta`/`retryOnMidStream` 不变式、`ConversationHandle.Watch` 对齐、动态环形扩容超 128 条及零 `implementationHash` v8 漂移）。 |
| [v1_4_0_unified_model_error_handling_test.go](v1_4_0_unified_model_error_handling_test.go) | 实时 `httptest` 与自定义 `Protocol` 全链路 `-race` 测试，覆盖 SSE `provider_protocol_error` 精准分类与排除对照、`UpstreamRawError` 零屏障直传（OpenRouter `metadata`、FastAPI `detail`、HTML 502、畸形 SSE 帧、代理 `Cause` 凭据脱敏、HTTP 407 零读体）、以及 `AgentServerOptions.ModelErrorPolicy`（启动零副作用校验、`implementationHash` v8 不变、4 采样用途 `turn`/`sideband`/`probe`/`compaction`、4 决策、硬边界不可绕过、panic/error/非法决策 fail-closed、`Turns()` 省略 `retryable`、纯本地 `recall_context` 零 LLM 校验与 `compaction` 优雅降级）。 |
| [v1_5_0_cancelled_turn_partial_output_test.go](v1_5_0_cancelled_turn_partial_output_test.go) | `async-execution-engine@1.2.0` / `session-service@1.4.0` 有界展示专用 `TurnRecord.partialOutput` 全链路 `-race` 测试，覆盖 `reasoning`+`text` 取消的实时/冷重开/无锁检视一致性、上下文/压缩/Watch 零污染、纯 `reasoning` 与 `64 KiB`/`32 KiB` 独立预算防 413、多步工具循环 `afterMessageIndex` 精确锚定、重试/打断/纯工具流/零增量/崩溃恢复排除、活跃子对话 `Terminate`、`stagedEvents`、`ForkSession`、`Rewind` 及 `implementationHash` v8 零漂移。 |
| [v2_0_0_recall_spine_and_pagination_test.go](v2_0_0_recall_spine_and_pagination_test.go) | `v2.0.0` 四语言逐位等价黄金向量与全链路 `-race` 对抗测试：7 组 64 位纯整数 BM25F IDF 黄金值、3 文档跨语言 BM25F 黄金语料与显式码点区间 CJK/ASCII 分词等价、5 段 128 位 `rc1.<mac22>.<wmTag11>.<wm_b36>.<rank_b36>` 黄金游标与规范 base36 校验、反回声剥离保留 `assistant` 正文、XML 转义 `<compacted_context>` + 净节省封顶 `<unit_spine>`（含 `"runtime_event"` 默认事件名）、Schema v8 / `implementationHash` v8 / `RecallConfig` 校验、Layer 4a `<recall_context>` 前缀缓存恒定、`query` 512 B 封顶与极紧预算 `budget-too-small`、二代压缩叶级 `u_<N>` 边界与 `summaryRanges`、跨分支/尾部 `keep` `rewind` `stale-cursor`、规范 `"tool_step"` / `"message_slice"` / 对象化 `omittedMessageRange` 与消息级 `omittedToolCallsCount`、`in_active_context` 占位、透明 `p1.` 与外置/超限 `callId` UTF-8 切片、`503 artifact-unavailable` 及 Rung 4 60 并行工具调用 2 KiB 紧预算保底阀。 |
| [sigkill_recovery_test.go](sigkill_recovery_test.go) | 真实子进程 `SIGKILL` 崩溃两阶段恢复（工具执行途中与孤儿尝试）以及多进程 `lockScope: "session"` 并发、无锁 `InspectSession` 与历史只读 `ForkSession` 测试。 |

---

## 版本与许可证

- **当前版本**：`2.0.1`（Go `/v2` SIV 子模块标签为 `go/v2.0.1` 与 `go/mcp/v2.0.1`；兼容政策见 [根 README](../README.zh-CN.md#版本与兼容性)，完整发布历史见 [CHANGELOG.md](../CHANGELOG.md)）。
- **许可证**：Apache License 2.0，详见 [LICENSE](LICENSE)。
