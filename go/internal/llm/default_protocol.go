// Package llm wires together Solaris Go SDK's Layer 2 multi-protocol router (DefaultProtocol),
// single-attempt execution watchdog & result validator (RunModelAttempt), and re-exported
// protocol-aware token estimation entry points (Layer 2, subRank 4).
package llm

import (
	"cmp"
	"context"
	"net/http"
	"sync"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/anthropic"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/chat"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/estimate"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/responses"
	"github.com/LordCasser/solaris-agent/go/v2/internal/llm/wire"
)

// EstimateInputTokens delegates to estimate.EstimateInputTokens for convenient L2 root access.
func EstimateInputTokens(req wire.ModelRequest) (uint64, error) {
	return estimate.EstimateInputTokens(req)
}

// DefaultProtocol is the built-in concurrency-safe multi-provider wire protocol router
// dispatching across `chat-completions`, `openai-responses`, and `anthropic-messages`
// with optional HTTP(S) proxy support (`ProxyNone`, `ProxyEnv`, `ProxyCustom`).
type DefaultProtocol struct {
	proxy      wire.ProxyConfig
	eager      *http.Client // non-nil when constructed via NewDefaultProtocolWithProxy for Env/Custom
	directOnce sync.Once
	direct     *http.Client
}

// NewDefaultProtocol constructs a direct DefaultProtocol (`ProxyNone`), ignoring proxy
// environment variables and OS proxies. Lazily initializes a shared pooled direct client
// via sync.Once and is safe for concurrent use across goroutines.
func NewDefaultProtocol() *DefaultProtocol {
	return &DefaultProtocol{
		proxy: wire.ProxyConfig{Mode: wire.ProxyNone},
	}
}

// NewDefaultProtocolWithProxy constructs a DefaultProtocol with explicit wire.ProxyConfig.
// Eagerly validates ProxyConfig (returning `400 invalid-proxy` on invalid URLs, NoProxy rules,
// or non-zero Custom fields in ProxyNone/ProxyEnv/empty modes) and builds a reusable pooled *http.Client.
func NewDefaultProtocolWithProxy(cfg wire.ProxyConfig) (*DefaultProtocol, error) {
	mode := cfg.Mode
	if mode == "" {
		mode = wire.ProxyNone
		cfg.Mode = mode
	}
	if mode == wire.ProxyNone {
		if cfg.Custom.URL != "" || cfg.Custom.HTTPProxy != "" || cfg.Custom.HTTPSProxy != "" || len(cfg.Custom.NoProxy) > 0 {
			if _, err := wire.BuildHTTPClient(cfg); err != nil {
				return nil, err
			}
		}
		return NewDefaultProtocol(), nil
	}
	client, err := wire.BuildHTTPClient(cfg)
	if err != nil {
		return nil, err
	}
	return &DefaultProtocol{
		proxy: cfg,
		eager: client,
	}, nil
}

// ProxyConfig returns the configured proxy policy for this protocol instance.
func (p *DefaultProtocol) ProxyConfig() wire.ProxyConfig {
	return p.proxy
}

func (p *DefaultProtocol) httpClient() *http.Client {
	if p.eager != nil {
		return p.eager
	}
	p.directOnce.Do(func() {
		p.direct = wire.DefaultDirectClient()
	})
	return p.direct
}

// Stream resolves the effective provider transport configuration via definitions.ResolveEffectiveProvider,
// rejects ambiguous shared `wireModelId` entries on direct calls (`400 invalid-model`), and dispatches
// to the matching built-in protocol adapter (`chat`, `responses`, or `anthropic`).
func (p *DefaultProtocol) Stream(ctx context.Context, req wire.ModelRequest) (wire.ModelStream, error) {
	if req.Provider == nil {
		return nil, errors.NewService("invalid-request", 400, "", nil)
	}
	entry := req.Entry
	if entry == nil {
		matched, err := wire.UniqueWireModel(req.Provider, req.Model)
		if err != nil {
			return nil, err
		}
		entry = matched
	}

	activeKey := projection.ActiveModelKey(req.Provider, entry, req.ActiveModelKey, req.Model)

	effProvider := req.Provider
	var strippedEntry map[string]any
	if entry != nil {
		effProvider = definitions.ResolveEffectiveProvider(req.Provider, entry)
		strippedEntry = definitions.StripModelTransportOverrides(entry)
	}

	effReq := req
	effReq.Provider = effProvider
	effReq.Entry = strippedEntry
	effReq.ActiveModelKey = activeKey

	kind := cmp.Or(projection.StringField(effProvider, "type"), "chat-completions")
	client := p.httpClient()

	switch kind {
	case "chat-completions":
		return chat.Stream(ctx, client, effReq)
	case "openai-responses":
		return responses.Stream(ctx, client, effReq)
	case "anthropic-messages":
		return anthropic.Stream(ctx, client, effReq)
	default:
		return nil, errors.NewService("unsupported-provider", 400, "", map[string]any{"type": kind})
	}
}
