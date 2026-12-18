// Command http_server is a minimal Go 1.24 standard-library HTTP/SSE reference
// delivery layer over the Solaris Agent native Go SDK (`package solarisagent`).
//
// This example is non-normative and sits outside the public SDK contract. It
// imports only the Go standard library and the public root package
// `github.com/LordCasser/solaris-agent/go/v2` (zero `go/internal/...` imports).
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

const (
	maxJSONBodyBytes       = 256 * 1024
	defaultShutdownTimeout = 10 * time.Second
)

type errorResponse struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

type createSessionRequest struct {
	SessionID         string         `json:"sessionId"`
	ProfileID         string         `json:"profileId"`
	Model             string         `json:"model"`
	Metadata          map[string]any `json:"metadata"`
	InstructionPreset string         `json:"instructionPreset"`
}

type submitRequest struct {
	ConversationID string `json:"conversationId"`
	Text           string `json:"text"`
	RequestID      string `json:"requestId"`
}

type cancelRequest struct {
	ConversationID      string `json:"conversationId"`
	RequestID           string `json:"requestId"`
	CascadeChildren     *bool  `json:"cascadeChildren"`
	ReclaimQueuedInputs *bool  `json:"reclaimQueuedInputs"`
}

// NewHandler constructs a pure standard-library http.Handler exposing minimal
// session management, directive submission, cancellation, and SSE watch routes
// backed by srv.
func NewHandler(srv *solarisagent.AgentServer) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /sessions", func(w http.ResponseWriter, r *http.Request) {
		var req createSessionRequest
		if err := decodeJSONBody(w, r, &req, true); err != nil {
			writeError(w, err)
			return
		}
		sess, err := srv.CreateSession(r.Context(), solarisagent.CreateSessionOptions{
			SessionID:         req.SessionID,
			ProfileID:         req.ProfileID,
			Model:             req.Model,
			HasModel:          req.Model != "",
			Metadata:          req.Metadata,
			InstructionPreset: req.InstructionPreset,
		})
		if err != nil {
			writeError(w, err)
			return
		}
		view, err := sess.View()
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, view)
	})

	mux.HandleFunc("GET /sessions", func(w http.ResponseWriter, r *http.Request) {
		summaries, err := srv.ListSessionSummaries(r.Context())
		if err != nil {
			writeError(w, err)
			return
		}
		if summaries == nil {
			summaries = []solarisagent.SessionSummary{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"sessions": summaries})
	})

	mux.HandleFunc("GET /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		ins, err := srv.InspectSession(r.Context(), id)
		if err != nil {
			writeError(w, err)
			return
		}
		defer func() { _ = ins.Close() }()

		view, err := ins.View()
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, view)
	})

	mux.HandleFunc("POST /sessions/{id}/submit", func(w http.ResponseWriter, r *http.Request) {
		var req submitRequest
		if err := decodeJSONBody(w, r, &req, false); err != nil {
			writeError(w, err)
			return
		}
		if strings.TrimSpace(req.Text) == "" {
			writeError(w, solarisagent.NewServiceError("invalid-input", http.StatusBadRequest, "text is required", map[string]any{
				"field": "text",
			}))
			return
		}
		sess, err := srv.OpenSession(r.Context(), r.PathValue("id"), solarisagent.OpenSessionOptions{})
		if err != nil {
			writeError(w, err)
			return
		}
		res, err := sess.Submit(r.Context(), req.ConversationID, req.Text, solarisagent.SubmitOptions{
			RequestID: req.RequestID,
		})
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, res)
	})

	mux.HandleFunc("GET /sessions/{id}/watch", func(w http.ResponseWriter, r *http.Request) {
		sess, err := srv.OpenSession(r.Context(), r.PathValue("id"), solarisagent.OpenSessionOptions{})
		if err != nil {
			writeError(w, err)
			return
		}
		stream, err := sess.Watch(r.Context(), solarisagent.WatchOptions{
			ConversationID: r.URL.Query().Get("conversationId"),
		})
		if err != nil {
			writeError(w, err)
			return
		}
		defer func() { _ = stream.Close() }()

		rc := http.NewResponseController(w)
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)
		if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return
		}

		for ev, err := range stream.Events(r.Context()) {
			if err != nil {
				if r.Context().Err() != nil {
					return
				}
				_, payload := toErrorResponse(err)
				if data, mErr := json.Marshal(payload); mErr == nil {
					_, _ = fmt.Fprintf(w, "event: error\ndata: %s\n\n", data)
					_ = rc.Flush()
				}
				return
			}
			eventType, _ := ev["type"].(string)
			eventType = cmp.Or(eventType, "message")
			data, mErr := json.Marshal(ev)
			if mErr != nil {
				continue
			}
			if _, wErr := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventType, data); wErr != nil {
				return
			}
			if fErr := rc.Flush(); fErr != nil && !errors.Is(fErr, http.ErrNotSupported) {
				return
			}
		}
	})

	mux.HandleFunc("POST /sessions/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		var req cancelRequest
		if err := decodeJSONBody(w, r, &req, true); err != nil {
			writeError(w, err)
			return
		}
		sess, err := srv.OpenSession(r.Context(), r.PathValue("id"), solarisagent.OpenSessionOptions{})
		if err != nil {
			writeError(w, err)
			return
		}
		res, err := sess.CancelConversation(r.Context(), req.ConversationID, solarisagent.CancelOptions{
			RequestID:           req.RequestID,
			CascadeChildren:     req.CascadeChildren,
			ReclaimQueuedInputs: req.ReclaimQueuedInputs,
		})
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, res)
	})

	mux.HandleFunc("DELETE /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := srv.DeleteSession(r.Context(), r.PathValue("id")); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusNotFound, errorResponse{
			Code:    "not-found",
			Message: "route not found",
		})
	})

	return mux
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) error {
	if r.Body == nil {
		if allowEmpty {
			return nil
		}
		return solarisagent.NewServiceError("invalid-input", http.StatusBadRequest, "request body is required", nil)
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			if allowEmpty {
				return nil
			}
			return solarisagent.NewServiceError("invalid-input", http.StatusBadRequest, "request body is required", nil)
		}
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return solarisagent.NewServiceError("payload-too-large", http.StatusRequestEntityTooLarge, "request body too large", nil)
		}
		return solarisagent.NewServiceError("invalid-input", http.StatusBadRequest, "invalid JSON request body", nil)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return solarisagent.NewServiceError("invalid-input", http.StatusBadRequest, "unexpected trailing JSON data", nil)
	}
	return nil
}

func toErrorResponse(err error) (int, errorResponse) {
	if se, ok := solarisagent.AsServiceError(err); ok {
		status := se.Status
		if status < 100 || status > 599 {
			status = http.StatusInternalServerError
		}
		return status, errorResponse{
			Code:    se.Code,
			Message: se.Error(),
			Details: se.Details,
		}
	}
	if me, ok := solarisagent.AsModelError(err); ok {
		se := me.AsServiceError()
		return se.Status, errorResponse{
			Code:    se.Code,
			Message: se.Error(),
			Details: se.Details,
		}
	}
	if errors.Is(err, context.Canceled) {
		return 499, errorResponse{
			Code:    "cancelled",
			Message: "request cancelled",
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusRequestTimeout, errorResponse{
			Code:    "timeout",
			Message: "request timed out",
		}
	}
	return http.StatusInternalServerError, errorResponse{
		Code:    "internal-error",
		Message: "internal server error",
	}
}

func writeError(w http.ResponseWriter, err error) {
	status, payload := toErrorResponse(err)
	writeJSON(w, status, payload)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"code":"internal-error","message":"failed to encode JSON response"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func main() {
	addr := flag.String("addr", cmp.Or(os.Getenv("SOLARIS_HTTP_ADDR"), "127.0.0.1:8080"), "HTTP listen address")
	dataDir := flag.String("data-dir", cmp.Or(os.Getenv("SOLARIS_DATA_DIR"), "./.solaris-data"), "Solaris session storage directory")
	endpoint := flag.String("endpoint", cmp.Or(os.Getenv("SOLARIS_ENDPOINT"), "https://api.openai.com/v1"), "OpenAI-compatible base URL")
	model := flag.String("model", cmp.Or(os.Getenv("SOLARIS_MODEL"), "gpt-4o-mini"), "Default model ID")
	flag.Parse()

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "You are a concise Solaris Agent assistant.",
		Models: solarisagent.ProfileModelsOptions{
			Default: "gateway/" + *model,
		},
		Retention: solarisagent.RetentionPersistent,
	})
	if err != nil {
		log.Fatalf("define profile: %v", err)
	}

	serverCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv, err := solarisagent.CreateAgentServer(serverCtx, solarisagent.AgentServerOptions{
		DataDir: *dataDir,
		Providers: []map[string]any{
			{
				"id":      "gateway",
				"type":    "chat-completions",
				"baseUrl": *endpoint,
				"auth": map[string]any{
					"scheme":        "bearer",
					"credentialRef": "SOLARIS_LLM_KEY",
				},
				"models": []any{
					map[string]any{
						"id":              *model,
						"contextTokens":   128_000,
						"maxOutputTokens": 4_096,
					},
				},
			},
		},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: profile.ID,
		ResolveCredential: func(_ context.Context, ref string) (string, error) {
			return os.Getenv(ref), nil
		},
	})
	if err != nil {
		log.Fatalf("create agent server: %v", err)
	}

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           NewHandler(srv),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return serverCtx },
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("solaris reference HTTP/SSE server listening on %s (data-dir=%s)", *addr, *dataDir)
		if listenErr := httpSrv.ListenAndServe(); listenErr != nil && !errors.Is(listenErr, http.ErrServerClosed) {
			errCh <- listenErr
		}
		close(errCh)
	}()

	select {
	case <-serverCtx.Done():
		log.Printf("shutting down HTTP server and AgentServer...")
	case listenErr := <-errCh:
		if listenErr != nil {
			log.Printf("http server error: %v", listenErr)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http server shutdown: %v", err)
	}
	if err := srv.Close(shutdownCtx); err != nil {
		log.Printf("agent server close: %v", err)
	}
}
