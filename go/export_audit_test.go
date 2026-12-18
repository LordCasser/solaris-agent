package solarisagent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
)

const (
	rootPkgPath    = "github.com/LordCasser/solaris-agent/go/v2"
	internalPrefix = rootPkgPath + "/internal/"
)

// loadRootPackageWithTypes compiles export data for dependencies via `go list -export -json -deps .`
// and type-checks all non-test source files of `package solarisagent` using stdlib `go/types`.
func loadRootPackageWithTypes(t *testing.T) *types.Package {
	t.Helper()

	cmd := exec.Command("go", "list", "-export", "-json", "-deps", ".")
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOTOOLCHAIN=local")
	out, err := cmd.Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			t.Fatalf("go list -export -json -deps . failed: %v\nstderr:\n%s", err, string(ee.Stderr))
		}
		t.Fatalf("go list -export -json -deps . failed: %v", err)
	}

	type listPkg struct {
		ImportPath string
		Export     string
	}
	exportMap := make(map[string]string)
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p listPkg
		if err := dec.Decode(&p); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatalf("decode go list json: %v", err)
		}
		if p.ImportPath != "" && p.Export != "" {
			exportMap[p.ImportPath] = p.Export
		}
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read root module directory: %v", err)
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, e.Name(), nil, parser.ParseComments)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		files = append(files, f)
	}
	if len(files) == 0 {
		t.Fatalf("no non-test Go files found in %s", rootPkgPath)
	}

	imp := importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		expPath, ok := exportMap[path]
		if !ok {
			return nil, os.ErrNotExist
		}
		return os.Open(expPath)
	})

	cfg := types.Config{
		Importer: imp,
	}
	pkg, err := cfg.Check(rootPkgPath, fset, files, nil)
	if err != nil {
		t.Fatalf("go/types Check(%s) failed: %v", rootPkgPath, err)
	}
	return pkg
}

func TestExportAuditOpaqueHandlesAndZeroLeaks(t *testing.T) {
	pkg := loadRootPackageWithTypes(t)
	scope := pkg.Scope()

	// 1. Assert all 11 stateful handles are defined opaque wrapper structs in `package solarisagent`.
	requiredHandles := []string{
		"AgentServer",
		"Session",
		"ConversationRegistry",
		"ConversationHandle",
		"SessionInspector",
		"SkillLoader",
		"InteractionChannel",
		"InteractionSubscription",
		"WatchStream",
		"SidebandCommit",
		"DefaultProtocol",
	}

	forbiddenHandleMethods := []string{
		"Core",
		"Journal",
		"WatchHub",
		"LockStateRaw",
		"WaitGraph",
		"Compactor",
		"DriverFor",
		"DriverIfExists",
		"BuildCollaborationHost",
		"ApplySurfaceUpdateResultLocked",
		"CaptureSkillWatchStatesLocked",
		"CaptureToolWatchStatesLocked",
		"SetColdOpenDrifted",
		"ClearColdOpenDrifted",
		"IsColdOpenDrifted",
		"CommitWithTimelineLocked",
		"Bind",
		"Unbind",
		"CheckBindable",
		"StopAndDrainForServerClose",
		"ArmPendingTimers",
		"AwaitResolution",
		"CancelByConversationsLocked",
		"CancelOne",
		"ExpireOverdue",
		"HasPendingAskUserLocked",
		"HasPendingForConversationLocked",
		"WakePeerConversation",
		"ReserveForDeletion",
		"IsDeleteReserved",
		"CloseUnregisteredSync",
		"LiveRunningCIDs",
		"OnIdleChange",
		"SchedulePostTurnDrain",
		"ResolveArtifactsDir",
		"DrainOneFollowUp",
		"SpawnChildConversation",
		"DelegateTaskToConversation",
		"EffectiveLimitsLocked",
		"EmitSkillsChangedDiffLocked",
		"EmitToolsChangedDiffLocked",
		"IsBusyLocked",
		"IsInMemoryBusyLocked",
	}

	for _, name := range requiredHandles {
		obj := scope.Lookup(name)
		if obj == nil {
			t.Fatalf("missing required stateful handle %q in package solarisagent", name)
		}
		tn, ok := obj.(*types.TypeName)
		if !ok {
			t.Fatalf("required handle %q must be a type, got %T", name, obj)
		}
		if tn.IsAlias() {
			t.Errorf("stateful handle %q MUST be a defined opaque struct in package solarisagent, NOT a type alias", name)
			continue
		}
		named, ok := tn.Type().(*types.Named)
		if !ok {
			t.Errorf("stateful handle %q must have *types.Named type, got %T", name, tn.Type())
			continue
		}
		if named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != rootPkgPath {
			t.Errorf("stateful handle %q must be defined in %s, got pkg=%v", name, rootPkgPath, named.Obj().Pkg())
		}
		st, ok := named.Underlying().(*types.Struct)
		if !ok {
			t.Errorf("stateful handle %q must have struct underlying type, got %T", name, named.Underlying())
			continue
		}
		if st.NumFields() == 0 {
			t.Errorf("stateful handle %q must wrap an internal pointer field", name)
		}
		for i := range st.NumFields() {
			if st.Field(i).Exported() {
				t.Errorf("stateful handle %q leaks exported struct field %q", name, st.Field(i).Name())
			}
		}

		// Verify zero leaked internal methods on pointer & value method sets.
		mset := types.NewMethodSet(types.NewPointer(named))
		for i := range mset.Len() {
			mname := mset.At(i).Obj().Name()
			if slices.Contains(forbiddenHandleMethods, mname) {
				t.Errorf("stateful handle %s leaks internal method %q", name, mname)
			}
		}
	}

	// 2. Assert forbidden legacy symbols and methods do NOT exist.
	forbiddenTopLevel := []string{
		"PostEvent",
		"PostEventOptions",
		"MaxActiveChildren",
		"OverrideInherit",
		"WakeMode",
		"CloseConversation",
		"Journal",
		"ModelErrorPurposeRecall",
	}
	for _, sym := range forbiddenTopLevel {
		if obj := scope.Lookup(sym); obj != nil {
			t.Errorf("forbidden legacy/internal symbol %q MUST NOT be exported in package solarisagent", sym)
		}
	}

	assertNoMethod := func(typeName, methodName string) {
		t.Helper()
		obj := scope.Lookup(typeName)
		if obj == nil {
			t.Fatalf("missing type %q", typeName)
		}
		mset := types.NewMethodSet(types.NewPointer(obj.Type()))
		for i := range mset.Len() {
			if mset.At(i).Obj().Name() == methodName {
				t.Errorf("forbidden legacy method %s.%s MUST NOT exist", typeName, methodName)
			}
		}
	}
	assertNoMethod("ConversationHandle", "Close")
	assertNoMethod("ConversationHandle", "FollowUp")
	assertNoMethod("ConversationRegistry", "Close")

	// 3. Collect all internal named types explicitly re-exported as public aliases in `package solarisagent`.
	reexportedInternal := make(map[*types.TypeName]string)
	for _, name := range scope.Names() {
		obj := scope.Lookup(name)
		if !obj.Exported() {
			continue
		}
		tn, ok := obj.(*types.TypeName)
		if !ok || !tn.IsAlias() {
			continue
		}
		unaliased := types.Unalias(tn.Type())
		if named, ok := unaliased.(*types.Named); ok {
			origin := named.Origin().Obj()
			if origin.Pkg() != nil && strings.HasPrefix(origin.Pkg().Path(), internalPrefix) {
				reexportedInternal[origin] = name
			}
		}
	}

	forbiddenInternalTypes := map[string]bool{
		// All 11 internal stateful handle structs (must NEVER leak directly).
		internalPrefix + "server.AgentServer":                          true,
		internalPrefix + "session.Session":                             true,
		internalPrefix + "session.ConversationRegistry":                true,
		internalPrefix + "session.ConversationHandle":                  true,
		internalPrefix + "session.SessionInspector":                    true,
		internalPrefix + "surface.SkillLoader":                         true,
		internalPrefix + "runtime/interaction.InteractionChannel":      true,
		internalPrefix + "runtime/interaction.InteractionSubscription": true,
		internalPrefix + "observation.WatchStream":                     true,
		internalPrefix + "runtime/sideband.SidebandCommit":             true,
		internalPrefix + "llm.DefaultProtocol":                         true,
		// Strictly private storage, locking, host, hub, and legacy-named internal types.
		internalPrefix + "storage.Journal":                           true,
		internalPrefix + "storage.VolumeLock":                        true,
		internalPrefix + "storage.Change":                            true,
		internalPrefix + "runtime/host.SessionCore":                  true,
		internalPrefix + "runtime/host.SessionState":                 true,
		internalPrefix + "observation.WatchHub":                      true,
		internalPrefix + "runtime/collaboration.DependencyWaitGraph": true,
		internalPrefix + "runtime/collaboration.WakeMode":            true,
		internalPrefix + "runtime/execution.ConversationCompactor":   true,
		internalPrefix + "runtime/execution.ConversationTurnDriver":  true,
		internalPrefix + "surface.HostSurfaceSnapshot":               true,
		internalPrefix + "surface.SkillSurfaceSink":                  true,
	}

	// Verify none of the forbidden internal types were directly aliased at top level.
	for origin, publicName := range reexportedInternal {
		fq := origin.Pkg().Path() + "." + origin.Name()
		if forbiddenInternalTypes[fq] {
			t.Errorf("public alias %q re-exports forbidden internal type %s", publicName, fq)
		}
	}

	// 4. Recursively walk EVERY exported object in `package solarisagent` and verify:
	//    - No forbidden struct field names (`MaxActiveChildren`, `CloseConversation`).
	//    - Every reachable `internal/...` named type is explicitly re-exported as a public alias
	//      in `package solarisagent` and is NOT in `forbiddenInternalTypes`.
	visitedNamed := make(map[*types.TypeName]bool)
	visitedTypes := make(map[types.Type]bool)

	var walkType func(typ types.Type, path string)
	walkType = func(typ types.Type, path string) {
		if typ == nil {
			return
		}
		if alias, ok := typ.(*types.Alias); ok {
			targs := alias.TypeArgs()
			for i := range targs.Len() {
				walkType(targs.At(i), path+"[typearg]")
			}
			walkType(types.Unalias(alias), path)
			return
		}
		if named, ok := typ.(*types.Named); ok {
			targs := named.TypeArgs()
			for i := range targs.Len() {
				walkType(targs.At(i), path+"[typearg]")
			}
			origin := named.Origin().Obj()
			if origin.Pkg() != nil {
				pkgPath := origin.Pkg().Path()
				fq := pkgPath + "." + origin.Name()
				if strings.HasPrefix(pkgPath, internalPrefix) {
					if forbiddenInternalTypes[fq] {
						t.Errorf("public API reaches forbidden internal type %s via %s", fq, path)
						return
					}
					if _, exported := reexportedInternal[origin]; !exported {
						t.Errorf("public API reaches unexported internal type %s via %s (must be re-exported or translated at root boundary)", fq, path)
					}
				}
			}
			if visitedNamed[origin] {
				return
			}
			visitedNamed[origin] = true

			// Walk underlying representation (exported struct fields / interface methods).
			walkType(named.Origin().Underlying(), path+"->"+origin.Name())

			// Walk all exported methods on pointer method set (superset of value method set).
			mset := types.NewMethodSet(types.NewPointer(named.Origin()))
			for i := range mset.Len() {
				m := mset.At(i).Obj()
				if !m.Exported() {
					continue
				}
				walkType(m.Type(), path+"."+m.Name())
			}
			return
		}

		if visitedTypes[typ] {
			return
		}
		visitedTypes[typ] = true

		switch u := typ.(type) {
		case *types.Basic, *types.TypeParam:
			return
		case *types.Pointer:
			walkType(u.Elem(), path)
		case *types.Slice:
			walkType(u.Elem(), path)
		case *types.Array:
			walkType(u.Elem(), path)
		case *types.Map:
			walkType(u.Key(), path+"[key]")
			walkType(u.Elem(), path+"[val]")
		case *types.Chan:
			walkType(u.Elem(), path)
		case *types.Signature:
			for i := range u.Params().Len() {
				p := u.Params().At(i)
				walkType(p.Type(), path+"(param:"+p.Name()+")")
			}
			for i := range u.Results().Len() {
				r := u.Results().At(i)
				walkType(r.Type(), path+"(result:"+r.Name()+")")
			}
		case *types.Struct:
			for i := range u.NumFields() {
				f := u.Field(i)
				if !f.Exported() {
					continue
				}
				if f.Name() == "MaxActiveChildren" || f.Name() == "CloseConversation" || f.Name() == "RecallSynthesis" || f.Name() == "RecallRequestRef" {
					t.Errorf("forbidden legacy struct field %s.%s reachable in public API", path, f.Name())
				}
				walkType(f.Type(), path+"."+f.Name())
			}
		case *types.Interface:
			for i := range u.NumMethods() {
				m := u.Method(i)
				if !m.Exported() {
					continue
				}
				walkType(m.Type(), path+"."+m.Name())
			}
			for i := range u.NumEmbeddeds() {
				walkType(u.EmbeddedType(i), path+"[embedded]")
			}
		}
	}

	for _, name := range scope.Names() {
		obj := scope.Lookup(name)
		if !obj.Exported() {
			continue
		}
		walkType(obj.Type(), name)
	}
}

func TestRootPackageConstantsAndFactories(t *testing.T) {
	if solarisagent.SessionSchemaVersion != 8 {
		t.Fatalf("SessionSchemaVersion = %d, want 8", solarisagent.SessionSchemaVersion)
	}
	if solarisagent.DefaultRecallMaxPageBytes != 16_384 ||
		solarisagent.MinRecallMaxPageBytes != 2_048 ||
		solarisagent.MaxRecallMaxPageBytes != 65_536 ||
		solarisagent.DefaultRecallSpineMaxBytes != 2_048 ||
		solarisagent.MaxRecallSpineMaxBytes != 8_192 {
		t.Fatalf("unexpected recall constants: defaultPage=%d minPage=%d maxPage=%d defaultSpine=%d maxSpine=%d",
			solarisagent.DefaultRecallMaxPageBytes,
			solarisagent.MinRecallMaxPageBytes,
			solarisagent.MaxRecallMaxPageBytes,
			solarisagent.DefaultRecallSpineMaxBytes,
			solarisagent.MaxRecallSpineMaxBytes)
	}
	rcPage, rcSpine := solarisagent.DefaultRecallMaxPageBytes, solarisagent.DefaultRecallSpineMaxBytes
	rcCfg := solarisagent.RecallConfig{MaxPageBytes: &rcPage, SpineMaxBytes: &rcSpine}
	if rcCfg.MaxPageBytes == nil || *rcCfg.MaxPageBytes != 16_384 || rcCfg.SpineMaxBytes == nil || *rcCfg.SpineMaxBytes != 2_048 {
		t.Fatalf("unexpected RecallConfig: %+v", rcCfg)
	}
	if solarisagent.MaxUpstreamMessageBytes != 4096 {
		t.Fatalf("MaxUpstreamMessageBytes = %d, want 4096", solarisagent.MaxUpstreamMessageBytes)
	}
	if solarisagent.MaxRawErrorBodyBytes != 65_536 ||
		solarisagent.MaxRawErrorHeaderBytes != 256 ||
		solarisagent.MaxRawErrorCauseBytes != 4096 {
		t.Fatalf("unexpected raw error bounds: body=%d header=%d cause=%d",
			solarisagent.MaxRawErrorBodyBytes,
			solarisagent.MaxRawErrorHeaderBytes,
			solarisagent.MaxRawErrorCauseBytes)
	}
	if solarisagent.MaxPartialOutputTextBytes != 65_536 ||
		solarisagent.MaxPartialOutputReasoningBytes != 32_768 ||
		solarisagent.MaxPartialOutputBlocks != 64 {
		t.Fatalf("unexpected partial output bounds: text=%d reasoning=%d blocks=%d",
			solarisagent.MaxPartialOutputTextBytes,
			solarisagent.MaxPartialOutputReasoningBytes,
			solarisagent.MaxPartialOutputBlocks)
	}
	poSample := solarisagent.TurnPartialOutput{
		Text:       "hello",
		Blocks:     []solarisagent.PartialOutputBlock{{Type: "text", Text: "hello"}},
		RequestRef: "req-1",
		Attempt:    1,
	}
	poJSON, err := json.Marshal(poSample)
	if err != nil || !strings.Contains(string(poJSON), `"afterMessageIndex":null`) {
		t.Fatalf("TurnPartialOutput nil afterMessageIndex marshal = %s err=%v", string(poJSON), err)
	}
	if len(solarisagent.ReasoningEfforts) != 7 {
		t.Fatalf("ReasoningEfforts len = %d, want 7", len(solarisagent.ReasoningEfforts))
	}
	if len(solarisagent.RuntimeEventKinds) != 12 ||
		len(solarisagent.PersistentRuntimeEventKinds) != 9 ||
		len(solarisagent.TransientRuntimeEventKinds) != 3 {
		t.Fatalf("unexpected runtime event kind counts: total=%d persistent=%d transient=%d",
			len(solarisagent.RuntimeEventKinds),
			len(solarisagent.PersistentRuntimeEventKinds),
			len(solarisagent.TransientRuntimeEventKinds))
	}
	if len(solarisagent.RetryableModelCodes) != 4 || len(solarisagent.NonRetryableModelCodes) != 11 {
		t.Fatalf("unexpected model error code counts: retryable=%d non-retryable=%d",
			len(solarisagent.RetryableModelCodes), len(solarisagent.NonRetryableModelCodes))
	}
	if len(solarisagent.InvalidStreamReasons) != 16 {
		t.Fatalf("InvalidStreamReasons len = %d, want 16", len(solarisagent.InvalidStreamReasons))
	}
	if len(solarisagent.TransportSources) != 7 || len(solarisagent.StatusSources) != 3 {
		t.Fatalf("unexpected transport/status source counts: %d/%d",
			len(solarisagent.TransportSources), len(solarisagent.StatusSources))
	}
	if len(solarisagent.CollaborationToolNames) != 8 || len(solarisagent.Layer7NoticeNames) != 2 {
		t.Fatalf("unexpected collaboration/layer7 counts: %d/%d",
			len(solarisagent.CollaborationToolNames), len(solarisagent.Layer7NoticeNames))
	}
	if len(solarisagent.AllWatchEventTypes) != 19 ||
		solarisagent.DefaultWatchQueueItems != 128 ||
		solarisagent.MaxWatchQueueItems != 128 ||
		solarisagent.MinWatchQueueItems != 1 ||
		solarisagent.MaxConfiguredWatchQueueItems != 16_384 ||
		solarisagent.DefaultWatchQueueBytes != 1_048_576 ||
		solarisagent.MaxWatchQueueBytes != 1_048_576 ||
		solarisagent.MinWatchQueueBytes != 1_024 ||
		solarisagent.MaxConfiguredWatchQueueBytes != 67_108_864 {
		t.Fatalf("unexpected watch queue constants")
	}

	// Verify adaptive tool output limit constants and helpers.
	if solarisagent.ResolveSingleToolOutputLimit(100_000, nil) != 40_000 {
		t.Fatalf("ResolveSingleToolOutputLimit(100k) = %d, want 40000",
			solarisagent.ResolveSingleToolOutputLimit(100_000, nil))
	}
	if solarisagent.ResolveToolOutputLimit(100_000, nil, 4) != 20_000 {
		t.Fatalf("ResolveToolOutputLimit(100k, batch=4) = %d, want 20000",
			solarisagent.ResolveToolOutputLimit(100_000, nil, 4))
	}

	// Verify tri-state Override[T] helpers.
	var unset solarisagent.Override[string]
	if unset.State() != solarisagent.OverrideUnspecified || !unset.IsZero() {
		t.Fatalf("zero Override should be OverrideUnspecified")
	}
	setVal := solarisagent.OverrideValue("high")
	if v, ok := setVal.Value(); !ok || v != "high" {
		t.Fatalf("OverrideValue failed: ok=%v v=%q", ok, v)
	}
	nullVal := solarisagent.OverrideNull[string]()
	if nullVal.State() != solarisagent.OverrideClear {
		t.Fatalf("OverrideNull state = %v, want OverrideClear", nullVal.State())
	}

	// Verify DefaultProtocol satisfies Protocol and reports ProxyNone by default.
	dp := solarisagent.NewDefaultProtocol()
	var _ solarisagent.Protocol = dp
	if dp.ProxyConfig().Mode != solarisagent.ProxyNone {
		t.Fatalf("NewDefaultProtocol proxy mode = %q, want %q", dp.ProxyConfig().Mode, solarisagent.ProxyNone)
	}

	// Verify UpstreamRawError and ModelErrorPolicy public aliases, constants, and constructors.
	rawSt := 502
	meWithRaw := solarisagent.NewModelError("transport", true, "bad gateway", nil).WithRaw(&solarisagent.UpstreamRawError{
		HTTPStatus:  &rawSt,
		ContentType: "text/html",
		Body:        "<html>502</html>",
	})
	if meWithRaw.Raw == nil || meWithRaw.Raw.HTTPStatus == nil || *meWithRaw.Raw.HTTPStatus != 502 {
		t.Fatalf("ModelError.WithRaw failed: %+v", meWithRaw.Raw)
	}
	if defPol := solarisagent.DefaultModelErrorPolicy(); defPol.Mode != solarisagent.ModelErrorPolicyModeDefault || !defPol.IsDefault() {
		t.Fatalf("DefaultModelErrorPolicy = %+v", defPol)
	}
	if custPol := solarisagent.CustomModelErrorPolicy(func(solarisagent.ModelErrorContext) (solarisagent.ModelErrorDecision, error) {
		return solarisagent.DefaultErrorDecision(), nil
	}); custPol.Mode != solarisagent.ModelErrorPolicyModeCustom || custPol.IsDefault() {
		t.Fatalf("CustomModelErrorPolicy = %+v", custPol)
	}
	if solarisagent.DefaultErrorDecision().Action != solarisagent.ModelErrorActionDefault ||
		solarisagent.RetryErrorDecision().Action != solarisagent.ModelErrorActionRetry ||
		solarisagent.CompactAndRetryErrorDecision().Action != solarisagent.ModelErrorActionCompactAndRetry ||
		solarisagent.FailErrorDecision().Action != solarisagent.ModelErrorActionFail {
		t.Fatal("unexpected ModelErrorDecision constructor actions")
	}
	if solarisagent.ModelErrorPurposeTurn != "turn" ||
		solarisagent.ModelErrorPurposeSideband != "sideband" ||
		solarisagent.ModelErrorPurposeProbe != "probe" ||
		solarisagent.ModelErrorPurposeCompaction != "compaction" ||
		solarisagent.ModelProtocolChatCompletions != "chat-completions" ||
		solarisagent.ModelProtocolOpenAIResponses != "openai-responses" ||
		solarisagent.ModelProtocolAnthropicMessages != "anthropic-messages" {
		t.Fatal("unexpected ModelErrorPurpose or ModelProtocol constant values")
	}

	// Verify UseClock restore hook.
	restore := solarisagent.UseClock(solarisagent.SystemClock{})
	restore()
}

type smokeStaticStream struct {
	events []solarisagent.ModelEvent
	idx    int
}

func (s *smokeStaticStream) Next(context.Context) (solarisagent.ModelEvent, error) {
	if s.idx >= len(s.events) {
		return solarisagent.ModelEvent{}, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

func (s *smokeStaticStream) Close() error { return nil }

type smokeProtocol struct {
	reply string
}

func (p *smokeProtocol) Stream(_ context.Context, _ solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
	in := uint64(12)
	out := uint64(5)
	return &smokeStaticStream{
		events: []solarisagent.ModelEvent{
			{Kind: solarisagent.EventTextDelta, Text: p.reply, BlockIndex: 0},
			{
				Kind:        solarisagent.EventDone,
				Text:        p.reply,
				StopReason:  "stop",
				Blocks:      []map[string]any{{"type": "text", "text": p.reply}},
				Usage:       &solarisagent.Usage{Input: &in, Output: &out},
				FinalFields: []string{"input", "output"},
			},
		},
	}, nil
}

func TestRootPackageEndToEndSmoke(t *testing.T) {
	ctx := t.Context()
	dataDir := filepath.Join(t.TempDir(), "solaris-root-smoke")

	provider := map[string]any{
		"id":      "mock",
		"type":    "chat-completions",
		"baseUrl": "https://api.example.com/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "MOCK_API_KEY",
		},
		"models": []any{
			map[string]any{
				"id":              "gpt-test",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
			},
		},
	}

	profile, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "assistant",
		Instructions: "You are a helpful test assistant.",
		Models: solarisagent.ProfileModelsOptions{
			Default: "mock/gpt-test",
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	// Verify unbound MCPToolSource returns 400 unsupported-capability { capability: "mcp" }.
	unboundMCP, err := solarisagent.DefineMCPTools(solarisagent.MCPToolSourceOptions{
		Command: []string{"echo", "noop"},
	})
	if err != nil {
		t.Fatalf("DefineMCPTools: %v", err)
	}
	if _, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "unbound-mcp"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "assistant",
		MCPSources:       []*solarisagent.MCPToolSource{unboundMCP},
	}); err == nil {
		t.Fatalf("expected error for unbound MCPToolSource, got nil")
	} else {
		se, ok := solarisagent.AsServiceError(err)
		if !ok || se.Code != "unsupported-capability" || se.Status != 400 || se.Details["capability"] != "mcp" {
			t.Fatalf("unexpected unbound MCP error: %#v", err)
		}
	}

	// Create AgentServer -> CreateSession -> Submit -> WhenIdle -> InspectSession -> Close.
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          dataDir,
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "assistant",
		ResolveCredential: func(context.Context, string) (string, error) {
			return "sk-test", nil
		},
		Protocol: &smokeProtocol{reply: "hello from root facade"},
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() {
		if err := srv.Close(context.Background()); err != nil {
			t.Errorf("AgentServer.Close: %v", err)
		}
	}()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{
		SessionID: "smoke-1",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	watch, err := sess.Watch(ctx, solarisagent.WatchOptions{})
	if err != nil {
		t.Fatalf("Session.Watch: %v", err)
	}
	firstEv, err := watch.Next(ctx)
	if err != nil || firstEv["type"] != solarisagent.WatchEventTypeSnapshot {
		t.Fatalf("expected initial snapshot WatchEvent, got ev=%v err=%v", firstEv, err)
	}
	if err := watch.Close(); err != nil {
		t.Fatalf("WatchStream.Close: %v", err)
	}

	fg, err := sess.Conversations().Foreground()
	if err != nil {
		t.Fatalf("Conversations.Foreground: %v", err)
	}
	if fg.ID() != solarisagent.RootConversationID {
		t.Fatalf("foreground id = %q, want %q", fg.ID(), solarisagent.RootConversationID)
	}

	res, err := fg.Submit(ctx, "hello")
	if err != nil {
		t.Fatalf("ConversationHandle.Submit: %v", err)
	}
	if !res.Accepted {
		t.Fatalf("expected Submit Accepted=true, got %+v", res)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("ConversationHandle.WhenIdle: %v", err)
	}

	resp, err := fg.Response()
	if err != nil {
		t.Fatalf("ConversationHandle.Response: %v", err)
	}
	if resp["output"] != "hello from root facade" {
		t.Fatalf("response output = %v, want %q", resp["output"], "hello from root facade")
	}

	// Verify Sideband delivers wrapped *solarisagent.SidebandCommit into OnComplete.
	var commitSeen bool
	sbRes, err := fg.Sideband(ctx, solarisagent.SidebandOptions{
		Prompt: "sideband check",
		OnComplete: func(_ context.Context, _ solarisagent.SidebandOutput, commit *solarisagent.SidebandCommit) error {
			if commit == nil || commit.SnapshotSeq() == 0 {
				t.Errorf("expected non-nil SidebandCommit with positive SnapshotSeq")
				return nil
			}
			commitSeen = true
			return commit.SetConversationMeta(map[string]any{"audited": true})
		},
	})
	if err != nil {
		t.Fatalf("ConversationHandle.Sideband: %v", err)
	}
	if !commitSeen || !sbRes.Committed {
		t.Fatalf("expected Sideband OnComplete commit to succeed: seen=%v committed=%v", commitSeen, sbRes.Committed)
	}

	// Verify InteractionChannel + InteractionSubscription wrapped handles.
	sub, err := sess.Interactions().Subscribe(ctx, solarisagent.InteractionSubscribeOptions{ReplayPending: true})
	if err != nil {
		t.Fatalf("Interactions.Subscribe: %v", err)
	}
	timeoutMS := uint64(30_000)
	opened, err := sess.Interactions().OpenPending(ctx, solarisagent.OpenInteractionRequest{
		ConversationID:  fg.ID(),
		TurnID:          "turn-smoke",
		CallRef:         "call-smoke",
		Kind:            solarisagent.InteractionKindAskUser,
		Payload:         map[string]any{"question": "ok?"},
		TimeoutMS:       &timeoutMS,
		TimeoutBehavior: solarisagent.InteractionTimeoutReturnNotice,
	})
	if err != nil {
		t.Fatalf("Interactions.OpenPending: %v", err)
	}
	subEv, err := sub.Next(ctx)
	if err != nil || subEv.InteractionID != opened.InteractionID {
		t.Fatalf("InteractionSubscription.Next: ev=%+v err=%v", subEv, err)
	}
	if _, err := sess.Interactions().Resolve(ctx, opened.InteractionID, solarisagent.InteractionResolution{
		"kind":   "ask_user",
		"answer": "yes",
	}); err != nil {
		t.Fatalf("Interactions.Resolve: %v", err)
	}
	if err := sub.Close(); err != nil {
		t.Fatalf("InteractionSubscription.Close: %v", err)
	}

	// Verify PostToInbox returns translated *solarisagent.PostToInboxResult with all spec-frozen delivery values & fields.
	if solarisagent.PostToInboxDeliveryWokeIdleTurn != "woke_idle_turn" ||
		solarisagent.PostToInboxDeliveryQueuedActiveTurn != "queued_active_turn" ||
		solarisagent.PostToInboxDeliveryQueuedIdle != "queued_idle" ||
		solarisagent.PostToInboxDeliveryQueuedPaused != "queued_paused" {
		t.Fatal("unexpected PostToInboxDelivery constant values")
	}
	inboxRes, err := fg.PostToInbox(ctx, solarisagent.PostToInboxOptions{
		Source:    "host",
		Content:   "ping",
		RequestID: "audit-inb-1",
		Wake:      solarisagent.PostToInboxWakeNever,
	})
	if err != nil {
		t.Fatalf("ConversationHandle.PostToInbox: %v", err)
	}
	if inboxRes.MessageID == "" || inboxRes.Delivery != solarisagent.PostToInboxDeliveryQueuedIdle ||
		inboxRes.Status != "queued" || inboxRes.Woke || inboxRes.CommitSeq == 0 ||
		inboxRes.CoalesceCount != 1 || inboxRes.RequestID != "audit-inb-1" || inboxRes.TurnID != "" {
		t.Fatalf("unexpected PostToInboxResult: %+v", inboxRes)
	}

	// Verify SkillLoader wrapped handle integrates with AgentServerOptions.SkillLoader.
	loader, err := solarisagent.CreateSkillLoader(solarisagent.SkillLoaderOptions{
		StaticSkills: []solarisagent.SkillDefinition{
			{ID: "demo-skill", Description: "Demo skill", Body: "Demo instructions"},
		},
	})
	if err != nil {
		t.Fatalf("CreateSkillLoader: %v", err)
	}
	if skills, err := loader.Skills(""); err != nil || len(skills) != 1 || skills[0].ID != "demo-skill" {
		t.Fatalf("SkillLoader.Skills: skills=%+v err=%v", skills, err)
	}
	srvWithSkills, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:          filepath.Join(t.TempDir(), "with-skill-loader"),
		Providers:        []map[string]any{provider},
		Profiles:         []*solarisagent.ProfileDefinition{profile},
		DefaultProfileID: "assistant",
		SkillLoader:      loader,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer with SkillLoader: %v", err)
	}
	if list, err := srvWithSkills.ListSkills(""); err != nil || len(list) != 1 {
		t.Fatalf("AgentServer.ListSkills: list=%+v err=%v", list, err)
	}
	if err := srvWithSkills.Close(ctx); err != nil {
		t.Fatalf("srvWithSkills.Close: %v", err)
	}
	if err := loader.Close(ctx); err != nil {
		t.Fatalf("SkillLoader.Close: %v", err)
	}

	// Lock-free InspectSession while live Session is open.
	ins, err := srv.InspectSession(ctx, "smoke-1")
	if err != nil {
		t.Fatalf("InspectSession: %v", err)
	}
	insView, err := ins.View()
	if err != nil {
		t.Fatalf("SessionInspector.View: %v", err)
	}
	if insView.SessionID != "smoke-1" || insView.SchemaVersion != solarisagent.SessionSchemaVersion {
		t.Fatalf("unexpected inspector view: %+v", insView)
	}
	usage, err := ins.Usage()
	if err != nil {
		t.Fatalf("SessionInspector.Usage: %v", err)
	}
	if usage.Totals.Attempts != 2 || usage.Totals.Tokens.Total == nil || *usage.Totals.Tokens.Total != 34 {
		t.Fatalf("unexpected inspector usage: %+v", usage.Totals)
	}
	if err := ins.Close(); err != nil {
		t.Fatalf("SessionInspector.Close: %v", err)
	}

	if err := sess.Close(ctx); err != nil {
		t.Fatalf("Session.Close: %v", err)
	}
	if err := srv.Close(ctx); err != nil {
		t.Fatalf("AgentServer.Close: %v", err)
	}
}
