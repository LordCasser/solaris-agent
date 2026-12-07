# Tasks: v1.1.0 Upstream Error Diagnostics & Overflow Parity

## 1. Root Shared Contracts & Baseline Alignment
- [x] Update `openspec/specs/session-service/spec.md` (`session-service@1.1.0`) with expanded `publicDiagnostics` allowlist and bounded raw `upstream.message` (`<= 4096` UTF-8 bytes, zero SDK redaction).
- [x] Update `openspec/specs/model-catalog/spec.md` (`model-catalog@1.1.0`) with unified wire error extraction and `GENERIC_OVERFLOW_ERROR_TYPES` (`"invalid_request"`, case-insensitive, numeric code guard).

## 2. Four-Language Parallel Implementation & Verification
- [x] **Rust (`rust/`)**: Updated `src/llm/wire.rs`, `src/llm/transport_diagnostics.rs`, `src/errors.rs`, tests (`tests/v1_1_0_upstream_error_diagnostics.rs`), leaf READMEs, and version `1.1.0`; passed `RUSTFLAGS="-D warnings" cargo test --no-default-features` (460), `--locked --all-targets` (460), `--all-features` (462), `scripts/check-package.py` (`solaris-agent-1.1.0.crate`, 235 entries, 2 README quickstarts), and `cargo clean`.
- [x] **TypeScript (`typescript/`)**: Updated `src/errors/modelError.ts`, `src/llm/wire.ts`, `src/llm/transportDiagnostics.ts`, tests (`test/v1-1-0-upstream-error-diagnostics.test.ts`), leaf READMEs, and version `1.1.0`; passed `npm run check` (0 errors), `npm test` (507/507), and `npm run test:package` (298 entries, 4 README blocks).
- [x] **Python (`python/`)**: Updated `src/solaris_agent/llm/wire.py`, `src/solaris_agent/llm/transport_diagnostics.py`, tests (`tests/test_v1_1_0_upstream_error_diagnostics.py`), leaf READMEs, and version `1.1.0`; passed `uv lock --check`, `pytest -q tests` (435 passed, 249 subtests), `scripts/check-package.py`, and `--mcp` (`solaris_agent-1.1.0-py3-none-any.whl`, 153 entries).
- [x] **Go (`go/`)**: Updated `internal/errors/diagnostics.go`, `errors.go`, `internal/llm/wire/{wire,diagnostics,http_sse}.go`, tests (`adversarial_e2e_test.go`, `http_sse_test.go`, `errors_test.go`), leaf READMEs, and version `1.1.0` (`go/mcp/go.mod`, `go/go.work`, `go/mcp/stdio.go`, `go/scripts/check-package.py`); passed `gofmt`, `go vet`, `staticcheck` (0 findings), `go test -race -count=1 ./...`, `go/mcp`, `linux/amd64` + `windows/amd64` cross-builds, and `go/scripts/check-package.py --mcp` (`v1.1.0`).

## 3. Root Docs, Cross-Repo Gate & Archive
- [x] Updated root `README.md`, `README.zh-CN.md`, `CHANGELOG.md`, `docs/release.md`, `docs/implementation-matrix.md`, `docs/development.md`, `scripts/README.md`, `scripts/check-release.py`, `.github/workflows/release.yml` to `1.1.0` (`session-service@1.1.0`, `model-catalog@1.1.0`).
- [x] Ran `scripts/check-release.py --tag v1.1.0` and 5-directory `openspec validate --all --strict --no-interactive`.
- [x] Archived this change into `openspec/changes/archive/2026-12-07-v1-1-0-upstream-error-diagnostics-and-overflow-parity/`.
