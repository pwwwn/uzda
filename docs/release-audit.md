# Release audit

**Audit date:** 2026-12-21  
**Scope:** Uzda source, docs, and release packaging configuration. This is a preparation checklist, not a release approval. Package builds for cross-platform targets must still run in CI before the draft release can be approved.

## Executive summary

The repository is prepared to produce draft 0.0.1 artifacts, but this does not establish release readiness on all platforms. The current local workspace test suite passes (162 passed, 4 ignored), and neighboring projects were inspected and their tests run during preparation. The new cross-platform package workflow has not yet run on GitHub Actions; Windows, ARM, macOS, `.deb`, and `.rpm` artifacts must not be claimed as verified until that workflow succeeds. MCP has protocol-mode tests, but no official conformance result or verified end-to-end Zed integration is claimed.

Package metadata, pinned Rust toolchain, changelog, installation notes, and CI release workflow are prepared while preserving the existing dirty source changes. The changelog marks 0.0.1 as unreleased. No release tag was created and nothing was published.

## Release gates still open

### Rust workspace tests

The six previously failing tests were investigated and fixed in the current tree. `cargo test --workspace --locked` now passes with 162 passed and 4 ignored. The fixes cover strict `!file` tag handling and complete harness compilation for normal run/chat mode. This result applies to the current Linux working tree; clean-checkout and cross-platform CI results remain outstanding.

### MCP compatibility evidence

The current test run includes MCP protocol-mode tests for stdio, Streamable HTTP, JSON-RPC HTTP, and HTTP+SSE behavior. These unit/integration tests are not an official MCP conformance result and do not establish compatibility with a specific Zed release.

Not established:

- official MCP conformance for any transport;
- end-to-end compatibility with a named Zed release;
- cancellation after a real network disconnect;
- release-grade authentication and exposure review for each transport.

Do not claim broad MCP compliance or Zed compatibility until those gates are run and their exact versions/results are recorded.

## Current interface facts checked in source

- CLI has `run`, `chat`, `validate`, `serve`, and `mcp` commands.
- `serve` defaults to the harness HTTP API/router; `serve --passthrough` selects a separate OpenAI-compatible Chat Completions proxy.
- `mcp` requires an explicit transport: `--stdio`, `--streamable-http`, `--http-json-rpc`, or `--http-sse`.
- The transports have distinct endpoints and protocol behavior; none should be documented as an alias of another.
- The current Streamable HTTP implementation advertises `2026-07-28`, uses stateless POST, and returns request-scoped SSE for tool calls.
- MCP can load a harness with no model provider URL. Its catalog exposes executable local commands/requests when unambiguous, stage-transfer tools, and not skills.
- Completed tool results use flat `tool`, `args`, result metadata, and `output` trace fields. Ordinary command results use boolean `ok`; HTTP and transport/projection outcomes use string `status`. Legacy nested tool records remain readable.
- Detection trace entries contain a structured reason and `detector_lag`.
- `reqs` implements native HTTP with restricted environment substitution and bounded response handling.
- The manifest and trace are separate contracts: tolerance for older trace records does not imply manifest migration support.

These findings were checked against source and the current workspace test suite.

## Risks to resolve before a first release

### Reproducible build and supported platform

- Run locked builds and tests from a clean tagged checkout, then package and verify every actual distributable.
- Inspect dependency licenses/notices and confirm the repository's license metadata matches the shipped contents.
- Confirm the documented Windows boundary: interactive `chat` is Unix-terminal-only; the other CLI modes must pass the Windows test matrix.

### Runtime, traces, and failure handling


- Run interrupted, cancelled, and provider-failure cases; verify trace validity, retry semantics, and cleanup of partial traces.
- Verify filesystem permissions and trace-path behavior in a clean environment, including `UZDA_TRACE_DIR`, `UZDA_STATE_DIR`, and fallback paths.
- Verify bounded memory/body behavior under long model output, large tool output, large traces, and many concurrent requests.
- Confirm provider compatibility requirements, especially streaming terminators, against each supported provider class.

### HTTP server and passthrough

- Perform an explicit threat review of bind behavior, `UZDA_TOKEN`, Origin/CORS handling, reverse-proxy deployment, request forwarding, secret scrubbing, and trace contents.
- Test malformed and oversized request bodies, provider disconnects, downstream disconnects, and concurrent shutdown.
- Document precisely which OpenAI-compatible request/response fields are passed through and which are rewritten or omitted; test streaming and non-streaming provider responses.
- Confirm that the single-manifest API and harness-directory router expose the intended resource paths and authorization scope.

### MCP

- Run mode-specific official conformance tests and record exactly which protocol revisions and methods are supported.
- Test the actual target Zed release, rather than infer support from local JSON-RPC tests or a sample configuration.
- Exercise HTTP cancellation through a real network disconnect; distinguish cancellation of pending work from rollback of completed external effects.
- Review loopback-only assumptions, token requirements, Origin checks, exposed command/request capabilities, and the security of `shell: true` harnesses.
- Decide the supported release status of each transport; do not label one deprecated unless an explicit product decision says so.

### Documentation and ecosystem

- Keep the README aligned with CLI help and source; validate all examples from their documented working directories.
- Run link checks and example manifest validation in CI.
- Recheck Ryskat, Zhereb, and Manezh/Sedlo release metadata, artifact names, and cross-project instructions at the release commit; their current tests/builds passed during this preparation, but their release publication is a separate process.
- Confirm that project names and repository URLs reflect the intended public organization before publishing.

## Validation status

On the current working tree:

- `cargo test --workspace --locked`: 162 passed, 4 ignored.
- `cargo fmt --all -- --check`: passed.
- `cargo clippy --workspace --all-targets --locked -- -D warnings`: passed.
- Mood harness validation with Uzda and Ryskat: passed.
- Ryskat: 36 tests passed; pipeline end-to-end: 14 tests passed.
- Zhereb: 16 tests passed.
- Manezh builds; no tests are defined.
- `cargo build --release --locked --target x86_64-unknown-linux-gnu` passed with the size-optimized profile. `file` and `ldd` confirm that the configured GNU Linux binary is a statically linked PIE executable. A Linux x86_64 GNU `.tar.gz` archive was rebuilt from the static-CRT binary and its checksum verified locally.
- A `.deb` and `.rpm` were generated locally and their archive contents include the executable, README, and license. These are exploratory artifacts, not release-validated packages: this environment has no `dpkg-shlibdeps`, `dpkg-deb`, or `rpm` package inspection/install utilities, so Debian automatic dependency metadata and clean installation were not verified. The `.deb` builder explicitly warned that `$auto` dependencies were omitted.
- AArch64 GNU and x86_64 musl cross-build attempts were blocked by missing `aarch64-linux-gnu-gcc` and `x86_64-linux-musl-gcc`; Windows and macOS targets have not been built locally. Rust target components alone do not provide their native linkers or SDKs.
- No release tag was created and no release was published.

Before publishing the draft, require successful GitHub Actions runs for every target in `.github/workflows/release.yml`, inspect the generated SBOM/dependency notices if added, install/test Linux packages in clean containers, test Windows archives on a clean Windows runner, verify all SHA-256 files, and complete the MCP compatibility/security review. Only report a gate as passing when its command was run on the exact tagged source and its successful result was observed.
