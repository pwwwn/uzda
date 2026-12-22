# Development

## Local checks

The project pins its Rust toolchain in `rust-toolchain.toml`. From the repository root:

```sh
cargo test --workspace --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo package --locked --list
```

Some ignored tests require an external provider or measure performance. Inspect ignored test names before running them; provider-backed tests can incur model costs.

## Release status

The repository contains package metadata and a release workflow. The README documents available release artifacts and supported package targets; verify the exact release and platform artifacts before relying on them. The workflow creates a draft after a matching version tag and successful build, and a maintainer must review and publish it. Check `CHANGELOG.md` and `docs/release-audit.md` in the source repository for the current release scope and gates. No published GitHub Release was listed during this Wiki preparation.

## Documentation and compatibility

Keep examples aligned with the source and validate them from their documented working directories. MCP unit tests do not establish official protocol conformance or compatibility with a named client version. Record checks against the exact tree and platform on which they were run.

## Repository boundaries

Uzda, Ryskat, Zhereb, and Manezh are independent repositories. Uzda does not link the other projects' code. Their releases and compatibility should be verified separately.
