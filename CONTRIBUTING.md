# Contributing to LAIC

Thank you for your interest in contributing to LAIC.

## Getting Started

1. Fork the repository and clone your fork
2. Install system dependencies and Rust stable:

**Ubuntu/Debian:**

```bash
sudo apt-get install -y capnproto protobuf-compiler libclang-dev
```

**Rust:** See `rust-toolchain.toml`

3. Build and test:

```bash
cargo build --workspace
cargo test --workspace
```

## Development Guidelines

### Code Style

- Run `cargo fmt` before committing
- Run `cargo clippy --workspace -- -D warnings` and fix all warnings
- All public API items must have doc comments

### Testing

- New functionality must include tests
- Bug fixes must include a regression test that fails before the fix
- Cross-process tests go in `examples/hello-skill/tests/`
- Gateway tests go in `crates/laic-gateway/tests/`

### Commit Messages

Follow [Conventional Commits](https://www.conventionalcommits.org/):

```
feat(transport): add async blob subscriber
fix(gateway): handle connection reset during handshake
docs(protocol): clarify metadata size field semantics
test(sdk): add regression test for empty payload handling
```

Types: `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `chore`

### Pull Requests

- Keep PRs focused on a single concern
- Include a clear description of what changed and why
- All CI checks must pass before merge
- Breaking changes must be noted in the PR description

## Reporting Issues

Use [GitHub Issues](https://github.com/waynezhangfan/LAIC/issues) to report bugs or request features.

For security vulnerabilities, see [SECURITY.md](SECURITY.md).

## Code of Conduct

This project follows the [Contributor Covenant Code of Conduct](CODE_OF_CONDUCT.md).
