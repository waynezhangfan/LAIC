# LAIC — Latrix AI Interconnect

LAIC is an open interconnect for fast, local-first and network-capable communication between LLMs and agents.

It provides a unified transport substrate for three communication topologies:

- **LLM ↔ LLM** — direct model-to-model messaging
- **Agent ↔ Agent** — inter-agent coordination
- **LLM ↔ Agent** — model-driven agent invocation

LAIC is not an orchestration framework, a planning layer, or a platform. It is a reusable middleware layer — a shared communication substrate that other systems can build on.

## Why LAIC

Current AI systems communicate through HTTP APIs, message queues, or ad-hoc sockets. These approaches introduce unnecessary latency, serialization overhead, and operational complexity when the communicating processes run on the same machine.

LAIC addresses this with two transport layers:

| Layer | Mechanism | Use case |
|-------|-----------|----------|
| Local IPC | Shared memory via [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2) | Same-machine, zero-copy, microsecond-scale |
| Remote gateway | QUIC via [Quinn](https://github.com/quinn-rs/quinn) | Cross-machine, encrypted, low-latency |

Both layers use the same skill contract model, so a skill works identically whether its consumer is local or remote.

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                   Your Application                   │
│              (LLM runtime / Agent host)              │
└────────────────────┬────────────────────────────────┘
                     │  laic-sdk
┌────────────────────▼────────────────────────────────┐
│                  Skill Contract                      │
│         (typed request / response / stream)          │
└──────────┬──────────────────────────┬───────────────┘
           │                          │
┌──────────▼──────────┐   ┌──────────▼──────────────┐
│   Local IPC Layer   │   │   Remote Gateway Layer   │
│  laic-transport     │   │   laic-gateway           │
│  (iceoryx2 SHM)     │   │   (QUIC + TLS/mTLS)      │
└─────────────────────┘   └──────────────────────────┘
```

### Crates

| Crate | Description |
|-------|-------------|
| `laic-core` | Core types, error definitions, protocol constants, Cap'n Proto schemas |
| `laic-transport` | Zero-copy IPC transport built on iceoryx2 |
| `laic-sdk` | High-level skill provider/consumer API |
| `laic-gateway` | Remote gateway server and client (QUIC) |
| `laic-test-utils` | Test helpers for integration and cross-process tests |
| `laicc` | LAIC compiler — skill contract code generation |

## Quickstart

**Prerequisites:**
- Rust stable (see `rust-toolchain.toml`)
- Cap'n Proto compiler (`capnproto` on Ubuntu/Debian)
- Protocol Buffers compiler (`protobuf-compiler` on Ubuntu/Debian)
- libclang development package (`libclang-dev` on Ubuntu/Debian)

On Ubuntu/Debian:

```bash
sudo apt-get install -y capnproto protobuf-compiler libclang-dev
```

```bash
git clone https://github.com/waynezhangfan/LAIC.git
cd LAIC
cargo build --workspace
```

Run the echo skill example (two terminals):

```bash
# Terminal 1 — start the skill provider
cargo run -p hello-skill --bin provider

# Terminal 2 — invoke the skill
cargo run -p hello-skill --bin consumer -- --strict
```

You should see the consumer successfully invoke the echo skill over shared memory IPC.

## Communication Patterns

LAIC supports four interaction patterns:

| Pattern | Description |
|---------|-------------|
| Request / Response | Single call, single reply |
| Streaming | Single request, chunked response (e.g. token streaming) |
| Bidirectional stream | Full-duplex streaming between provider and consumer |
| Blob transfer | Large payload transfer via shared memory pool |

## Skill Contract Model

A skill is defined by a contract that specifies its identifier, input type, and output type:

```rust
use laic_sdk::prelude::*;

pub struct EchoSkill;

impl SkillContract for EchoSkill {
    fn descriptor() -> SkillDescriptor {
        SkillDescriptor::new("echo")
    }
}
```

The SDK handles serialization, routing, and transport selection transparently.

## Remote Gateway

For cross-machine communication, LAIC provides a standalone gateway binary:

```bash
cargo run --bin laic-gateway -- --config config/gateway.example.toml
```

The gateway bridges remote QUIC connections to local IPC skill providers. It supports:

- Token-based authentication
- Mutual TLS (mTLS)
- Prometheus metrics
- Service discovery

## Testing

```bash
cargo test --workspace
```

The test suite includes unit tests, integration tests, cross-process IPC tests, and gateway end-to-end tests.

## Project Status

LAIC is in active development. The current release covers:

- ✅ Local IPC transport (zero-copy shared memory)
- ✅ Remote gateway (QUIC + TLS/mTLS)
- ✅ Request/response, streaming, bidirectional, and blob patterns
- ✅ Rust SDK (`laic-sdk`)
- 🔜 Python SDK — planned (not included in this release)
- 🔜 TypeScript SDK — planned (not included in this release)

See [docs/roadmap.md](docs/roadmap.md) for the full roadmap.

## Documentation

- [Architecture](docs/architecture.md)
- [Protocol](docs/protocol.md)
- [Use Cases](docs/use-cases.md)
- [Roadmap](docs/roadmap.md)
- [Contributing](CONTRIBUTING.md)

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
